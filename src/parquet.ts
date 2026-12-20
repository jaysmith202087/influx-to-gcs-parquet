import { ByteWriter, ParquetWriter, type SchemaElement } from 'hyparquet-writer'
import type { ObjectSink } from './destination.js'
import { VERSION } from './version.js'
import { TYPE_PRECEDENCE, quoteIdent, type InfluxFieldType, type InfluxSeries, type MeasurementSchema } from './influx.js'

export type TimestampUnit = 'nanos' | 'micros' | 'millis'

export interface Column {
  /** Column name in the Parquet file. */
  name: string
  kind: 'time' | 'tag' | 'field'
  /** Name in InfluxDB. */
  source: string
  type: 'timestamp' | InfluxFieldType
  /**
   * Set when the measurement is read with an explicit field list instead of
   * `SELECT *`: for each InfluxDB type this column reads, the position of
   * that value in a response row.
   */
  inputs?: Partial<Record<InfluxFieldType, number>>
  /**
   * How several inputs become one value. `split`: keep the value only if it
   * was stored with this column's type. `text`: write whichever value the
   * point has, as text.
   */
  combine?: 'split' | 'text'
}

/** Read one field as one type, whatever types it has in InfluxDB. */
export interface FieldCast {
  /** Field name. */
  field: string
  /** Type of the output column. */
  type: InfluxFieldType
  /** Only apply to this measurement. Default: every measurement that has the field. */
  measurement?: string
}

/** What to do with a field that has different types in different shards. */
export type TypeConflictMode = 'split' | 'error'

export interface PlanOptions {
  /**
   * `split` (default): one column per type, named `<field>_<type>`, so no
   * value is lost. `error`: stop and report the conflict.
   * Fields named in `casts` are not affected.
   */
  onTypeConflict?: TypeConflictMode
  casts?: FieldCast[]
}

/** A field with more than one type, and what the export does about it. */
export interface TypeConflict {
  field: string
  /** Every type InfluxDB reports, in its order of preference. */
  types: InfluxFieldType[]
  resolution: 'split' | 'cast'
  /** Set when resolution is `cast`. */
  castTo?: InfluxFieldType
  /** The Parquet columns holding the field. */
  columns: string[]
}

export interface MeasurementPlan {
  columns: Column[]
  /** Field list for the SELECT statement: `*`, or every field with its type. */
  select: string
  /** Values per response row when `select` is an explicit list. */
  width?: number
  conflicts: TypeConflict[]
}

export class FieldTypeConflictError extends Error {
  constructor(
    readonly measurement: string,
    readonly conflicts: { field: string; types: InfluxFieldType[] }[],
  ) {
    const list = conflicts.map((c) => `${JSON.stringify(c.field)} (${c.types.join(', ')})`).join('; ')
    super(
      `field type conflict in measurement ${JSON.stringify(measurement)}: ${list}. ` +
        'The field has different types in different shards. Choose one type with a cast (--cast <field>=<type>) ' +
        'or export one column per type (--on-type-conflict split).',
    )
    this.name = 'FieldTypeConflictError'
  }
}

/**
 * Decide how a measurement is read and laid out.
 *
 * Columns are time, then tags, then fields, each group sorted by name. If a
 * field shares its name with a tag (or another column) the field column gets
 * a `_field` suffix.
 *
 * A measurement without type conflicts or casts is read with `SELECT *`.
 * Otherwise every field is selected by name and type (`"f"::float`), because
 * `SELECT *` returns a conflicting field as one type only and silently
 * leaves out the values it cannot convert.
 */
export function planMeasurement(schema: MeasurementSchema, options: PlanOptions = {}): MeasurementPlan {
  const mode = options.onTypeConflict ?? 'split'
  const castFor = (field: string): FieldCast | undefined => {
    const casts = (options.casts ?? []).filter((c) => c.field === field)
    return casts.find((c) => c.measurement === schema.measurement) ?? casts.find((c) => c.measurement === undefined)
  }
  const fields = [...schema.fields]
    .sort((a, b) => a.name.localeCompare(b.name))
    .map((f) => {
      const types = f.types?.length ? TYPE_PRECEDENCE.filter((t) => f.types!.includes(t)) : [f.type]
      return { name: f.name, types, cast: castFor(f.name) }
    })

  const unresolved = fields.filter((f) => f.types.length > 1 && !f.cast)
  if (mode === 'error' && unresolved.length > 0) {
    throw new FieldTypeConflictError(schema.measurement, unresolved.map((f) => ({ field: f.name, types: f.types })))
  }
  const explicit = fields.some((f) => f.types.length > 1 || f.cast)

  const columns: Column[] = [{ name: 'time', kind: 'time', source: 'time', type: 'timestamp' }]
  const taken = new Set(['time'])
  const unique = (wanted: string): string => {
    let name = wanted
    while (taken.has(name)) name += '_field'
    taken.add(name)
    return name
  }
  for (const tag of [...schema.tags].sort()) {
    let name = tag
    while (taken.has(name)) name += '_tag'
    taken.add(name)
    columns.push({ name, kind: 'tag', source: tag, type: 'string' })
  }
  // Fields that keep their own name get it before any `<field>_<type>`
  // column is named, so a real field called `value_float` keeps that name.
  const ownName = new Map<string, string>()
  for (const f of fields) if (f.cast || f.types.length === 1) ownName.set(f.name, unique(f.name))

  // Position 0 of a response row is the time.
  const expressions: string[] = []
  const positions = new Map<string, number>()
  const input = (field: string, type: InfluxFieldType): number => {
    const expression = `${quoteIdent(field)}::${type}`
    let position = positions.get(expression)
    if (position === undefined) {
      expressions.push(expression)
      position = expressions.length
      positions.set(expression, position)
    }
    return position
  }
  const inputs = (field: string, types: InfluxFieldType[]) =>
    Object.fromEntries(types.map((t) => [t, input(field, t)])) as Partial<Record<InfluxFieldType, number>>

  const conflicts: TypeConflict[] = []
  for (const f of fields) {
    const conflict = f.types.length > 1
    if (f.cast) {
      const name = ownName.get(f.name)!
      const type = f.cast.type
      if (type === 'string' && !(f.types.length === 1 && f.types[0] === 'string')) {
        // InfluxQL cannot turn other types into strings, so every type is
        // read and the value that is there is written as text.
        columns.push({ name, kind: 'field', source: f.name, type, inputs: inputs(f.name, f.types), combine: 'text' })
      } else {
        columns.push({ name, kind: 'field', source: f.name, type, inputs: inputs(f.name, [type]) })
      }
      if (conflict) conflicts.push({ field: f.name, types: f.types, resolution: 'cast', castTo: type, columns: [name] })
    } else if (conflict) {
      // InfluxDB converts between float and integer when asked for either,
      // so both are read and compared to find the type that was stored.
      const numeric: InfluxFieldType[] = f.types.filter((t) => t === 'float' || t === 'integer')
      const names: string[] = []
      for (const type of f.types) {
        const name = unique(`${f.name}_${type}`)
        names.push(name)
        const reads = numeric.includes(type) ? numeric : [type]
        columns.push({ name, kind: 'field', source: f.name, type, inputs: inputs(f.name, reads), combine: 'split' })
      }
      conflicts.push({ field: f.name, types: f.types, resolution: 'split', columns: names })
    } else {
      const type = f.types[0]!
      columns.push({
        name: ownName.get(f.name)!,
        kind: 'field',
        source: f.name,
        type,
        ...(explicit ? { inputs: inputs(f.name, [type]) } : {}),
      })
    }
  }
  return explicit
    ? { columns, select: expressions.join(', '), width: expressions.length + 1, conflicts }
    : { columns, select: '*', conflicts }
}

/** The Parquet columns for a measurement (see `planMeasurement`). */
export function planColumns(schema: MeasurementSchema, options: PlanOptions = {}): Column[] {
  return planMeasurement(schema, options).columns
}

const UNIT_NAMES = { nanos: 'NANOS', micros: 'MICROS', millis: 'MILLIS' } as const

export function parquetSchema(columns: Column[], unit: TimestampUnit): SchemaElement[] {
  const elements: SchemaElement[] = [{ name: 'root', num_children: columns.length }]
  for (const col of columns) {
    switch (col.type) {
      case 'timestamp':
        elements.push({
          name: col.name,
          type: 'INT64',
          repetition_type: 'REQUIRED',
          // Older readers only understand the converted_type annotation,
          // which does not exist for nanoseconds.
          ...(unit === 'micros' ? { converted_type: 'TIMESTAMP_MICROS' as const } : {}),
          ...(unit === 'millis' ? { converted_type: 'TIMESTAMP_MILLIS' as const } : {}),
          logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: UNIT_NAMES[unit] },
        })
        break
      case 'float':
        elements.push({ name: col.name, type: 'DOUBLE', repetition_type: 'OPTIONAL' })
        break
      case 'integer':
        elements.push({ name: col.name, type: 'INT64', repetition_type: 'OPTIONAL' })
        break
      case 'boolean':
        elements.push({ name: col.name, type: 'BOOLEAN', repetition_type: 'OPTIONAL' })
        break
      case 'string':
        elements.push({ name: col.name, type: 'BYTE_ARRAY', converted_type: 'UTF8', repetition_type: 'OPTIONAL' })
        break
    }
  }
  return elements
}

const UNIT_DIVISOR = { nanos: 1n, micros: 1_000n, millis: 1_000_000n } as const

/**
 * Divide rounding down. BigInt division rounds towards zero, which would move
 * every time before 1970 forward by one unit (and 1 ns before the epoch to
 * the epoch itself) when writing microseconds or milliseconds.
 */
export function floorDiv(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor
  return value % divisor < 0n ? quotient - 1n : quotient
}

function coerce(value: unknown, type: InfluxFieldType): unknown {
  if (value === null || value === undefined) return null
  switch (type) {
    case 'float':
      return typeof value === 'number' ? value : typeof value === 'bigint' ? Number(value) : null
    case 'integer':
      if (typeof value === 'bigint') return value
      return typeof value === 'number' && Number.isInteger(value) ? BigInt(value) : null
    case 'boolean':
      return typeof value === 'boolean' ? value : null
    case 'string':
      return typeof value === 'string' ? value : String(value)
  }
}

/**
 * Find the value a point really holds when its field was read both as a
 * float and as an integer.
 *
 * InfluxDB converts between the two on request: a float shard answers
 * `::integer` with the truncated value and an integer shard answers
 * `::float` with the nearest double, so both readings are usually present
 * and at most one of them is exact.
 *
 * - If the integer reading, converted to a double, is not the float reading,
 *   the point holds a float (it has a fraction, or is outside int64).
 * - Otherwise the integer reading is exact: either the point holds an integer
 *   (possibly beyond 2^53, where the float reading lost digits), or it holds
 *   a whole-number float that equals the integer. The two cannot be told
 *   apart and are the same number, so it is returned as an integer.
 *
 * One value is out of reach: a float of exactly 2^63 read from an InfluxDB
 * running on ARM, where the overflowing conversion answers 2^63 - 1 and so
 * looks like that integer. (x86 answers -2^63, which is recognised.)
 *
 * Returns a number for a float, a bigint for an integer, or null.
 */
export function resolveNumeric(asFloat: unknown, asInteger: unknown): number | bigint | null {
  const float = typeof asFloat === 'number' ? asFloat : typeof asFloat === 'bigint' ? Number(asFloat) : null
  const integer =
    typeof asInteger === 'bigint' ? asInteger : typeof asInteger === 'number' && Number.isInteger(asInteger) ? BigInt(asInteger) : null
  if (float === null) return integer
  if (integer === null) return float
  // Minus zero exists only as a float.
  if (Number(integer) === float && !Object.is(float, -0)) return integer
  return float
}

/** The value of a column that combines several readings of one field. */
function combine(row: unknown[], col: Column): unknown {
  const inputs = col.inputs!
  const number =
    inputs.float !== undefined || inputs.integer !== undefined
      ? resolveNumeric(inputs.float === undefined ? null : row[inputs.float], inputs.integer === undefined ? null : row[inputs.integer])
      : null
  if (col.combine === 'text') {
    if (number !== null) return String(number)
    const text = inputs.string === undefined ? null : row[inputs.string]
    if (typeof text === 'string') return text
    const flag = inputs.boolean === undefined ? null : row[inputs.boolean]
    return typeof flag === 'boolean' ? String(flag) : null
  }
  switch (col.type) {
    case 'float':
      return typeof number === 'number' ? number : null
    case 'integer':
      return typeof number === 'bigint' ? number : null
    case 'string': {
      const text = row[inputs.string!]
      return typeof text === 'string' ? text : null
    }
    case 'boolean': {
      const flag = row[inputs.boolean!]
      return typeof flag === 'boolean' ? flag : null
    }
    default:
      return null
  }
}

/** Buffers rows column-wise so they can be handed to Parquet as a row group. */
export class RowBuffer {
  private data: unknown[][]
  length = 0

  constructor(
    private readonly columns: Column[],
    private readonly unit: TimestampUnit,
    /** Values per response row, when the fields were selected one by one. */
    private readonly width?: number,
  ) {
    this.data = columns.map(() => [])
  }

  /** Append every point of an InfluxDB series block. Returns rows added. */
  addSeries(series: InfluxSeries): number {
    const position = new Map<string, number>()
    series.columns.forEach((name, i) => position.set(name, i))
    const divisor = UNIT_DIVISOR[this.unit]
    const { columns, data } = this
    if (this.width !== undefined && series.columns.length !== this.width) {
      throw new Error(
        `InfluxDB answered with ${series.columns.length} columns (${series.columns.join(', ')}) where ${this.width} were selected`,
      )
    }
    for (let c = 0; c < columns.length; c++) {
      const col = columns[c]!
      const out = data[c]!
      if (col.kind === 'tag') {
        const tag = series.tags?.[col.source]
        // InfluxDB reports a missing tag as an empty string.
        const value = tag === undefined || tag === '' ? null : tag
        for (let r = 0; r < series.values.length; r++) out.push(value)
        continue
      }
      if (col.kind === 'time') {
        const index = this.width === undefined ? position.get('time') : 0
        if (index === undefined) throw new Error('InfluxDB response has no time column')
        for (const row of series.values) out.push(floorDiv(BigInt(row[index] as number | bigint), divisor))
        continue
      }
      if (col.inputs) {
        // Fields selected one by one arrive in the order they were asked for.
        if (col.combine) {
          for (const row of series.values) out.push(combine(row, col))
        } else {
          const type = col.type as InfluxFieldType
          const index = col.inputs[type]!
          for (const row of series.values) out.push(coerce(row[index], type))
        }
        continue
      }
      const index = position.get(col.source)
      if (index === undefined) {
        for (let r = 0; r < series.values.length; r++) out.push(null)
      } else {
        const type = col.type as InfluxFieldType
        for (const row of series.values) out.push(coerce(row[index], type))
      }
    }
    this.length += series.values.length
    return series.values.length
  }

  /** Hand over the buffered columns and start empty again. */
  take(): { name: string; data: unknown[] }[] {
    const taken = this.columns.map((col, i) => ({ name: col.name, data: this.data[i]! }))
    this.data = this.columns.map(() => [])
    this.length = 0
    return taken
  }
}

/** A hyparquet-writer byte writer that drains into an ObjectSink as it fills. */
class SinkWriter extends ByteWriter {
  constructor(private readonly sink: ObjectSink) {
    super(1 << 16)
  }

  flush(): void | Promise<void> {
    if (this.index === 0) return
    const bytes = new Uint8Array(this.buffer.slice(0, this.index))
    this.index = 0
    return this.sink.write(bytes)
  }

  override finish(): void | Promise<void> {
    return this.flush()
  }
}

/** One Parquet file being streamed to a sink, a row group at a time. */
export class ParquetFile {
  private readonly bytes: SinkWriter
  private readonly writer: ParquetWriter
  rows = 0

  constructor(
    private readonly sink: ObjectSink,
    schema: SchemaElement[],
    metadata: Record<string, string>,
  ) {
    this.bytes = new SinkWriter(sink)
    this.writer = new ParquetWriter({
      writer: this.bytes,
      schema,
      codec: 'SNAPPY',
      createdBy: `influx-to-gcs-parquet version ${VERSION}`,
      kvMetadata: Object.entries(metadata).map(([key, value]) => ({ key, value })),
    })
  }

  get bytesWritten(): number {
    return this.bytes.offset
  }

  async writeRowGroup(columnData: { name: string; data: unknown[] }[]): Promise<void> {
    const count = columnData[0]?.data.length ?? 0
    if (count === 0) return
    await this.writer.write({ columnData: columnData as never, rowGroupSize: count })
    this.rows += count
  }

  async close(): Promise<void> {
    await this.writer.finish()
    await this.sink.close()
  }

  abort(): Promise<void> {
    return this.sink.abort()
  }
}
