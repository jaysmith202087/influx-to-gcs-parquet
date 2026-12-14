import { ByteWriter, ParquetWriter, type SchemaElement } from 'hyparquet-writer'
import type { ObjectSink } from './destination.js'
import type { InfluxFieldType, InfluxSeries, MeasurementSchema } from './influx.js'

export type TimestampUnit = 'nanos' | 'micros' | 'millis'

export interface Column {
  /** Column name in the Parquet file. */
  name: string
  kind: 'time' | 'tag' | 'field'
  /** Name in InfluxDB. */
  source: string
  type: 'timestamp' | InfluxFieldType
}

/**
 * Lay out the Parquet columns for a measurement: time, then tags, then fields.
 * If a field shares its name with a tag (or is called "time") the field
 * column gets a `_field` suffix.
 */
export function planColumns(schema: MeasurementSchema): Column[] {
  const columns: Column[] = [{ name: 'time', kind: 'time', source: 'time', type: 'timestamp' }]
  const taken = new Set(['time'])
  for (const tag of [...schema.tags].sort()) {
    let name = tag
    while (taken.has(name)) name += '_tag'
    taken.add(name)
    columns.push({ name, kind: 'tag', source: tag, type: 'string' })
  }
  for (const field of [...schema.fields].sort((a, b) => a.name.localeCompare(b.name))) {
    let name = field.name
    while (taken.has(name)) name += '_field'
    taken.add(name)
    columns.push({ name, kind: 'field', source: field.name, type: field.type })
  }
  return columns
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

/** Buffers rows column-wise so they can be handed to Parquet as a row group. */
export class RowBuffer {
  private data: unknown[][]
  length = 0

  constructor(
    private readonly columns: Column[],
    private readonly unit: TimestampUnit,
  ) {
    this.data = columns.map(() => [])
  }

  /** Append every point of an InfluxDB series block. Returns rows added. */
  addSeries(series: InfluxSeries): number {
    const position = new Map<string, number>()
    series.columns.forEach((name, i) => position.set(name, i))
    const divisor = UNIT_DIVISOR[this.unit]
    const { columns, data } = this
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
      const index = position.get(col.source)
      if (col.kind === 'time') {
        if (index === undefined) throw new Error('InfluxDB response has no time column')
        for (const row of series.values) out.push(floorDiv(BigInt(row[index] as number | bigint), divisor))
        continue
      }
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
      createdBy: 'influx-to-gcs-parquet',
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
