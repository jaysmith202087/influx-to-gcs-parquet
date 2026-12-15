/**
 * A field whose type differs between shards, against the simulated InfluxDB.
 * The same behaviour is checked on a real server in
 * test/integration/type-conflicts.test.ts.
 */
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { asyncBufferFromFile, parquetMetadataAsync, parquetReadObjects } from 'hyparquet'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import {
  FieldTypeConflictError,
  InfluxClient,
  LocalDestination,
  exportToParquet,
  planMeasurement,
  type ExportResult,
  type MeasurementSchema,
  type TypeConflict,
} from '../src/index.js'
import { resolveNumeric } from '../src/parquet.js'
import { startMockInflux, type MockMeasurement } from './mock-influx.js'

const DAY_NS = 86_400_000_000_000n
const T0 = BigInt(Date.UTC(2024, 0, 1)) * 1_000_000n
const BIG = 9_007_199_254_740_993n // 2^53 + 1: not a double

/**
 * `value` changes type over time, as if each day were its own shard.
 * `host` is a tag and a field; `value_float` is a real field whose name is
 * what the float column of `value` would otherwise be called.
 */
const mix: MockMeasurement = {
  fieldTypes: { value: ['boolean', 'string', 'integer', 'float'], count: 'integer', host: 'string', value_float: 'float' },
  tagKeys: ['host'],
  points: [
    // 31 Dec: the oldest point holds nothing but a string in `value`.
    { time: T0 - DAY_NS + 7n, tags: { host: 'a' }, fields: { value: 'text only' } },
    // 1 Jan: floats.
    { time: T0 + 1n, tags: { host: 'a' }, fields: { value: 1.5, count: BIG, host: 'field a', value_float: 0.25 } },
    { time: T0 + 2n, tags: { host: 'a' }, fields: { value: 2 } },
    { time: T0 + 3n, tags: { host: 'a' }, fields: { value: -0.5 } },
    { time: T0 + 4n, tags: { host: 'a' }, fields: { value: 1e300 } },
    { time: T0 + 5n, tags: { host: 'a' }, fields: { value: 2 ** 63 } },
    // 2 Jan: integers, strings and booleans.
    { time: T0 + DAY_NS + 1n, tags: { host: 'b' }, fields: { value: BIG, count: 1n } },
    { time: T0 + DAY_NS + 2n, tags: { host: 'b' }, fields: { value: -7n } },
    { time: T0 + DAY_NS + 6n, tags: { host: 'b' }, fields: { value: 2n ** 63n - 1n } },
    { time: T0 + DAY_NS + 3n, tags: {}, fields: { value: 'words', count: 2n } },
    { time: T0 + DAY_NS + 4n, tags: {}, fields: { value: true } },
    { time: T0 + DAY_NS + 5n, tags: {}, fields: { value: false } },
  ],
}
const plain: MockMeasurement = { fieldTypes: { v: 'float' }, tagKeys: [], points: [{ time: T0 + 5n, tags: {}, fields: { v: 1.5 } }] }

const TO = new Date(Date.UTC(2024, 0, 3))

describe('field type conflicts', () => {
  let dir: string
  let influx: Awaited<ReturnType<typeof startMockInflux>>

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'i2p-types-'))
    influx = await startMockInflux({ plain, mix })
  })
  afterEach(async () => {
    await influx.close()
    await rm(dir, { recursive: true, force: true })
  })

  const read = async (result: ExportResult) => {
    const rows: Record<string, unknown>[] = []
    for (const f of result.files) {
      const file = await asyncBufferFromFile(join(dir, f.path))
      rows.push(...(await parquetReadObjects({ file, utf8: true, parsers: { timestampFromNanoseconds: (v: bigint) => v } as never })))
    }
    return rows
  }
  const columnTypes = async (result: ExportResult) => {
    const meta = await parquetMetadataAsync(await asyncBufferFromFile(join(dir, result.files[0]!.path)))
    return Object.fromEntries(meta.schema.slice(1).map((s) => [s.name, s.type]))
  }

  it('reports every type of a field, in the order InfluxDB prefers', async () => {
    const schema = await new InfluxClient({ url: influx.url, database: 'db' }).describeMeasurement('mix')
    expect(schema.fields).toEqual([
      { name: 'value', type: 'float', types: ['float', 'integer', 'string', 'boolean'] },
      { name: 'count', type: 'integer' },
      { name: 'host', type: 'string' },
      { name: 'value_float', type: 'float' },
    ])
  })

  it('writes one column per type by default and loses no value and no row', async () => {
    const conflicts: TypeConflict[] = []
    const result = await exportToParquet({
      influx: { url: influx.url, database: 'db' },
      destination: new LocalDestination(dir),
      measurements: ['mix'],
      to: TO,
      onProgress: (e) => e.type === 'type-conflict' && conflicts.push(e.conflict),
    })
    const expected: TypeConflict = {
      field: 'value',
      types: ['float', 'integer', 'string', 'boolean'],
      resolution: 'split',
      // `value_float` is a field of its own, so the float column steps aside.
      columns: ['value_float_field', 'value_integer', 'value_string', 'value_boolean'],
    }
    expect(conflicts).toEqual([expected])
    expect(await columnTypes(result)).toEqual({
      time: 'INT64',
      host: 'BYTE_ARRAY',
      count: 'INT64',
      host_field: 'BYTE_ARRAY',
      value_float_field: 'DOUBLE',
      value_integer: 'INT64',
      value_string: 'BYTE_ARRAY',
      value_boolean: 'BOOLEAN',
      value_float: 'DOUBLE',
    })
    const meta = await parquetMetadataAsync(await asyncBufferFromFile(join(dir, result.files[0]!.path)))
    const kv = Object.fromEntries((meta.key_value_metadata ?? []).map((e) => [e.key, e.value]))
    expect(JSON.parse(kv['influx.type_conflicts']!)).toEqual([expected])

    // The export starts at the string-only point, which SELECT * cannot see.
    expect(result.files.map((f) => [f.path.split('/')[2], f.rows])).toEqual([
      ['dt=2023-12-31', 1],
      ['dt=2024-01-01', 5],
      ['dt=2024-01-02', 6],
    ])
    const rows = await read(result)
    const nothing = { count: null, host_field: null, value_float_field: null, value_integer: null, value_string: null, value_boolean: null, value_float: null }
    expect(rows).toEqual([
      { ...nothing, time: T0 - DAY_NS + 7n, host: 'a', value_string: 'text only' },
      { ...nothing, time: T0 + 1n, host: 'a', value_float_field: 1.5, count: BIG, host_field: 'field a', value_float: 0.25 },
      // A whole-number float reads the same as an integer and is filed there.
      { ...nothing, time: T0 + 2n, host: 'a', value_integer: 2n },
      { ...nothing, time: T0 + 3n, host: 'a', value_float_field: -0.5 },
      { ...nothing, time: T0 + 4n, host: 'a', value_float_field: 1e300 },
      { ...nothing, time: T0 + 5n, host: 'a', value_float_field: 2 ** 63 },
      // Rows without a host tag come first in the 2 Jan file or last,
      // depending on series order; compare as a set below.
      ...rows.slice(6),
    ])
    const byTime = new Map(rows.map((r) => [r.time, r]))
    expect(byTime.get(T0 + DAY_NS + 1n)).toEqual({ ...nothing, time: T0 + DAY_NS + 1n, host: 'b', value_integer: BIG, count: 1n })
    expect(byTime.get(T0 + DAY_NS + 2n)).toEqual({ ...nothing, time: T0 + DAY_NS + 2n, host: 'b', value_integer: -7n })
    expect(byTime.get(T0 + DAY_NS + 3n)).toEqual({ ...nothing, time: T0 + DAY_NS + 3n, host: null, value_string: 'words', count: 2n })
    expect(byTime.get(T0 + DAY_NS + 4n)).toEqual({ ...nothing, time: T0 + DAY_NS + 4n, host: null, value_boolean: true })
    expect(byTime.get(T0 + DAY_NS + 5n)).toEqual({ ...nothing, time: T0 + DAY_NS + 5n, host: null, value_boolean: false })
    expect(byTime.get(T0 + DAY_NS + 6n)).toEqual({ ...nothing, time: T0 + DAY_NS + 6n, host: 'b', value_integer: 2n ** 63n - 1n })
    expect(rows.length).toBe(12)

    // Every field is asked for by name and type.
    const select = influx.queries.find((q) => q.includes('GROUP BY *'))!
    expect(select).toContain(
      'SELECT "count"::integer, "host"::string, "value"::float, "value"::integer, "value"::string, "value"::boolean, "value_float"::float FROM "mix"',
    )
  })

  it('still reads a measurement without conflicts with SELECT *', async () => {
    const result = await exportToParquet({ influx: { url: influx.url, database: 'db' }, destination: new LocalDestination(dir), measurements: ['plain'], to: TO })
    expect(result.rows).toBe(1)
    expect(influx.queries.filter((q) => q.startsWith('SELECT')).every((q) => q.startsWith('SELECT * FROM "plain"'))).toBe(true)
    expect(influx.methods.every((m) => m === 'GET')).toBe(true)
  })

  it('casts to integer the way InfluxDB does: floats are cut, other types and their rows drop out', async () => {
    const conflicts: TypeConflict[] = []
    const result = await exportToParquet({
      influx: { url: influx.url, database: 'db' },
      destination: new LocalDestination(dir),
      measurements: ['mix'],
      to: TO,
      casts: [{ field: 'value', type: 'integer' }],
      onProgress: (e) => e.type === 'type-conflict' && conflicts.push(e.conflict),
    })
    expect(conflicts).toEqual([{ field: 'value', types: ['float', 'integer', 'string', 'boolean'], resolution: 'cast', castTo: 'integer', columns: ['value'] }])
    expect((await columnTypes(result)).value).toBe('INT64')
    const rows = await read(result)
    const values = new Map(rows.map((r) => [r.time, r.value]))
    expect(values.get(T0 + 1n)).toBe(1n)
    expect(values.get(T0 + 2n)).toBe(2n)
    expect(values.get(T0 + 3n)).toBe(0n)
    expect(values.get(T0 + DAY_NS + 1n)).toBe(BIG)
    expect(values.get(T0 + DAY_NS + 2n)).toBe(-7n)
    // The string point that also has a count stays, with value null.
    expect(values.get(T0 + DAY_NS + 3n)).toBe(null)
    // Points that only had a string or a boolean have nothing left to show.
    expect(values.get(T0 + DAY_NS + 6n)).toBe(2n ** 63n - 1n)
    expect(rows.length).toBe(9)
  })

  it('casts to float', async () => {
    const result = await exportToParquet({
      influx: { url: influx.url, database: 'db' },
      destination: new LocalDestination(dir),
      measurements: ['mix'],
      to: TO,
      casts: [{ field: 'value', type: 'float' }],
    })
    expect((await columnTypes(result)).value).toBe('DOUBLE')
    const values = new Map((await read(result)).map((r) => [r.time, r.value]))
    expect(values.get(T0 + 1n)).toBe(1.5)
    expect(values.get(T0 + 4n)).toBe(1e300)
    expect(values.get(T0 + DAY_NS + 1n)).toBe(2 ** 53) // the nearest double to 2^53 + 1
    expect(values.get(T0 + DAY_NS + 2n)).toBe(-7)
  })

  it('casts to string by writing whatever each point holds as text, keeping every row', async () => {
    const result = await exportToParquet({
      influx: { url: influx.url, database: 'db' },
      destination: new LocalDestination(dir),
      measurements: ['mix'],
      to: TO,
      // The cast for this measurement wins over the one for all measurements.
      casts: [
        { field: 'value', type: 'boolean' },
        { field: 'value', type: 'string', measurement: 'mix' },
        { field: 'count', type: 'string' },
        { field: 'not a field', type: 'float' },
      ],
    })
    expect(await columnTypes(result)).toMatchObject({ value: 'BYTE_ARRAY', count: 'BYTE_ARRAY', value_float: 'DOUBLE' })
    const rows = await read(result)
    expect(rows.map((r) => r.value).sort()).toEqual(
      ['text only', '1.5', '2', '-0.5', '1e+300', '9223372036854776000', '9007199254740993', '-7', '9223372036854775807', 'words', 'true', 'false'].sort(),
    )
    expect(rows.find((r) => r.time === T0 + 1n)!.count).toBe('9007199254740993')
  })

  it('stops before writing anything when asked to treat a conflict as an error', async () => {
    const attempt = exportToParquet({
      influx: { url: influx.url, database: 'db' },
      destination: new LocalDestination(dir),
      // `plain` comes first and is fine; it must not be exported either.
      to: TO,
      onTypeConflict: 'error',
    })
    await expect(attempt).rejects.toThrow(FieldTypeConflictError)
    await expect(attempt).rejects.toThrow('field type conflict in measurement "mix": "value" (float, integer, string, boolean)')
    await expect(attempt).rejects.toThrow('--cast')
    expect(await readdir(dir)).toEqual([])

    // A cast settles the conflict.
    const result = await exportToParquet({
      influx: { url: influx.url, database: 'db' },
      destination: new LocalDestination(dir),
      to: TO,
      onTypeConflict: 'error',
      casts: [{ field: 'value', type: 'float' }],
    })
    // One file for `plain`, two for `mix`: read as a float, its string-only first day has nothing to show.
    expect(result.files.length).toBe(3)
  })

  it('rejects options it does not know', async () => {
    const base = { influx: { url: influx.url, database: 'db' }, destination: new LocalDestination(dir), to: TO }
    await expect(exportToParquet({ ...base, onTypeConflict: 'ignore' as never })).rejects.toThrow(/onTypeConflict/)
    await expect(exportToParquet({ ...base, casts: [{ field: 'value', type: 'int' as never }] })).rejects.toThrow(/invalid cast/)
  })

  it('sends a long field list in a POST body', async () => {
    const names = Array.from({ length: 300 }, (_, i) => `sensor_${String(i).padStart(3, '0')}_reading`)
    const wide: MockMeasurement = {
      fieldTypes: { ...Object.fromEntries(names.map((n) => [n, 'float'])), mixed: ['integer', 'string'] },
      tagKeys: [],
      points: [
        { time: T0 + 1n, tags: {}, fields: { ...Object.fromEntries(names.map((n, i) => [n, i + 0.5])), mixed: 4n } },
        { time: T0 + 2n, tags: {}, fields: { mixed: 'four' } },
      ],
    }
    const server = await startMockInflux({ wide })
    try {
      const result = await exportToParquet({ influx: { url: server.url, database: 'db' }, destination: new LocalDestination(dir), to: TO })
      const rows = await read(result)
      expect(rows.length).toBe(2)
      expect(rows[0]!.sensor_299_reading).toBe(299.5)
      expect([rows[0]!.mixed_integer, rows[0]!.mixed_string, rows[1]!.mixed_integer, rows[1]!.mixed_string]).toEqual([4n, null, null, 'four'])
      const selects = server.queries.map((q, i) => [q, server.methods[i]] as const).filter(([q]) => q.startsWith('SELECT'))
      expect(selects.length).toBeGreaterThan(1)
      expect(selects.every(([q, method]) => q.length > 2000 && method === 'POST')).toBe(true)
    } finally {
      await server.close()
    }
  })
})

describe('planMeasurement', () => {
  const schema: MeasurementSchema = {
    measurement: 'm',
    tags: ['t'],
    fields: [
      { name: 'b', type: 'float', types: ['integer', 'float'] },
      { name: 'a', type: 'string' },
      { name: 'odd "name"', type: 'integer', types: ['integer', 'boolean'] },
    ],
  }

  it('keeps SELECT * and plain columns when nothing conflicts', () => {
    const plan = planMeasurement({ measurement: 'm', tags: ['t'], fields: [{ name: 'a', type: 'string' }] })
    expect(plan).toEqual({
      select: '*',
      conflicts: [],
      columns: [
        { name: 'time', kind: 'time', source: 'time', type: 'timestamp' },
        { name: 't', kind: 'tag', source: 't', type: 'string' },
        { name: 'a', kind: 'field', source: 'a', type: 'string' },
      ],
    })
  })

  it('selects each field once per type it needs', () => {
    const plan = planMeasurement(schema)
    expect(plan.select).toBe('"a"::string, "b"::float, "b"::integer, "odd \\"name\\""::integer, "odd \\"name\\""::boolean')
    expect(plan.width).toBe(6)
    expect(plan.columns.slice(2)).toEqual([
      { name: 'a', kind: 'field', source: 'a', type: 'string', inputs: { string: 1 } },
      { name: 'b_float', kind: 'field', source: 'b', type: 'float', inputs: { float: 2, integer: 3 }, combine: 'split' },
      { name: 'b_integer', kind: 'field', source: 'b', type: 'integer', inputs: { float: 2, integer: 3 }, combine: 'split' },
      { name: 'odd "name"_integer', kind: 'field', source: 'odd "name"', type: 'integer', inputs: { integer: 4 }, combine: 'split' },
      { name: 'odd "name"_boolean', kind: 'field', source: 'odd "name"', type: 'boolean', inputs: { boolean: 5 }, combine: 'split' },
    ])
  })

  it('lists every unsettled conflict in the error', () => {
    expect(() => planMeasurement(schema, { onTypeConflict: 'error', casts: [{ field: 'b', type: 'float', measurement: 'other' }] })).toThrow(
      'field type conflict in measurement "m": "b" (float, integer); "odd \\"name\\"" (integer, boolean)',
    )
    const plan = planMeasurement(schema, {
      onTypeConflict: 'error',
      casts: [
        { field: 'b', type: 'float' },
        { field: 'odd "name"', type: 'string' },
      ],
    })
    expect(plan.conflicts.map((c) => [c.field, c.resolution, c.castTo])).toEqual([
      ['b', 'cast', 'float'],
      ['odd "name"', 'cast', 'string'],
    ])
  })
})

describe('resolveNumeric', () => {
  const INT64_MIN = -(2n ** 63n)
  it('finds the stored value from its float and integer readings', () => {
    // A float shard answers ::integer with the truncated value.
    expect(resolveNumeric(1.5, 1)).toBe(1.5)
    expect(resolveNumeric(-0.5, 0)).toBe(-0.5)
    expect(resolveNumeric(0.1, 0)).toBe(0.1)
    expect(resolveNumeric(1e300, INT64_MIN)).toBe(1e300)
    expect(resolveNumeric(-1e300, INT64_MIN)).toBe(-1e300)
    // A float beyond int64: x86 answers ::integer with the smallest int64.
    expect(resolveNumeric(2 ** 63, INT64_MIN)).toBe(2 ** 63)
    expect(resolveNumeric(2 ** 64, INT64_MIN)).toBe(2 ** 64)
    // An integer shard answers ::float with the nearest double.
    expect(resolveNumeric(7, 7)).toBe(7n)
    expect(resolveNumeric(2 ** 53, BIG)).toBe(BIG)
    expect(resolveNumeric(2n ** 53n, BIG)).toBe(BIG) // large whole floats arrive as bigint
    // The largest int64 values all read as the float 2^63 (seen on real 1.8 and 1.7).
    expect(resolveNumeric(2 ** 63, 2n ** 63n - 1n)).toBe(2n ** 63n - 1n)
    expect(resolveNumeric(2n ** 63n, 2n ** 63n - 2n)).toBe(2n ** 63n - 2n)
    expect(resolveNumeric(-(2 ** 63), INT64_MIN)).toBe(INT64_MIN)
    expect(resolveNumeric(0, 0)).toBe(0n)
    expect(resolveNumeric(-0, 0)).toBe(-0)
    // Only one reading present.
    expect(resolveNumeric(2.5, null)).toBe(2.5)
    expect(resolveNumeric(null, 5)).toBe(5n)
    expect(resolveNumeric(undefined, BIG)).toBe(BIG)
    expect(resolveNumeric(null, null)).toBe(null)
    expect(resolveNumeric('x', true)).toBe(null)
  })
})
