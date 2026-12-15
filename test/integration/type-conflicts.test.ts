/**
 * A field whose type differs between shards, against a real InfluxDB 1.x.
 *
 * InfluxDB fixes a field's type per shard, so writing a float in one week
 * and an integer, a string or a boolean in other weeks is accepted. A plain
 * SELECT then returns one type only. These tests record what the server does
 * and check that the export keeps every value.
 *
 * Runs when INFLUX_TEST_URL points at a reachable server; see helpers.ts.
 */
import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { promisify } from 'node:util'
import { asyncBufferFromFile, parquetMetadataAsync, parquetReadObjects } from 'hyparquet'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { FieldTypeConflictError, InfluxClient, LocalDestination, exportToParquet, type TypeConflict } from '../../src/index.js'
import { parseLossless } from '../../src/influx.js'
import type { LpPoint } from '../line-protocol.js'
import { BASE, PASSWORD, USERNAME, authHeaders, conn, influxql, reachable, readRaw, run, serverVersion, writePoints, type Row } from './helpers.js'

const DAY_MS = 86_400_000
const NS_PER_MS = 1_000_000n
const at = (month: number, dayOfMonth: number, offset: bigint) => BigInt(Date.UTC(2024, month, dayOfMonth)) * NS_PER_MS + offset
const DB = `i2p_types_${run}`
const BIG = 9_007_199_254_740_993n // 2^53 + 1: not a double
const TO = new Date(Date.UTC(2024, 1, 15))
const WEEK = 7 * DAY_MS

/**
 * `value` is a string, then a float, an integer, a string and a boolean, two
 * weeks apart so every type sits in its own shard (shards cover one week).
 * `host` is both a tag and a field, and `value_float` is a real field with
 * the name the float column of `value` would otherwise get.
 */
const shards: LpPoint[][] = [
  [{ measurement: 'mix', tags: { host: 'a' }, fields: { value: 'text only' }, time: at(-1, 20, 7n) }],
  [
    { measurement: 'mix', tags: { host: 'a' }, fields: { value: 1.5, count: BIG, host: 'field a', value_float: 0.25 }, time: at(0, 3, 1n) },
    { measurement: 'mix', tags: { host: 'a' }, fields: { value: 2 }, time: at(0, 3, 2n) },
    { measurement: 'mix', tags: { host: 'a' }, fields: { value: -0.5 }, time: at(0, 3, 3n) },
    { measurement: 'mix', tags: {}, fields: { value: 1e300 }, time: at(0, 3, 4n) },
    { measurement: 'mix', tags: {}, fields: { value: 2 ** 63 }, time: at(0, 3, 5n) },
    { measurement: 'mix', tags: {}, fields: { value: 2 ** 60 }, time: at(0, 3, 6n) },
  ],
  [
    { measurement: 'mix', tags: { host: 'b' }, fields: { value: BIG, count: 1n }, time: at(0, 17, 1n) },
    { measurement: 'mix', tags: { host: 'b' }, fields: { value: -7n }, time: at(0, 17, 2n) },
    { measurement: 'mix', tags: {}, fields: { value: 9_223_372_036_854_775_807n }, time: at(0, 17, 3n) },
  ],
  [
    { measurement: 'mix', tags: {}, fields: { value: 'words', count: 2n }, time: at(0, 31, 1n) },
    { measurement: 'mix', tags: { host: 'a' }, fields: { value: 'only words' }, time: at(0, 31, 2n) },
  ],
  [
    { measurement: 'mix', tags: {}, fields: { value: true }, time: at(1, 14, 1n) },
    { measurement: 'mix', tags: { host: 'b' }, fields: { value: false, count: 3n }, time: at(1, 14, 2n) },
  ],
]
const points = shards.flat()

/** A measurement wide enough that its field list does not fit in a URL. */
const WIDE_FIELDS = Array.from({ length: 250 }, (_, i) => `sensor ${String(i).padStart(3, '0')} "reading"`)
const wide: LpPoint[][] = [
  [{ measurement: 'wide', tags: { site: 'x' }, fields: { ...Object.fromEntries(WIDE_FIELDS.map((n, i) => [n, i + 0.5])), mixed: 4n }, time: at(0, 3, 1n) }],
  [{ measurement: 'wide', tags: { site: 'x' }, fields: { mixed: 'four' }, time: at(0, 17, 1n) }],
]

/** The row a point should become when `value` is split into one column per type. */
function splitRow(p: LpPoint): Row {
  const v = p.fields.value
  const whole = typeof v === 'number' && Number.isInteger(v) && Math.abs(v) < 2 ** 63
  return {
    time: p.time,
    host: p.tags.host ?? null,
    count: p.fields.count ?? null,
    host_field: p.fields.host ?? null,
    // A whole-number float reads the same as an integer and is filed there.
    value_float_field: typeof v === 'number' && !whole ? v : null,
    value_integer: typeof v === 'bigint' ? v : whole ? BigInt(v) : null,
    value_string: typeof v === 'string' ? v : null,
    value_boolean: typeof v === 'boolean' ? v : null,
    value_float: p.fields.value_float ?? null,
  }
}

const byTime = (rows: Row[]) => [...rows].sort((a, b) => ((a.time as bigint) < (b.time as bigint) ? -1 : 1))

async function query(q: string): Promise<{ columns: string[]; values: unknown[][] }[]> {
  const res = await fetch(`${BASE}/query?${new URLSearchParams({ db: DB, q, epoch: 'ns' })}`, { headers: authHeaders })
  // Times and large integers do not fit a JS number; they come back as bigint.
  const doc = parseLossless(await res.text()) as { results: { error?: string; series?: { columns: string[]; values: unknown[][] }[] }[] }
  if (doc.results[0]?.error) throw new Error(doc.results[0].error)
  return doc.results[0]?.series ?? []
}

describe.skipIf(!reachable)(`real InfluxDB field type conflicts (${serverVersion ?? 'not reachable'})`, { timeout: 60_000 }, () => {
  let dir: string
  let n = 0
  const freshDir = () => join(dir, String(n++))

  beforeAll(async () => {
    dir = await mkdtemp(join(tmpdir(), 'i2p-types-'))
    await influxql(`CREATE DATABASE "${DB}"`)
    // One request per shard, so a refused type would fail loudly here.
    for (const batch of [...shards, ...wide]) await writePoints(DB, batch)
  }, 120_000)

  afterAll(async () => {
    await influxql(`DROP DATABASE "${DB}"`).catch(() => {})
    await rm(dir, { recursive: true, force: true })
  })

  it('records what InfluxDB itself does with the conflict', async () => {
    // The field is listed once per type.
    const keys = (await query('SHOW FIELD KEYS FROM "mix"'))[0]!.values.filter((v) => v[0] === 'value').map((v) => v[1])
    expect([...keys].sort()).toEqual(['boolean', 'float', 'integer', 'string'])
    const schema = await new InfluxClient(conn(DB)).describeMeasurement('mix')
    expect(schema.fields.find((f) => f.name === 'value')).toEqual({ name: 'value', type: 'float', types: ['float', 'integer', 'string', 'boolean'] })
    expect(schema.fields.find((f) => f.name === 'count')).toEqual({ name: 'count', type: 'integer' })

    // SELECT * answers with floats only: integers are converted (2^53 + 1
    // loses its last digit) and the six string and boolean values are gone,
    // together with the rows that held nothing else.
    const star = (await query('SELECT * FROM "mix"'))[0]!
    const value = star.columns.indexOf('value')
    const seen = new Map(star.values.map((row) => [BigInt(row[0] as bigint), row[value]]))
    expect(seen.get(at(0, 3, 1n))).toBe(1.5)
    expect(seen.get(at(0, 17, 2n))).toBe(-7)
    expect(Number(seen.get(at(0, 17, 1n)))).toBe(2 ** 53)
    expect(seen.get(at(0, 31, 1n)) ?? null).toBe(null)
    expect(seen.has(at(-1, 20, 7n))).toBe(false)
    expect(seen.has(at(0, 31, 2n))).toBe(false)
    expect(seen.has(at(1, 14, 1n))).toBe(false)

    // Asked for both, a float shard also answers as an integer (cut off) and
    // an integer shard also answers as a float.
    const both = (await query('SELECT "value"::float, "value"::integer, "value"::string, "value"::boolean FROM "mix"'))[0]!
    expect(both.columns).toEqual(['time', 'value', 'value_1', 'value_2', 'value_3'])
    const readings = new Map(both.values.map((row) => [BigInt(row[0] as bigint), row.slice(1)]))
    expect(readings.get(at(0, 3, 1n))).toEqual([1.5, 1, null, null])
    expect(readings.get(at(0, 3, 3n))).toEqual([-0.5, 0, null, null])
    expect(readings.get(at(0, 17, 2n))).toEqual([-7, -7, null, null])
    expect(readings.get(at(0, 31, 2n))).toEqual([null, null, 'only words', null])
    expect(readings.get(at(1, 14, 1n))).toEqual([null, null, null, true])
    expect(both.values.length).toBe(points.length)
  })

  it('exports one column per type and loses no value and no row', async () => {
    const out = freshDir()
    const conflicts: TypeConflict[] = []
    const result = await exportToParquet({
      influx: conn(DB),
      destination: new LocalDestination(out),
      measurements: ['mix'],
      to: TO,
      windowMs: WEEK,
      onProgress: (e) => e.type === 'type-conflict' && conflicts.push(e.conflict),
    })
    const expected: TypeConflict = {
      field: 'value',
      types: ['float', 'integer', 'string', 'boolean'],
      resolution: 'split',
      columns: ['value_float_field', 'value_integer', 'value_string', 'value_boolean'],
    }
    expect(conflicts).toEqual([expected])
    const meta = await parquetMetadataAsync(await asyncBufferFromFile(join(out, result.files[0]!.path)))
    expect(Object.fromEntries(meta.schema.slice(1).map((s) => [s.name, s.type]))).toEqual({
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
    const kv = Object.fromEntries((meta.key_value_metadata ?? []).map((e) => [e.key, e.value]))
    expect(JSON.parse(kv['influx.type_conflicts']!)).toEqual([expected])

    // The first file is the week of the string-only point, which a plain
    // SELECT * cannot see.
    expect(result.files[0]!.windowStart.getTime()).toBeLessThanOrEqual(Date.UTC(2023, 11, 20))
    expect(result.files.map((f) => f.rows)).toEqual(shards.map((s) => s.length))
    expect(byTime(await readRaw(out, result))).toEqual(byTime(points.map(splitRow)))
  })

  it('casts to integer the way InfluxDB does', async () => {
    const out = freshDir()
    const result = await exportToParquet({
      influx: conn(DB),
      destination: new LocalDestination(out),
      measurements: ['mix'],
      to: TO,
      windowMs: WEEK,
      casts: [{ field: 'value', type: 'integer' }],
    })
    const rows = await readRaw(out, result)
    const values = new Map(rows.map((r) => [r.time, r.value]))
    expect(values.get(at(0, 3, 1n))).toBe(1n)
    expect(values.get(at(0, 3, 2n))).toBe(2n)
    expect(values.get(at(0, 3, 3n))).toBe(0n)
    expect(values.get(at(0, 3, 6n))).toBe(2n ** 60n)
    expect(values.get(at(0, 17, 1n))).toBe(BIG)
    expect(values.get(at(0, 17, 3n))).toBe(9_223_372_036_854_775_807n)
    // Strings and booleans cannot be integers: the value is null, and a
    // point with no other field has no row at all.
    expect(values.get(at(0, 31, 1n))).toBe(null)
    expect(values.get(at(1, 14, 2n))).toBe(null)
    expect(values.has(at(0, 31, 2n))).toBe(false)
    expect(values.has(at(1, 14, 1n))).toBe(false)
    expect(values.has(at(-1, 20, 7n))).toBe(false)
    expect(rows.length).toBe(points.length - 3)
  })

  it('casts to string keeping every value as text, and to float', async () => {
    const out = freshDir()
    const result = await exportToParquet({
      influx: conn(DB),
      destination: new LocalDestination(out),
      measurements: ['mix'],
      to: TO,
      windowMs: WEEK,
      casts: [{ field: 'value', type: 'string' }],
    })
    const rows = byTime(await readRaw(out, result))
    expect(rows.map((r) => r.value)).toEqual([
      'text only',
      '1.5',
      '2',
      '-0.5',
      '1e+300',
      '9223372036854776000',
      '1152921504606846976',
      '9007199254740993',
      '-7',
      '9223372036854775807',
      'words',
      'only words',
      'true',
      'false',
    ])

    const floatOut = freshDir()
    const asFloat = await exportToParquet({
      influx: conn(DB),
      destination: new LocalDestination(floatOut),
      measurements: ['mix'],
      to: TO,
      windowMs: WEEK,
      casts: [{ field: 'value', type: 'float' }],
    })
    const floats = new Map((await readRaw(floatOut, asFloat)).map((r) => [r.time, r.value]))
    expect(floats.get(at(0, 3, 4n))).toBe(1e300)
    expect(floats.get(at(0, 17, 1n))).toBe(2 ** 53)
    expect(floats.get(at(0, 17, 2n))).toBe(-7)
    expect(floats.get(at(0, 31, 1n))).toBe(null)
  })

  it('stops before writing anything in error mode', async () => {
    const out = freshDir()
    const attempt = exportToParquet({ influx: conn(DB), destination: new LocalDestination(out), to: TO, windowMs: WEEK, onTypeConflict: 'error' })
    await expect(attempt).rejects.toThrow(FieldTypeConflictError)
    await expect(attempt).rejects.toThrow(/"value" \(float, integer, string, boolean\)/)
    expect(existsSync(out) ? await readdir(out) : []).toEqual([])
  })

  it('sends a field list too long for a URL in the request body', async () => {
    const out = freshDir()
    const result = await exportToParquet({ influx: conn(DB), destination: new LocalDestination(out), measurements: ['wide'], to: TO, windowMs: WEEK })
    const rows = byTime(await readRaw(out, result))
    expect(rows.length).toBe(2)
    expect(Object.keys(rows[0]!).length).toBe(WIDE_FIELDS.length + 4)
    WIDE_FIELDS.forEach((name, i) => expect(rows[0]![name], name).toBe(i + 0.5))
    expect([rows[0]!.mixed_integer, rows[0]!.mixed_string, rows[1]!.mixed_integer, rows[1]!.mixed_string]).toEqual([4n, null, null, 'four'])
    expect(rows[1]!.site).toBe('x')
  })

  // Needs `npm run build` first; the CI integration job builds before testing.
  const cli = resolve('dist/cli.js')
  it.skipIf(!existsSync(cli))('offers both choices on the command line', async () => {
    const env = { ...process.env, ...(USERNAME === undefined ? {} : { INFLUX_USERNAME: USERNAME, INFLUX_PASSWORD: PASSWORD ?? '' }) }
    const base = [cli, '--url', BASE, '--database', DB, '--measurement', 'mix', '--to', '2024-02-15', '--window', '7d']
    const out = freshDir()
    const ok = await promisify(execFile)(process.execPath, [...base, '--out-dir', out, '--cast', 'value=string', '--quiet'], { env })
    expect(ok.stdout).toMatch(new RegExp(`^Exported ${points.length} rows in 5 files `))
    expect(ok.stderr).toContain('field "value" is float and integer and string and boolean in different shards; read as string (--cast)')
    const files = (await readdir(out, { recursive: true })).filter((f) => f.endsWith('.parquet')).sort()
    const first = await parquetReadObjects({ file: await asyncBufferFromFile(join(out, files[0]!)), utf8: true })
    expect(first.map((r) => r.value)).toEqual(['text only'])

    const refused = await promisify(execFile)(process.execPath, [...base, '--out-dir', freshDir(), '--on-type-conflict', 'error'], { env }).then(
      () => null,
      (err: { code: number; stderr: string }) => err,
    )
    expect(refused?.code).toBe(1)
    expect(refused?.stderr).toContain('field type conflict in measurement "mix"')
  })
})
