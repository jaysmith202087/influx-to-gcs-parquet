/**
 * Edge cases against a real InfluxDB 1.x server: names that clash, names and
 * values with awkward characters, time ranges with holes, points before
 * 1970, the int64 limits, and names the server does not know.
 *
 * Runs when INFLUX_TEST_URL points at a reachable server; see helpers.ts.
 */
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { asyncBufferFromFile, parquetMetadataAsync } from 'hyparquet'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { InfluxClient, InfluxError, LocalDestination, exportToParquet, safeSegment } from '../../src/index.js'
import type { LpPoint } from '../line-protocol.js'
import { BASE, authHeaders, conn, expectRowsMatch, influxql, reachable, readRaw, run, serverVersion, writePoints } from './helpers.js'

const DAY_NS = 86_400_000_000_000n
const NS_PER_MS = 1_000_000n
const day = (d: number) => new Date(Date.UTC(2024, 0, d))
const T0 = BigInt(day(3).getTime()) * NS_PER_MS
const DB = `i2p_edge_${run}`

/** A tag and a field called `host`, and another pair called `region`. */
function clashPoints(): LpPoint[] {
  return [
    { measurement: 'clash', tags: { host: 'a', region: 'east' }, fields: { host: 'field says a', region: 1n, value: 1.5 }, time: T0 + 1n },
    { measurement: 'clash', tags: { host: 'a', region: 'east' }, fields: { host: 'field says a again', value: 2.5 }, time: T0 + 2n },
    { measurement: 'clash', tags: { host: 'b' }, fields: { region: 2n, value: 3.5 }, time: T0 + 1n },
    // No tags at all: only the field called host.
    { measurement: 'clash', tags: {}, fields: { host: 'no tags here' }, time: T0 + 3n },
  ]
}

const BACKSLASH = 'back\\slash m'
function backslashPoints(): LpPoint[] {
  return [0n, 1n, 2n].map((i): LpPoint => ({
    measurement: BACKSLASH,
    tags: i === 2n ? {} : { 'ta\\g': `C:\\dir\\file ${i}`, plain: `it's ${i}` },
    fields: {
      'fi\\eld': Number(i) + 0.5,
      text: `line one\nline two\ttab "quoted" 'single' {"json":[1,2]} ${i}`,
      ends: `ends with a backslash ${i} \\`,
    },
    time: T0 + i * 1_000_000_007n,
  }))
}

const INT64_MIN = -9_223_372_036_854_775_808n
const INT64_MAX = 9_223_372_036_854_775_807n
/** Points on both sides of 1970, with a whole day (30 Dec 1969) left empty. */
function oldPoints(): LpPoint[] {
  const at = (time: bigint, n: bigint, f: number): LpPoint => ({ measurement: 'old', tags: { src: 's' }, fields: { n, f }, time })
  return [
    at(-3n * DAY_NS + 5n, INT64_MIN, -0.5), // 29 Dec 1969 00:00:00.000000005
    at(-2n * DAY_NS - 1n, -1n, 1e-7), // 29 Dec 1969 23:59:59.999999999
    at(-1n, INT64_MAX, 2.5), // one nanosecond before 1970
    at(0n, 0n, 0), // the epoch itself
    at(1n, 1n, 1),
    at(DAY_NS + 123_456_789n, INT64_MIN + 1n, -1e300), // 2 Jan 1970
  ]
}

/** Three names that an "anything odd becomes _" rule would file in one folder. */
const TWINS = ['tw/in', 'tw in', 'tw_in']
function twinPoints(): LpPoint[] {
  return TWINS.flatMap((measurement, m) =>
    Array.from({ length: m + 1 }, (_, i): LpPoint => ({ measurement, tags: {}, fields: { v: BigInt(m * 10 + i) }, time: T0 + BigInt(i) })),
  )
}

describe.skipIf(!reachable)(`real InfluxDB edge cases (${serverVersion ?? 'not reachable'})`, { timeout: 60_000 }, () => {
  const clash = clashPoints()
  const backslash = backslashPoints()
  const old = oldPoints()
  const twins = twinPoints()
  let dir: string
  let n = 0
  const freshDir = () => join(dir, String(n++))

  beforeAll(async () => {
    dir = await mkdtemp(join(tmpdir(), 'i2p-edge-'))
    await influxql(`CREATE DATABASE "${DB}"`)
    await writePoints(DB, [...clash, ...backslash, ...old, ...twins])
  }, 120_000)

  afterAll(async () => {
    await influxql(`DROP DATABASE "${DB}"`).catch(() => {})
    await rm(dir, { recursive: true, force: true })
  })

  it('keeps a tag and a field with the same name apart', async () => {
    const schema = await new InfluxClient(conn(DB)).describeMeasurement('clash')
    expect([...schema.tags].sort()).toEqual(['host', 'region'])
    expect(Object.fromEntries(schema.fields.map((f) => [f.name, f.type]))).toEqual({ host: 'string', region: 'integer', value: 'float' })

    const out = freshDir()
    const result = await exportToParquet({ influx: conn(DB), destination: new LocalDestination(out), measurements: ['clash'], to: day(4) })
    const meta = await parquetMetadataAsync(await asyncBufferFromFile(join(out, result.files[0]!.path)))
    expect(meta.schema.map((s) => s.name)).toEqual(['root', 'time', 'host', 'region', 'host_field', 'region_field', 'value'])
    expectRowsMatch(await readRaw(out, result), clash, ['host', 'region'], ['host', 'region', 'value'], (field) =>
      field === 'value' ? field : `${field}_field`,
    )
  })

  it('handles backslashes in names and line breaks, tabs and quotes in strings', async () => {
    const client = new InfluxClient(conn(DB))
    expect(await client.listMeasurements()).toContain(BACKSLASH)
    const schema = await client.describeMeasurement(BACKSLASH)
    expect([...schema.tags].sort()).toEqual(['plain', 'ta\\g'])
    expect(schema.fields.map((f) => f.name).sort()).toEqual(['ends', 'fi\\eld', 'text'])

    const out = freshDir()
    const result = await exportToParquet({ influx: conn(DB), destination: new LocalDestination(out), measurements: [BACKSLASH], to: day(4) })
    expect(result.rows).toBe(3)
    expect(result.files[0]!.path).toMatch(/^[\w./=-]+$/)
    expectRowsMatch(await readRaw(out, result), backslash, ['plain', 'ta\\g'], ['fi\\eld', 'text', 'ends'])
  })

  it('exports points before 1970 and the int64 limits, and writes no file for an empty window', async () => {
    const client = new InfluxClient(conn(DB))
    expect(await client.edgeTime('old', 'first')).toBe(-3n * DAY_NS + 5n)

    const out = freshDir()
    const windows: [string, number][] = []
    const result = await exportToParquet({
      influx: conn(DB),
      destination: new LocalDestination(out),
      measurements: ['old'],
      to: new Date(Date.UTC(1970, 0, 4)),
      resume: true,
      onProgress: (e) => e.type === 'window-complete' && windows.push([e.windowStart.toISOString().slice(0, 10), e.rows]),
    })
    // Six daily windows are read; 30 Dec and 3 Jan hold nothing and get no file.
    expect(windows).toEqual([
      ['1969-12-29', 2],
      ['1969-12-30', 0],
      ['1969-12-31', 1],
      ['1970-01-01', 2],
      ['1970-01-02', 1],
      ['1970-01-03', 0],
    ])
    expect(result.files.map((f) => [f.path, f.rows])).toEqual([
      [`${DB}/old/dt=1969-12-29/old-19691229T000000Z-0000.parquet`, 2],
      [`${DB}/old/dt=1969-12-31/old-19691231T000000Z-0000.parquet`, 1],
      [`${DB}/old/dt=1970-01-01/old-19700101T000000Z-0000.parquet`, 2],
      [`${DB}/old/dt=1970-01-02/old-19700102T000000Z-0000.parquet`, 1],
    ])
    expect((await readdir(out, { recursive: true })).filter((f) => f.endsWith('.parquet')).length).toBe(4)
    expectRowsMatch(await readRaw(out, result), old, ['src'], ['n', 'f'])

    // The checkpoint moved past the empty windows too, so nothing is read twice.
    const checkpoint = JSON.parse(await readFile(join(out, DB, '_checkpoints', 'old.json'), 'utf8')) as { completedThroughNs: string }
    expect(checkpoint.completedThroughNs).toBe(String(3n * DAY_NS))
    const again = await exportToParquet({
      influx: conn(DB),
      destination: new LocalDestination(out),
      measurements: ['old'],
      to: new Date(Date.UTC(1970, 0, 4)),
      resume: true,
    })
    expect(again.files).toEqual([])
  })

  it('gives measurements whose names differ only in special characters their own folders', async () => {
    const out = freshDir()
    const result = await exportToParquet({ influx: conn(DB), destination: new LocalDestination(out), measurements: TWINS, to: day(4), resume: true })
    expect(result.files.map((f) => f.rows)).toEqual([1, 2, 3])
    const folders = result.files.map((f) => f.path.split('/')[1])
    expect(folders).toEqual(TWINS.map(safeSegment))
    expect(new Set(folders).size).toBe(3)
    expect((await readdir(join(out, DB, '_checkpoints'))).length).toBe(3)
    const values = (await readRaw(out, result)).map((r) => r.v)
    expect(values).toEqual(twins.map((p) => p.fields.v))
  })

  it('reports a missing retention policy clearly', async () => {
    const attempt = exportToParquet({
      influx: { ...conn(DB), retentionPolicy: `typo_${run}` },
      destination: new LocalDestination(freshDir()),
      measurements: ['clash'],
      to: day(4),
    })
    await expect(attempt).rejects.toThrow(InfluxError)
    await expect(attempt).rejects.toThrow(/retention policy not found/i)
    expect(await new InfluxClient(conn(DB)).retentionPolicyExists('autogen')).toBe(true)
  })

  it('reads fields from one retention policy only, but sees tag keys from all of them', async () => {
    // InfluxDB keeps field keys per retention policy and tag keys per database.
    await influxql(`CREATE RETENTION POLICY "other" ON "${DB}" DURATION INF REPLICATION 1`)
    const other: LpPoint[] = [{ measurement: 'clash', tags: { only_other: 'yes' }, fields: { extra: true }, time: T0 + 9n }]
    await writePoints(DB, other, 'other')
    const schema = await new InfluxClient({ ...conn(DB), retentionPolicy: 'other' }).describeMeasurement('clash')
    expect(schema.fields).toEqual([{ name: 'extra', type: 'boolean' }])
    expect([...schema.tags].sort()).toEqual(['host', 'only_other', 'region'])

    const out = freshDir()
    const result = await exportToParquet({
      influx: { ...conn(DB), retentionPolicy: 'other' },
      destination: new LocalDestination(out),
      measurements: ['clash'],
      to: day(4),
    })
    // The rows are right; host and region are simply empty columns here.
    expect(await readRaw(out, result)).toEqual([{ time: T0 + 9n, host: null, only_other: 'yes', region: null, extra: true }])
  })

  it('finds that InfluxDB itself refuses a tag, and drops a field, called "time"', async () => {
    // So a column can never clash with the time column.
    const write = (line: string) => fetch(`${BASE}/write?${new URLSearchParams({ db: DB, precision: 'ns' })}`, { method: 'POST', headers: authHeaders, body: line })
    expect((await write(`timed,time=x v=2i ${T0}`)).status).toBe(400)
    expect((await write(`timed time=5i,v=1i ${T0}`)).status).toBe(204)
    const schema = await new InfluxClient(conn(DB)).describeMeasurement('timed')
    expect(schema).toEqual({ measurement: 'timed', tags: [], fields: [{ name: 'v', type: 'integer' }] })
  })

  it('exports nothing, without an error, for a measurement that does not exist', async () => {
    const skipped: string[] = []
    const result = await exportToParquet({
      influx: conn(DB),
      destination: new LocalDestination(freshDir()),
      measurements: ['no such measurement'],
      to: day(4),
      onProgress: (e) => e.type === 'measurement-skip' && skipped.push(`${e.measurement}: ${e.reason}`),
    })
    expect(result.files).toEqual([])
    expect(skipped).toEqual(['no such measurement: no fields found'])
  })
})
