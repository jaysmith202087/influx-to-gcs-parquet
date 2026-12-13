/**
 * Integration tests against a real InfluxDB 1.x server.
 *
 * They run when INFLUX_TEST_URL points at a reachable server (CI starts
 * influxdb:1.8 as a service container) and skip themselves otherwise.
 * With INFLUX_TEST_REQUIRED=1 an unreachable server is a failure, so CI can
 * never pass by silently skipping.
 *
 * Each run creates its own databases and drops them afterwards.
 */
import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { promisify } from 'node:util'
import { asyncBufferFromFile, parquetMetadataAsync, parquetReadObjects } from 'hyparquet'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { InfluxClient, InfluxError, LocalDestination, exportToParquet, type ExportResult } from '../../src/index.js'
import { toLineProtocol, type LpPoint } from '../line-protocol.js'

const BASE = (process.env.INFLUX_TEST_URL ?? '').replace(/\/+$/, '')
const REQUIRED = process.env.INFLUX_TEST_REQUIRED === '1'
const USERNAME = process.env.INFLUX_TEST_USERNAME
const PASSWORD = process.env.INFLUX_TEST_PASSWORD

const authHeaders: Record<string, string> =
  USERNAME === undefined ? {} : { authorization: `Basic ${Buffer.from(`${USERNAME}:${PASSWORD ?? ''}`).toString('base64')}` }

async function ping(): Promise<string | null> {
  if (!BASE) return null
  // The container may still be starting; give it a little while.
  const deadline = Date.now() + (REQUIRED ? 60_000 : 1_500)
  for (;;) {
    try {
      const res = await fetch(`${BASE}/ping`, { headers: authHeaders, signal: AbortSignal.timeout(1_500) })
      if (res.status === 204 || res.ok) return res.headers.get('x-influxdb-version') ?? 'unknown'
    } catch {
      // not up yet
    }
    if (Date.now() > deadline) return null
    await new Promise((r) => setTimeout(r, 500))
  }
}

const serverVersion = await ping()
const reachable = serverVersion !== null

const DAY_NS = 86_400_000_000_000n
const NS_PER_MS = 1_000_000n
const day = (d: number) => new Date(Date.UTC(2024, 0, d))
// Wed 3 Jan 2024. InfluxDB's default 7-day shard groups roll over on
// Thursdays, so the two days of data below sit in two different shards.
const T0 = BigInt(day(3).getTime()) * NS_PER_MS

const run = `${Date.now().toString(36)}_${Math.floor(Math.random() * 1e6).toString(36)}`
const DB_MAIN = `i2p_main_${run}`
const DB_STATE = `i2p_state_${run}`

async function influxql(q: string, db?: string): Promise<void> {
  const body = new URLSearchParams({ q })
  if (db) body.set('db', db)
  const res = await fetch(`${BASE}/query`, { method: 'POST', headers: authHeaders, body })
  const text = await res.text()
  if (!res.ok) throw new Error(`${q}: HTTP ${res.status} ${text}`)
  const doc = JSON.parse(text) as { error?: string; results?: { error?: string }[] }
  const error = doc.error ?? doc.results?.find((r) => r.error)?.error
  if (error) throw new Error(`${q}: ${error}`)
}

async function writePoints(db: string, points: LpPoint[], rp?: string): Promise<void> {
  const params = new URLSearchParams({ db, precision: 'ns' })
  if (rp) params.set('rp', rp)
  for (let i = 0; i < points.length; i += 5000) {
    const res = await fetch(`${BASE}/write?${params}`, {
      method: 'POST',
      headers: authHeaders,
      body: toLineProtocol(points.slice(i, i + 5000)),
    })
    if (res.status !== 204) throw new Error(`write failed: HTTP ${res.status} ${await res.text()}`)
  }
}

const FLOATS = [
  0.1 + 0.2,
  -1.5,
  3, // whole-number float: InfluxDB prints it as "3"
  1e20, // printed as a 21-digit integer, beyond int64
  1e21,
  2 ** 53 + 2,
  5e-324,
  1.7976931348623157e308,
  -123456.789e-12,
]
const INTS = [0n, -1n, 42n, 9_007_199_254_740_993n, -9_007_199_254_740_993n, 9_223_372_036_854_775_807n, -9_223_372_036_854_775_807n]

/** 9000 points, three series, two days, every field type, sparse fields and tags. */
function cpuPoints(): LpPoint[] {
  const points: LpPoint[] = []
  const hosts: [string, Record<string, string>, bigint][] = [
    ['a', { host: 'a', region: 'us-east' }, 1n],
    ['b', { host: 'b' }, 3n],
    ['c', { host: 'c', region: 'eu-west', rack: 'r7' }, 7n],
  ]
  for (let i = 0; i < 3000; i++) {
    for (const [host, tags, offset] of hosts) {
      points.push({
        measurement: 'cpu',
        tags,
        // Odd nanosecond offsets: these cannot survive a JS number.
        time: T0 + (BigInt(i) * 2n * DAY_NS) / 3000n + offset,
        fields: {
          usage: i / 7,
          ...(i % 2 === 0 ? { extreme: FLOATS[(i / 2) % FLOATS.length]! } : {}),
          ...(i % 3 === 0 ? { count: INTS[(i / 3) % INTS.length]! } : {}),
          ...(i % 5 === 0 ? { note: `it's "quoted", back\\slash, ünï✓ ${host} ${i}` } : {}),
          ok: i % 2 === 0,
        },
      })
    }
  }
  return points
}

const ODD = 'odd "name", x=1/ü'
function oddPoints(): LpPoint[] {
  return [0n, 1n, 2n].map((i): LpPoint => ({
    measurement: ODD,
    tags: i === 2n ? {} : { 'data center': 'eu west,zone=1 "a"', 'k,=v': `v${i}` },
    fields: { 'load "1m"': 1.25 + Number(i), π: 100n + i, 'a,b=c d': `text ${i}` },
    time: T0 + i * 1_000_000_007n,
  }))
}

type Row = Record<string, unknown>

async function readRaw(dir: string, result: ExportResult): Promise<Row[]> {
  const rows: Row[] = []
  for (const f of result.files) {
    const file = await asyncBufferFromFile(join(dir, f.path))
    // Keep the int64 time as a bigint so nanoseconds can be compared exactly.
    rows.push(...(await parquetReadObjects({ file, utf8: true, parsers: { timestampFromNanoseconds: (v: bigint) => v } as never })))
  }
  return rows
}

/** Compare exported rows with the points that were written, value by value. */
function expectRowsMatch(rows: Row[], points: LpPoint[], tagKeys: string[], fieldKeys: string[]) {
  const key = (time: unknown, tags: Record<string, unknown>) => `${time}|${tagKeys.map((k) => tags[k] ?? '').join('|')}`
  expect(rows.length).toBe(points.length)
  const got = new Map(rows.map((r) => [key(r.time, r), r]))
  expect(got.size).toBe(points.length)
  for (const p of points) {
    const row = got.get(key(p.time, p.tags))
    expect(row, `row at ${p.time} ${JSON.stringify(p.tags)}`).toBeDefined()
    for (const k of tagKeys) expect(row![k] ?? null, `tag ${k} at ${p.time}`).toBe(p.tags[k] ?? null)
    for (const k of fieldKeys) expect(row![k] ?? null, `field ${k} at ${p.time}`).toBe(p.fields[k] ?? null)
  }
}

describe('real InfluxDB availability', () => {
  it.skipIf(!REQUIRED)('is reachable when INFLUX_TEST_REQUIRED=1', () => {
    expect(reachable, `no InfluxDB answered at INFLUX_TEST_URL="${BASE}"`).toBe(true)
  })
})

describe.skipIf(!reachable)(`real InfluxDB (${serverVersion ?? 'not reachable'})`, { timeout: 60_000 }, () => {
  const cpu = cpuPoints()
  const odd = oddPoints()
  let dir: string
  let n = 0
  const freshDir = () => join(dir, String(n++))
  const conn = (database: string) => ({ url: BASE, database, username: USERNAME, password: PASSWORD })

  beforeAll(async () => {
    dir = await mkdtemp(join(tmpdir(), 'i2p-real-'))
    await influxql(`CREATE DATABASE "${DB_MAIN}"`)
    await influxql(`CREATE DATABASE "${DB_STATE}"`)
    await writePoints(DB_MAIN, [...cpu, ...odd])
  }, 120_000)

  afterAll(async () => {
    await influxql(`DROP DATABASE "${DB_MAIN}"`).catch(() => {})
    await influxql(`DROP DATABASE "${DB_STATE}"`).catch(() => {})
    await rm(dir, { recursive: true, force: true })
  })

  it('reports the schema InfluxDB holds', async () => {
    const client = new InfluxClient(conn(DB_MAIN))
    expect((await client.listMeasurements()).sort()).toEqual(['cpu', ODD].sort())
    const schema = await client.describeMeasurement('cpu')
    expect([...schema.tags].sort()).toEqual(['host', 'rack', 'region'])
    expect(Object.fromEntries(schema.fields.map((f) => [f.name, f.type]))).toEqual({
      usage: 'float',
      extreme: 'float',
      count: 'integer',
      note: 'string',
      ok: 'boolean',
    })
    expect(await client.edgeTime('cpu', 'first')).toBe(T0 + 1n)
    expect(await client.edgeTime('cpu', 'last')).toBe(cpu.at(-1)!.time)
    expect(await client.databaseExists()).toBe(true)
    expect(await new InfluxClient(conn(`i2p_missing_${run}`)).databaseExists()).toBe(false)
  })

  it('exports every row exactly: tags, all field types, int64 and nanoseconds', async () => {
    const out = freshDir()
    const result = await exportToParquet({
      influx: { ...conn(DB_MAIN), chunkSize: 700 },
      destination: new LocalDestination(out),
      measurements: ['cpu'],
      to: day(5),
      rowGroupSize: 1000,
    })
    expect(result.rows).toBe(9000)
    expect(result.files.map((f) => f.path)).toEqual([
      `${DB_MAIN}/cpu/dt=2024-01-03/cpu-20240103T000000Z-0000.parquet`,
      `${DB_MAIN}/cpu/dt=2024-01-04/cpu-20240104T000000Z-0000.parquet`,
    ])
    expect(result.files.map((f) => f.rows)).toEqual([4500, 4500])

    const meta = await parquetMetadataAsync(await asyncBufferFromFile(join(out, result.files[0]!.path)))
    expect(meta.schema.map((s) => s.name)).toEqual(['root', 'time', 'host', 'rack', 'region', 'count', 'extreme', 'note', 'ok', 'usage'])
    expect(meta.schema[1]!.logical_type).toMatchObject({ type: 'TIMESTAMP', unit: 'NANOS' })
    expect(meta.row_groups.length).toBeGreaterThan(1)

    expectRowsMatch(await readRaw(out, result), cpu, ['host', 'rack', 'region'], ['usage', 'extreme', 'count', 'note', 'ok'])
  })

  it('gives the same rows whatever the chunk and window size', async () => {
    const out = freshDir()
    const result = await exportToParquet({
      influx: { ...conn(DB_MAIN), chunkSize: 1 },
      destination: new LocalDestination(out),
      measurements: ['cpu'],
      from: day(3),
      to: new Date(day(3).getTime() + 3 * 3_600_000),
      windowMs: 3_600_000,
    })
    const expected = cpu.filter((p) => p.time < T0 + 3n * 3_600_000_000_000n)
    expect(result.files.length).toBe(3)
    expectRowsMatch(await readRaw(out, result), expected, ['host', 'rack', 'region'], ['usage', 'extreme', 'count', 'note', 'ok'])
  })

  it('handles special characters in measurement, tag and field names', async () => {
    const out = freshDir()
    const result = await exportToParquet({
      influx: conn(DB_MAIN),
      destination: new LocalDestination(out),
      measurements: [ODD],
      to: day(4),
    })
    expect(result.rows).toBe(3)
    expect(result.files[0]!.path).toMatch(/^[\w./=-]+$/)
    expectRowsMatch(await readRaw(out, result), odd, ['data center', 'k,=v'], ['load "1m"', 'π', 'a,b=c d'])
  })

  it('discovers every measurement and writes nothing for an empty range', async () => {
    const all = await exportToParquet({ influx: conn(DB_MAIN), destination: new LocalDestination(freshDir()), to: day(5) })
    expect(all.rows).toBe(9003)

    const out = freshDir()
    const skipped: string[] = []
    const empty = await exportToParquet({
      influx: conn(DB_MAIN),
      destination: new LocalDestination(out),
      from: new Date(Date.UTC(2023, 5, 1)),
      to: new Date(Date.UTC(2023, 5, 3)),
      resume: true,
      onProgress: (e) => e.type === 'measurement-skip' && skipped.push(e.measurement),
    })
    expect(empty).toEqual({ rows: 0, bytes: 0, files: [] })
    expect(skipped).toEqual([])
    const written = (await readdir(out, { recursive: true })).filter((f) => f.endsWith('.parquet') || f.endsWith('.json'))
    expect(written.every((f) => f.endsWith('.json'))).toBe(true)
    expect(written.length).toBe(2) // one checkpoint per measurement, no data files
  })

  it('resumes from its checkpoint and reads a non-default retention policy', async () => {
    const out = freshDir()
    const events = (d: number, count: number): LpPoint[] =>
      Array.from({ length: count }, (_, i) => ({
        measurement: 'events',
        tags: { source: i % 2 ? 'x' : 'y' },
        fields: { seq: BigInt(d * 1000 + i) },
        time: BigInt(day(d).getTime()) * NS_PER_MS + BigInt(i) * 1_000_000_001n,
      }))
    await writePoints(DB_STATE, [...events(3, 10), ...events(4, 20)])
    const go = (to: Date) =>
      exportToParquet({ influx: conn(DB_STATE), destination: new LocalDestination(out), to, resume: true })

    const first = await go(day(4))
    expect(first.files.map((f) => f.rows)).toEqual([10])
    const second = await go(day(5))
    expect(second.files.map((f) => [f.path, f.rows])).toEqual([
      [`${DB_STATE}/events/dt=2024-01-04/events-20240104T000000Z-0000.parquet`, 20],
    ])
    expect((await go(day(5))).files).toEqual([])
    const checkpoint = JSON.parse(await readFile(join(out, DB_STATE, '_checkpoints', 'events.json'), 'utf8')) as {
      completedThroughNs: string
    }
    expect(checkpoint.completedThroughNs).toBe(String(BigInt(day(5).getTime()) * NS_PER_MS))
    await writePoints(DB_STATE, events(5, 5))
    const third = await go(day(6))
    expect(third.files.map((f) => f.rows)).toEqual([5])

    // The same measurement name in another retention policy holds other data.
    await influxql(`CREATE RETENTION POLICY "long term" ON "${DB_STATE}" DURATION INF REPLICATION 1`)
    const archived: LpPoint[] = [{ measurement: 'events', tags: { kind: 'old' }, fields: { v: 2.5 }, time: T0 + 9n }]
    await writePoints(DB_STATE, archived, 'long term')
    const rpOut = freshDir()
    const rp = await exportToParquet({
      influx: { ...conn(DB_STATE), retentionPolicy: 'long term' },
      destination: new LocalDestination(rpOut),
      to: day(4),
    })
    expectRowsMatch(await readRaw(rpOut, rp), archived, ['kind'], ['v'])
  })

  it('reports a missing database clearly', async () => {
    const attempt = exportToParquet({
      influx: conn(`i2p_missing_${run}`),
      destination: new LocalDestination(freshDir()),
      to: day(5),
    })
    await expect(attempt).rejects.toThrow(InfluxError)
    await expect(attempt).rejects.toThrow(/database not found/i)
    // Naming measurements must not get past the check either.
    await expect(
      exportToParquet({ influx: conn(`i2p_missing_${run}`), destination: new LocalDestination(freshDir()), measurements: ['cpu'], to: day(5) }),
    ).rejects.toThrow(/database not found/i)
  })

  // Needs `npm run build` first; the CI integration job builds before testing.
  const cli = resolve('dist/cli.js')
  it.skipIf(!existsSync(cli))('runs end to end from the command line', async () => {
    const out = freshDir()
    const { stdout } = await promisify(execFile)(
      process.execPath,
      [cli, '--url', BASE, '--database', DB_MAIN, '--measurement', 'cpu', '--out-dir', out, '--to', '2024-01-05', '--window', '12h', '--timestamp-unit', 'micros', '--quiet'],
      { env: { ...process.env, ...(USERNAME === undefined ? {} : { INFLUX_USERNAME: USERNAME, INFLUX_PASSWORD: PASSWORD ?? '' }) } },
    )
    expect(stdout).toMatch(/^Exported 9000 rows in 4 files /)
    const files = (await readdir(out, { recursive: true })).filter((f) => f.endsWith('.parquet')).sort()
    expect(files.length).toBe(4)
    const rows = await parquetReadObjects({ file: await asyncBufferFromFile(join(out, files[0]!)), utf8: true })
    expect(rows.length).toBe(2250)
    expect(rows[0]!.time).toBeInstanceOf(Date)
  })
})
