/**
 * Edge cases against the simulated InfluxDB. The same cases run against a
 * real server in test/integration/edge-cases.test.ts; the simulated server
 * answers the way the real one was seen to.
 */
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { asyncBufferFromFile, parquetMetadataAsync, parquetReadObjects } from 'hyparquet'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { InfluxClient, LocalDestination, exportToParquet, safeSegment, type ExportResult } from '../src/index.js'
import { startMockInflux, type MockMeasurement } from './mock-influx.js'

const DAY_NS = 86_400_000_000_000n
const T0 = BigInt(Date.UTC(2024, 0, 1)) * 1_000_000n
const INT64_MIN = -9_223_372_036_854_775_808n
const INT64_MAX = 9_223_372_036_854_775_807n

const clash: MockMeasurement = {
  fieldTypes: { host: 'string', region: 'integer', value: 'float' },
  tagKeys: ['host', 'region'],
  points: [
    { time: T0 + 1n, tags: { host: 'a', region: 'east' }, fields: { host: 'field says a', region: 1n, value: 1.5 } },
    { time: T0 + 2n, tags: { host: 'a', region: 'east' }, fields: { host: 'again', value: 2.5 } },
    { time: T0 + 1n, tags: { host: 'b' }, fields: { region: 2n, value: 3.5 } },
    { time: T0 + 3n, tags: {}, fields: { host: 'no tags here' } },
  ],
}

const old: MockMeasurement = {
  fieldTypes: { n: 'integer' },
  tagKeys: [],
  points: [
    { time: -3n * DAY_NS + 5n, tags: {}, fields: { n: INT64_MIN } },
    { time: -2n * DAY_NS - 1n, tags: {}, fields: { n: -1n } },
    { time: -1n, tags: {}, fields: { n: INT64_MAX } },
    { time: 0n, tags: {}, fields: { n: 0n } },
    { time: DAY_NS + 123_456_789n, tags: {}, fields: { n: INT64_MIN + 1n } },
  ],
}

const one = (v: number): MockMeasurement => ({ fieldTypes: { v: 'float' }, tagKeys: [], points: [{ time: T0 + 5n, tags: {}, fields: { v } }] })
const TWINS = ['tw/in', 'tw in', 'tw_in', '..', 'two\nlines', 'back\\slash', 'long '.repeat(80)]

describe('edge cases', () => {
  let dir: string
  let influx: Awaited<ReturnType<typeof startMockInflux>>

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'i2p-edge-'))
    influx = await startMockInflux(
      { clash, old, ...Object.fromEntries(TWINS.map((name, i) => [name, one(i)])) },
      undefined,
      { retentionPolicies: ['autogen', 'long term'] },
    )
  })
  afterEach(async () => {
    await influx.close()
    await rm(dir, { recursive: true, force: true })
  })

  const conn = () => ({ url: influx.url, database: 'db' })
  const read = async (result: ExportResult) => {
    const rows: Record<string, unknown>[] = []
    for (const f of result.files) {
      const file = await asyncBufferFromFile(join(dir, f.path))
      rows.push(...(await parquetReadObjects({ file, utf8: true, parsers: { timestampFromNanoseconds: (v: bigint) => v } as never })))
    }
    return rows
  }

  it('keeps a tag and a field with the same name apart', async () => {
    const result = await exportToParquet({ influx: conn(), destination: new LocalDestination(dir), measurements: ['clash'], to: new Date(Date.UTC(2024, 0, 2)) })
    const meta = await parquetMetadataAsync(await asyncBufferFromFile(join(dir, result.files[0]!.path)))
    expect(meta.schema.map((s) => s.name)).toEqual(['root', 'time', 'host', 'region', 'host_field', 'region_field', 'value'])
    const rows = (await read(result)).map((r) => ({ ...r }))
    const sorted = rows.sort((a, b) => String(a.host_field ?? '').localeCompare(String(b.host_field ?? '')))
    expect(sorted).toEqual([
      { time: T0 + 1n, host: 'b', region: null, host_field: null, region_field: 2n, value: 3.5 },
      { time: T0 + 2n, host: 'a', region: 'east', host_field: 'again', region_field: null, value: 2.5 },
      { time: T0 + 1n, host: 'a', region: 'east', host_field: 'field says a', region_field: 1n, value: 1.5 },
      { time: T0 + 3n, host: null, region: null, host_field: 'no tags here', region_field: null, value: null },
    ])
  })

  it('exports points before 1970 and the int64 limits, and writes no file for an empty window', async () => {
    expect(await new InfluxClient(conn()).edgeTime('old', 'first')).toBe(-3n * DAY_NS + 5n)
    const windows: [string, number][] = []
    const go = () =>
      exportToParquet({
        influx: conn(),
        destination: new LocalDestination(dir),
        measurements: ['old'],
        to: new Date(Date.UTC(1970, 0, 4)),
        resume: true,
        onProgress: (e) => e.type === 'window-complete' && windows.push([e.windowStart.toISOString().slice(0, 10), e.rows]),
      })
    const result = await go()
    expect(windows).toEqual([
      ['1969-12-29', 2],
      ['1969-12-30', 0],
      ['1969-12-31', 1],
      ['1970-01-01', 1],
      ['1970-01-02', 1],
      ['1970-01-03', 0],
    ])
    expect(result.files.map((f) => f.path)).toEqual([
      'db/old/dt=1969-12-29/old-19691229T000000Z-0000.parquet',
      'db/old/dt=1969-12-31/old-19691231T000000Z-0000.parquet',
      'db/old/dt=1970-01-01/old-19700101T000000Z-0000.parquet',
      'db/old/dt=1970-01-02/old-19700102T000000Z-0000.parquet',
    ])
    expect((await readdir(dir, { recursive: true })).filter((f) => f.endsWith('.parquet')).length).toBe(4)
    expect((await read(result)).map((r) => [r.time, r.n])).toEqual(old.points.map((p) => [p.time, p.fields.n]))

    // The checkpoint moves past empty windows, so they are not read again.
    const checkpoint = JSON.parse(await readFile(join(dir, 'db/_checkpoints/old.json'), 'utf8')) as { completedThroughNs: string }
    expect(checkpoint.completedThroughNs).toBe(String(3n * DAY_NS))
    influx.queries.length = 0
    expect((await go()).files).toEqual([])
    expect(influx.queries.filter((q) => q.includes('GROUP BY *'))).toEqual([])
  })

  it('rounds times before 1970 down, not towards zero, in coarser units', async () => {
    const result = await exportToParquet({
      influx: conn(),
      destination: new LocalDestination(dir),
      measurements: ['old'],
      to: new Date(Date.UTC(1970, 0, 1)),
      timestampUnit: 'micros',
    })
    const rows: Record<string, unknown>[] = []
    for (const f of result.files) {
      rows.push(...(await parquetReadObjects({ file: await asyncBufferFromFile(join(dir, f.path)), parsers: { timestampFromMicroseconds: (v: bigint) => v } as never })))
    }
    // 1 ns before the epoch belongs to the microsecond that starts 1 µs before it.
    expect(rows.map((r) => r.time)).toEqual([-3n * 86_400_000_000n, -2n * 86_400_000_000n - 1n, -1n])
  })

  it('gives every measurement its own folder and checkpoint, whatever its name', async () => {
    const result = await exportToParquet({ influx: conn(), destination: new LocalDestination(dir), measurements: TWINS, to: new Date(Date.UTC(2024, 0, 2)), resume: true })
    expect(result.rows).toBe(TWINS.length)
    const folders = result.files.map((f) => f.path.split('/')[1]!)
    expect(folders).toEqual(TWINS.map(safeSegment))
    expect(new Set(folders).size).toBe(TWINS.length)
    // Nothing escaped the output folder (a measurement can be called "..").
    for (const f of result.files) expect(f.path).toMatch(/^db\/[A-Za-z0-9._=-]+\/dt=2024-01-01\/[A-Za-z0-9._=-]+\.parquet$/)
    expect((await readdir(join(dir, 'db/_checkpoints'))).length).toBe(TWINS.length)
    expect((await read(result)).map((r) => r.v)).toEqual(TWINS.map((_, i) => i))
    // The original name is kept inside the file.
    const meta = await parquetMetadataAsync(await asyncBufferFromFile(join(dir, result.files[4]!.path)))
    expect(meta.key_value_metadata?.find((kv) => kv.key === 'influx.measurement')?.value).toBe('two\nlines')
  })

  it('fails for a retention policy that does not exist instead of exporting nothing', async () => {
    const attempt = (url: string, retentionPolicy: string) =>
      exportToParquet({ influx: { url, database: 'db', retentionPolicy }, destination: new LocalDestination(dir), measurements: ['clash'], to: new Date(Date.UTC(2024, 0, 2)) })
    await expect(attempt(influx.url, 'typo')).rejects.toThrow(/retention policy not found: typo \(database db\)/)
    expect((await attempt(influx.url, 'long term')).rows).toBe(4)
    // A user who may not run SHOW RETENTION POLICIES still gets an export.
    const locked = await startMockInflux({ clash }, undefined, { denyShowRetentionPolicies: true })
    try {
      expect((await attempt(locked.url, 'whatever')).rows).toBe(4)
    } finally {
      await locked.close()
    }
  })

  it('skips a measurement that does not exist', async () => {
    const skipped: string[] = []
    const result = await exportToParquet({
      influx: conn(),
      destination: new LocalDestination(dir),
      measurements: ['nope'],
      to: new Date(Date.UTC(2024, 0, 2)),
      onProgress: (e) => e.type === 'measurement-skip' && skipped.push(`${e.measurement}: ${e.reason}`),
    })
    expect(result.files).toEqual([])
    expect(skipped).toEqual(['nope: no fields found'])
  })
})
