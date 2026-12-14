import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { asyncBufferFromFile, parquetMetadataAsync, parquetReadObjects } from 'hyparquet'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { InfluxClient, LocalDestination, exportToParquet, parseWindow, planColumns, quoteIdent, safeSegment } from '../src/index.js'
import { parseLossless } from '../src/influx.js'
import { startMockInflux, type MockMeasurement, type Point } from './mock-influx.js'

const DAY_NS = 86_400_000_000_000n
const T0 = BigInt(Date.UTC(2024, 0, 1)) * 1_000_000n

function cpuPoints(): Point[] {
  const points: Point[] = []
  for (let i = 0; i < 2500; i++) {
    for (const host of ['a', 'b']) {
      points.push({
        // Odd nanosecond offsets: these values cannot survive a JS number.
        time: T0 + (BigInt(i) * 2n * DAY_NS) / 2500n + (host === 'a' ? 1n : 3n),
        tags: host === 'a' ? { host, region: 'us-east' } : { host },
        fields: {
          usage: i / 7,
          ...(i % 3 === 0 ? { count: 9_007_199_254_740_993n + BigInt(i) } : {}),
          ...(i % 5 === 0 ? { note: `line one\nlïne "two" ${i} ✓` } : {}),
          ok: i % 2 === 0,
        },
      })
    }
  }
  return points
}

const cpu: MockMeasurement = {
  fieldTypes: { usage: 'float', count: 'integer', note: 'string', ok: 'boolean' },
  tagKeys: ['host', 'region'],
  points: cpuPoints(),
}

async function findParquet(dir: string): Promise<string[]> {
  const entries = await readdir(dir, { recursive: true })
  return entries.filter((e) => e.endsWith('.parquet')).sort().map((e) => join(dir, e))
}

async function readAll(files: string[]) {
  const rows: Record<string, unknown>[] = []
  for (const f of files) rows.push(...(await parquetReadObjects({ file: await asyncBufferFromFile(f), utf8: true })))
  return rows
}

describe('exportToParquet', () => {
  let dir: string
  let influx: Awaited<ReturnType<typeof startMockInflux>>

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'i2p-'))
    influx = await startMockInflux({ cpu, 'odd "name"/x': { fieldTypes: { v: 'float' }, tagKeys: [], points: [{ time: T0 + 5n, tags: {}, fields: { v: 1.5 } }] } })
  })
  afterEach(async () => {
    await influx.close()
    await rm(dir, { recursive: true, force: true })
  })

  it('exports every row with tags, all fields and exact values', async () => {
    const result = await exportToParquet({
      influx: { url: influx.url, database: 'db', chunkSize: 300 },
      destination: new LocalDestination(dir),
      measurements: ['cpu'],
      to: new Date(Date.UTC(2024, 0, 3)),
      rowGroupSize: 1000,
    })
    expect(result.rows).toBe(5000)
    const files = await findParquet(dir)
    expect(files.map((f) => f.slice(dir.length + 1))).toEqual([
      'db/cpu/dt=2024-01-01/cpu-20240101T000000Z-0000.parquet',
      'db/cpu/dt=2024-01-02/cpu-20240102T000000Z-0000.parquet',
    ])

    const meta = await parquetMetadataAsync(await asyncBufferFromFile(files[0]!))
    expect(meta.row_groups.length).toBeGreaterThan(1)
    expect(meta.schema.map((s) => s.name)).toEqual(['root', 'time', 'host', 'region', 'count', 'note', 'ok', 'usage'])
    expect(meta.schema[1]!.logical_type).toMatchObject({ type: 'TIMESTAMP', unit: 'NANOS' })

    // Read the raw int64 time back to check nanoseconds are preserved.
    const raw: Record<string, unknown>[] = []
    for (const f of files) {
      raw.push(...(await parquetReadObjects({ file: await asyncBufferFromFile(f), utf8: true, parsers: { timestampFromNanoseconds: (v: bigint) => v } as never })))
    }
    const key = (time: unknown, host: unknown) => `${time}|${host}`
    const got = new Map(raw.map((r) => [key(r.time, r.host), r]))
    expect(got.size).toBe(5000)
    for (const p of cpu.points) {
      const row = got.get(key(p.time, p.tags.host))
      expect(row, `row ${p.time}`).toBeDefined()
      expect(row!.region ?? null).toBe(p.tags.region ?? null)
      expect(row!.usage).toBe(p.fields.usage)
      expect(row!.count ?? null).toBe(p.fields.count ?? null)
      expect(row!.note ?? null).toBe(p.fields.note ?? null)
      expect(row!.ok).toBe(p.fields.ok)
    }
  })

  it('splits a window into parts and supports coarser timestamps', async () => {
    await exportToParquet({
      influx: { url: influx.url, database: 'db', chunkSize: 250 },
      destination: new LocalDestination(dir),
      measurements: ['cpu'],
      to: new Date(Date.UTC(2024, 0, 2)),
      rowGroupSize: 500,
      maxRowsPerFile: 1000,
      timestampUnit: 'micros',
      prefix: '/exports/',
    })
    const files = await findParquet(dir)
    expect(files.length).toBe(3)
    expect(files[2]).toContain('exports/db/cpu/dt=2024-01-01/cpu-20240101T000000Z-0002.parquet')
    const rows = await readAll(files)
    expect(rows.length).toBe(2500)
    expect(rows[0]!.time).toBeInstanceOf(Date)
  })

  it('resumes after the last finished window and discovers measurements', async () => {
    const run = (to: Date) =>
      exportToParquet({
        influx: { url: influx.url, database: 'db' },
        destination: new LocalDestination(dir),
        to,
        resume: true,
      })
    const first = await run(new Date(Date.UTC(2024, 0, 2)))
    expect(first.rows).toBe(2501) // one day of cpu plus the single odd-name point
    expect(first.files.some((f) => f.path.startsWith(`db/${safeSegment('odd "name"/x')}/`))).toBe(true)
    influx.queries.length = 0
    const second = await run(new Date(Date.UTC(2024, 0, 3)))
    expect(second.rows).toBe(2500)
    expect(second.files.length).toBe(1)
    expect(influx.queries.filter((q) => q.includes('2024') || q.includes(String(T0)))).toHaveLength(0)
    expect((await readAll(await findParquet(dir))).length).toBe(5001)
    const third = await run(new Date(Date.UTC(2024, 0, 3)))
    expect(third.files).toEqual([])
  })

  it('leaves no file behind when the export fails part-way', async () => {
    const broken: MockMeasurement = { ...cpu, fieldTypes: { ...cpu.fieldTypes } }
    const server = await startMockInflux({ cpu: broken })
    const client = new InfluxClient({ url: server.url, database: 'db' })
    const original = client.selectWindow.bind(client)
    // Simulate the connection dropping after the first block.
    const proto = InfluxClient.prototype as unknown as { selectWindow: typeof original }
    const saved = proto.selectWindow
    proto.selectWindow = async function* (this: InfluxClient, m: string, a: bigint, b: bigint) {
      let n = 0
      for await (const s of saved.call(this, m, a, b)) {
        yield s
        if (++n === 2) throw new Error('connection reset')
      }
    } as never
    try {
      await expect(
        exportToParquet({
          influx: { url: server.url, database: 'db', chunkSize: 100 },
          destination: new LocalDestination(dir),
          measurements: ['cpu'],
          to: new Date(Date.UTC(2024, 0, 2)),
          rowGroupSize: 100,
        }),
      ).rejects.toThrow('connection reset')
    } finally {
      proto.selectWindow = saved
      await server.close()
    }
    expect(await readdir(dir, { recursive: true }).then((e) => e.filter((x) => x.includes('.parquet')))).toEqual([])
  })

  it('reports InfluxDB errors', async () => {
    const secured = await startMockInflux({ cpu }, 'Basic ' + Buffer.from('u:p').toString('base64'))
    try {
      await expect(new InfluxClient({ url: secured.url, database: 'db' }).listMeasurements()).rejects.toThrow(/401.*authorization failed/)
      await expect(new InfluxClient({ url: secured.url, database: 'db', username: 'u', password: 'p' }).listMeasurements()).resolves.toEqual(['cpu'])
    } finally {
      await secured.close()
    }
  })

  it('fails for a database that does not exist instead of exporting nothing', async () => {
    // Real InfluxDB answers SHOW MEASUREMENTS on a missing database with an empty result.
    const attempt = (url: string) =>
      exportToParquet({ influx: { url, database: 'typo' }, destination: new LocalDestination(dir), to: new Date(Date.UTC(2024, 0, 3)) })
    await expect(attempt(influx.url)).rejects.toThrow(/database not found: typo/)
    // A user who may not run SHOW DATABASES still gets an export.
    const locked = await startMockInflux({ cpu }, undefined, { denyShowDatabases: true })
    try {
      expect((await attempt(locked.url)).rows).toBe(5000)
    } finally {
      await locked.close()
    }
  })
})

describe('helpers', () => {
  it('keeps big integers exact', () => {
    expect(parseLossless('[1704067200000000001, 1.5, 3, 1e30]')).toEqual([1704067200000000001n, 1.5, 3, 1e30])
  })
  it('quotes identifiers', () => {
    expect(quoteIdent('a"b\\c')).toBe('"a\\"b\\\\c"')
    // A raw line break inside quotes is an InfluxQL syntax error.
    expect(quoteIdent('two\nlines')).toBe('"two\\nlines"')
  })
  it('makes path segments that are safe and never shared by two names', () => {
    for (const plain of ['cpu', 'disk.io', 'a_b', 'k=v', 'x-1', '.hidden']) expect(safeSegment(plain)).toBe(plain)
    expect(safeSegment('a/b')).toMatch(/^a_b-[0-9a-f]{8}$/)
    const names = ['a/b', 'a b', 'a_b', 'a\\b', 'A_B', 'a_b ', '', '.', '..', '...', '../etc', 'ü', 'ö', 'x'.repeat(300), 'x'.repeat(301)]
    const segments = names.map(safeSegment)
    expect(new Set(segments).size).toBe(names.length)
    for (const segment of segments) {
      expect(segment).toMatch(/^[A-Za-z0-9._=-]+$/)
      expect(segment).not.toMatch(/^\.+$/)
      expect(segment.length).toBeLessThanOrEqual(129)
    }
    expect(safeSegment('a/b')).toBe(safeSegment('a/b'))
  })
  it('renames fields that clash with tags', () => {
    const cols = planColumns({ measurement: 'm', tags: ['host'], fields: [{ name: 'host', type: 'string' }, { name: 'time', type: 'float' }] })
    expect(cols.map((c) => c.name)).toEqual(['time', 'host', 'host_field', 'time_field'])
  })
  it('parses windows', () => {
    expect(parseWindow('6h')).toBe(21_600_000)
    expect(() => parseWindow('soon')).toThrow()
  })
})
