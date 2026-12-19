/**
 * Checks of the Google Cloud Storage destination that go through the real
 * @google-cloud/storage client over HTTP. They are written once and run
 * twice: against the in-memory server in mock-gcs.ts (every test run) and
 * against fake-gcs-server (in CI, see test/integration/gcs-emulator.test.ts).
 */
import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { resolve } from 'node:path'
import { promisify } from 'node:util'
import { Storage } from '@google-cloud/storage'
import { parquetReadObjects } from 'hyparquet'
import { afterEach, beforeAll, beforeEach, expect, it } from 'vitest'
import { DestinationError, GcsDestination, exportToParquet, type ExportOptions, type ProgressEvent } from '../src/index.js'
import { startFaultProxy } from './fault-proxy.js'
import { startMockInflux, type MockMeasurement, type Point } from './mock-influx.js'

export const T0 = BigInt(Date.UTC(2024, 0, 1)) * 1_000_000n
export const DAY_NS = 86_400_000_000_000n
export const fast = { minDelayMs: 1, maxDelayMs: 5 }

/** A client for looking into the server from the tests' side. No credentials are involved. */
export function verificationClient(endpoint: string): Storage {
  return new Storage({ apiEndpoint: endpoint, projectId: 'test', apiKey: 'none' } as ConstructorParameters<typeof Storage>[0])
}

let bucketCounter = 0
export function bucketName(): string {
  return `i2p-${Date.now().toString(36)}-${Math.floor(Math.random() * 1e6).toString(36)}-${bucketCounter++}`
}

export async function listNames(storage: Storage, bucket: string, prefix = ''): Promise<string[]> {
  const [files] = await storage.bucket(bucket).getFiles({ prefix })
  return files.map((f) => f.name).sort()
}

export type Row = Record<string, unknown>

/** Download a Parquet object and read it, keeping int64 values and nanosecond times as BigInt. */
export async function readObjectRows(storage: Storage, bucket: string, name: string): Promise<Row[]> {
  const [bytes] = await storage.bucket(bucket).file(name).download()
  const file = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer
  return parquetReadObjects({ file, utf8: true, parsers: { timestampFromNanoseconds: (v: bigint) => v } as never })
}

/**
 * Two days of points, 1500 a day, with what must come through exactly: a
 * float, an int64 beyond 2^53, a string, and nanosecond timestamps.
 */
export function sampleMeasurement(perDay = 1500, days = 2): MockMeasurement {
  const points: Point[] = []
  for (let day = 0; day < days; day++) {
    for (let i = 0; i < perDay; i++) {
      points.push({
        time: T0 + BigInt(day) * DAY_NS + BigInt(i) * 1_000_000_007n,
        tags: { host: `h${i % 3}` },
        fields: { v: i * 0.25 + day, n: 9_007_199_254_740_993n + BigInt(day * perDay + i), s: `row ${day}/${i} ✓` },
      })
    }
  }
  return { fieldTypes: { v: 'float', n: 'integer', s: 'string' }, tagKeys: ['host'], points }
}

/** Every point exactly once, every value exact. */
export function expectExact(rows: Row[], expected: Point[]) {
  expect(rows.length).toBe(expected.length)
  const got = new Map(rows.map((r) => [`${r.time}|${r.host}`, r]))
  expect(got.size).toBe(expected.length)
  for (const p of expected) {
    const row = got.get(`${p.time}|${p.tags.host}`)
    expect(row, `row ${p.time}`).toBeDefined()
    expect(row!.v).toBe(p.fields.v)
    expect(row!.n).toBe(p.fields.n)
    expect(row!.s).toBe(p.fields.s)
  }
}

export const DAY1 = 'db/m/dt=2024-01-01/m-20240101T000000Z-0000.parquet'
export const DAY2 = 'db/m/dt=2024-01-02/m-20240102T000000Z-0000.parquet'
export const CHECKPOINT = 'db/_checkpoints/m.json'

/**
 * The checks every server has to pass. `endpoint` is only read inside the
 * tests, so it may be set up in a beforeAll.
 */
export function gcsRoundTripSuite(
  endpoint: () => string,
  server: {
    /**
     * Whether the server takes an upload's content type from the
     * X-Upload-Content-Type header, which is where the storage client puts
     * it. Google does; fake-gcs-server only reads the metadata.
     */
    uploadContentTypeHeader: boolean
  },
) {
  let storage: Storage
  let bucket: string
  let influx: Awaited<ReturnType<typeof startMockInflux>>
  let data: MockMeasurement
  let events: ProgressEvent[]

  const options = (extra: Partial<ExportOptions> = {}): ExportOptions => ({
    influx: { url: influx.url, database: 'db', chunkSize: 500 },
    destination: new GcsDestination({ bucket, endpoint: endpoint() }),
    to: new Date(Date.UTC(2024, 0, 3)),
    rowGroupSize: 400,
    retry: fast,
    onProgress: (e) => events.push(e),
    ...extra,
  })
  const retries = () => events.filter((e) => e.type === 'retry') as unknown as { operation: string; error: Error }[]

  beforeAll(() => {
    storage = verificationClient(endpoint())
  })
  beforeEach(async () => {
    bucket = bucketName()
    await storage.createBucket(bucket)
    data = sampleMeasurement()
    events = []
    influx = await startMockInflux({ m: data })
  })
  afterEach(async () => {
    await influx.close()
  })

  it('writes Parquet files and checkpoints that read back exactly', async () => {
    const result = await exportToParquet(options({ resume: true }))
    expect(result.rows).toBe(3000)
    expect(result.files.map((f) => f.location)).toEqual([`gs://${bucket}/${DAY1}`, `gs://${bucket}/${DAY2}`])
    expect(await listNames(storage, bucket)).toEqual([CHECKPOINT, DAY1, DAY2])

    const rows = [...(await readObjectRows(storage, bucket, DAY1)), ...(await readObjectRows(storage, bucket, DAY2))]
    expectExact(rows, data.points)

    // What the bucket holds is what the export reported.
    for (const file of result.files) {
      const [metadata] = await storage.bucket(bucket).file(file.path).getMetadata()
      expect(Number(metadata.size)).toBe(file.bytes)
      if (server.uploadContentTypeHeader) expect(metadata.contentType).toBe('application/vnd.apache.parquet')
    }
    const [checkpoint] = await storage.bucket(bucket).file(CHECKPOINT).download()
    expect(JSON.parse(checkpoint.toString())).toMatchObject({
      measurement: 'm',
      completedThroughNs: (T0 + 2n * DAY_NS).toString(),
    })
    const [checkpointMetadata] = await storage.bucket(bucket).file(CHECKPOINT).getMetadata()
    expect(String(checkpointMetadata.contentType)).toMatch(/^application\/json/)
    expect(retries()).toEqual([])
  })

  it('resumes from the checkpoint in the bucket', async () => {
    const first = await exportToParquet(options({ resume: true, to: new Date(Date.UTC(2024, 0, 2)) }))
    expect(first.files.map((f) => f.path)).toEqual([DAY1])
    const asked = influx.queries.length

    // A new destination object, as in a new process: all it knows is in the bucket.
    const second = await exportToParquet(options({ resume: true }))
    expect(second.files.map((f) => f.path)).toEqual([DAY2])
    expect(influx.queries.slice(asked).some((q) => q.includes('SELECT') && q.includes(`time >= ${T0}`))).toBe(false)

    const third = await exportToParquet(options({ resume: true }))
    expect(third.files).toEqual([])
    expect(await listNames(storage, bucket)).toEqual([CHECKPOINT, DAY1, DAY2])
    expectExact([...(await readObjectRows(storage, bucket, DAY1)), ...(await readObjectRows(storage, bucket, DAY2))], data.points)
  })

  it('replaces an object that is already there', async () => {
    await exportToParquet(options())
    const [before] = await storage.bucket(bucket).file(DAY1).getMetadata()
    // Without resume the same windows are written again under the same names.
    data.points = data.points.filter((_, i) => i % 2 === 0)
    await exportToParquet(options())
    const [after] = await storage.bucket(bucket).file(DAY1).getMetadata()
    expect(Number(after.size)).toBeLessThan(Number(before.size))
    expect(await listNames(storage, bucket)).toEqual([CHECKPOINT, DAY1, DAY2])
    expectExact([...(await readObjectRows(storage, bucket, DAY1)), ...(await readObjectRows(storage, bucket, DAY2))], data.points)
  })

  it('uploads a file of several megabytes as one stream', { timeout: 60_000 }, async () => {
    // Random floats do not compress: about 8 bytes a value.
    const points: Point[] = []
    let seed = 42
    const random = () => {
      seed = (seed * 1664525 + 1013904223) >>> 0
      return seed / 2 ** 32
    }
    for (let i = 0; i < 120_000; i++) {
      points.push({ time: T0 + BigInt(i) * 1_000_000n, tags: { host: 'h0' }, fields: { a: random(), b: random(), c: random(), d: random() } })
    }
    await influx.close()
    influx = await startMockInflux({ big: { fieldTypes: { a: 'float', b: 'float', c: 'float', d: 'float' }, tagKeys: ['host'], points } })
    const result = await exportToParquet(options({ to: new Date(Date.UTC(2024, 0, 2)), rowGroupSize: 20_000, influx: { url: influx.url, database: 'db', chunkSize: 10_000 } }))
    expect(result.files.length).toBe(1)
    const file = result.files[0]!
    expect(file.rows).toBe(120_000)
    expect(file.bytes).toBeGreaterThan(3_000_000)
    const [metadata] = await storage.bucket(bucket).file(file.path).getMetadata()
    expect(Number(metadata.size)).toBe(file.bytes)
    const rows = await readObjectRows(storage, bucket, file.path)
    expect(rows.length).toBe(120_000)
    for (const i of [0, 1, 59_999, 119_999]) {
      expect(rows[i]!.time).toBe(points[i]!.time)
      expect(rows[i]!.d).toBe(points[i]!.fields.d)
    }
  })

  it('keeps prefixes and unusual measurement names apart', async () => {
    await influx.close()
    const one = (name: string): MockMeasurement => ({
      fieldTypes: { v: 'float' },
      tagKeys: [],
      points: [{ time: T0 + 5n, tags: {}, fields: { v: name.length } }],
    })
    const names = ['cpu load', 'température', 'a/b', 'plain']
    influx = await startMockInflux(Object.fromEntries(names.map((name) => [name, one(name)])))
    const result = await exportToParquet(options({ prefix: 'exports/2024 run', to: new Date(Date.UTC(2024, 0, 2)), resume: true }))
    expect(result.files.length).toBe(4)
    const listed = await listNames(storage, bucket, 'exports/2024 run/')
    // One Parquet file and one checkpoint per measurement, nothing outside the prefix.
    expect(listed.length).toBe(8)
    expect(await listNames(storage, bucket)).toEqual(listed)
    for (const file of result.files) {
      expect(listed).toContain(file.path)
      const rows = await readObjectRows(storage, bucket, file.path)
      expect(rows.length).toBe(1)
      expect(rows[0]!.time).toBe(T0 + 5n)
    }
    expect((await exportToParquet(options({ prefix: 'exports/2024 run', to: new Date(Date.UTC(2024, 0, 2)), resume: true }))).files).toEqual([])
  })

  it('says so when the bucket does not exist, without retrying', async () => {
    const missing = bucketName()
    const run = (resume: boolean) =>
      exportToParquet(options({ resume, destination: new GcsDestination({ bucket: missing, endpoint: endpoint() }) })).then(
        () => undefined,
        (err: unknown) => err,
      )
    for (const resume of [false, true]) {
      const err = await run(resume)
      expect(err).toBeInstanceOf(DestinationError)
      expect((err as DestinationError).status).toBe(404)
      expect((err as DestinationError).retryable).toBe(false)
      expect((err as Error).message).toContain(`bucket ${missing} was not found`)
    }
    expect(retries()).toEqual([])
  })

  it('reads a missing checkpoint as "nothing done yet" and deletes what is not there without complaint', async () => {
    const destination = new GcsDestination({ bucket, endpoint: endpoint() })
    expect(await destination.readText('nowhere/_checkpoints/m.json')).toBeNull()
    await destination.remove('nowhere/file.parquet')
    await destination.writeText('somewhere/a b.json', '{"x":"✓"}')
    expect(await destination.readText('somewhere/a b.json')).toBe('{"x":"✓"}')
    await destination.remove('somewhere/a b.json')
    expect(await destination.readText('somewhere/a b.json')).toBeNull()
    expect(await listNames(storage, bucket)).toEqual([])
  })

  it('leaves nothing behind when an upload is abandoned', async () => {
    const destination = new GcsDestination({ bucket, endpoint: endpoint() })
    const sink = await destination.openWrite('half/file.parquet', 'application/vnd.apache.parquet')
    await sink.write(new Uint8Array(200_000).fill(1))
    await sink.abort()
    // An upload that is never completed is never visible.
    await new Promise((r) => setTimeout(r, 200))
    expect(await listNames(storage, bucket)).toEqual([])
  })

  it('writes the window again when the connection breaks as an upload starts', async () => {
    // The first request that opens an upload gets no answer: the connection closes.
    const proxy = await startFaultProxy(endpoint(), { match: 'uploadType=resumable', afterBytes: 0 })
    try {
      const result = await exportToParquet(options({ destination: new GcsDestination({ bucket, endpoint: proxy.url }) }))
      expect(proxy.cuts).toBe(1)
      expect(result.rows).toBe(3000)
      expect(retries().length).toBe(1)
      expect(retries()[0]!.operation).toBe('window m 2024-01-01T00:00:00.000Z')
      expect(retries()[0]!.error.message).toMatch(/^lost the connection to Google Cloud Storage on write of gs:\/\//)
      expect(await listNames(storage, bucket)).toEqual([CHECKPOINT, DAY1, DAY2])
      expectExact([...(await readObjectRows(storage, bucket, DAY1)), ...(await readObjectRows(storage, bucket, DAY2))], data.points)
    } finally {
      await proxy.close()
    }
  })

  it('writes the window again when the connection breaks in the middle of an upload', async () => {
    // 3000 bytes of the first upload get through, then the connection is gone.
    const proxy = await startFaultProxy(endpoint(), { match: 'upload_id=', afterRequestBytes: 3_000 })
    try {
      const result = await exportToParquet(options({ destination: new GcsDestination({ bucket, endpoint: proxy.url }) }))
      expect(proxy.cuts).toBe(1)
      expect(result.rows).toBe(3000)
      expect(retries().length).toBe(1)
      expect(retries()[0]!.operation).toBe('window m 2024-01-01T00:00:00.000Z')
      expect(retries()[0]!.error.message).toMatch(/^lost the connection to Google Cloud Storage on write of gs:\/\//)
      expect(await listNames(storage, bucket)).toEqual([CHECKPOINT, DAY1, DAY2])
      expectExact([...(await readObjectRows(storage, bucket, DAY1)), ...(await readObjectRows(storage, bucket, DAY2))], data.points)
    } finally {
      await proxy.close()
    }
  })
}

/**
 * The command-line tool against the server. Needs `npm run build` first
 * (the CI integration job builds before testing); skipped without a build.
 */
export function gcsCliSuite(endpoint: () => string) {
  const cli = resolve('dist/cli.js')
  const run = (args: string[], env: Record<string, string | undefined>) =>
    promisify(execFile)(process.execPath, [cli, ...args], { env: { ...process.env, ...env } as NodeJS.ProcessEnv }).then(
      (done) => ({ code: 0, ...done }),
      (err: { code?: number; stdout: string; stderr: string }) => ({ code: err.code ?? 1, stdout: err.stdout, stderr: err.stderr }),
    )

  it.skipIf(!existsSync(cli))('exports from the command line with --gcs-endpoint, with STORAGE_EMULATOR_HOST, and resumes', async () => {
    const storage = verificationClient(endpoint())
    const bucket = bucketName()
    await storage.createBucket(bucket)
    const data = sampleMeasurement()
    const influx = await startMockInflux({ m: data })
    try {
      const base = ['--url', influx.url, '--database', 'db', '--bucket', bucket, '--resume', '--quiet']
      const first = await run([...base, '--gcs-endpoint', endpoint(), '--to', '2024-01-02'], { STORAGE_EMULATOR_HOST: undefined })
      expect(first.stderr).toBe('')
      expect(first.stdout).toMatch(/^Exported 1500 rows in 1 files /)
      expect(await listNames(storage, bucket)).toEqual([CHECKPOINT, DAY1])

      const second = await run([...base, '--to', '2024-01-03'], { STORAGE_EMULATOR_HOST: endpoint() })
      expect(second.stderr).toBe('')
      expect(second.stdout).toMatch(/^Exported 1500 rows in 1 files /)
      expect(await listNames(storage, bucket)).toEqual([CHECKPOINT, DAY1, DAY2])
      expectExact([...(await readObjectRows(storage, bucket, DAY1)), ...(await readObjectRows(storage, bucket, DAY2))], data.points)

      const missing = bucketName()
      const failed = await run(['--url', influx.url, '--database', 'db', '--bucket', missing, '--gcs-endpoint', endpoint(), '--to', '2024-01-03', '--quiet'], {})
      expect(failed.code).toBe(1)
      expect(failed.stderr).toContain(`bucket ${missing} was not found`)
      expect(failed.stdout).toBe('')
    } finally {
      await influx.close()
    }
  })
}
