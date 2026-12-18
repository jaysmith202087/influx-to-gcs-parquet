/**
 * Failures on the way: dropped connections, answers cut short, HTTP errors,
 * silence. In every case the export either ends with exactly the rows a
 * clean run produces, or stops with a message that says what happened.
 */
import { createServer } from 'node:net'
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { asyncBufferFromFile, parquetReadObjects } from 'hyparquet'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import {
  InfluxClient,
  InfluxError,
  LocalDestination,
  exportToParquet,
  type Destination,
  type ExportOptions,
  type ProgressEvent,
} from '../src/index.js'
import { startFaultProxy } from './fault-proxy.js'
import { startMockInflux, type Fault, type MockMeasurement, type Point } from './mock-influx.js'

const T0 = BigInt(Date.UTC(2024, 0, 1)) * 1_000_000n
const DAY_NS = 86_400_000_000_000n
const fast = { minDelayMs: 1, maxDelayMs: 5 }

/** 3000 points, two series, two days; values that do not fit a JS number. */
function points(): Point[] {
  const out: Point[] = []
  for (let i = 0; i < 1500; i++) {
    for (const host of ['a', 'b']) {
      out.push({
        time: T0 + (BigInt(i) * 2n * DAY_NS) / 1500n + (host === 'a' ? 1n : 3n),
        tags: { host },
        fields: { v: i / 7, n: 9_007_199_254_740_993n + BigInt(i), s: `row ${i} ✓` },
      })
    }
  }
  return out
}

const measurement = (): MockMeasurement => ({ fieldTypes: { v: 'float', n: 'integer', s: 'string' }, tagKeys: ['host'], points: points() })

const isWindow = (q: string) => q.startsWith('SELECT') && q.includes('GROUP BY *')
const isFirstWindow = (q: string) => isWindow(q) && q.includes(`time >= ${T0} `)

async function parquetFiles(dir: string): Promise<string[]> {
  return (await readdir(dir, { recursive: true })).filter((e) => e.endsWith('.parquet') || e.endsWith('.partial')).sort()
}

async function readRows(dir: string) {
  const rows: Record<string, unknown>[] = []
  for (const f of await parquetFiles(dir)) {
    rows.push(...(await parquetReadObjects({ file: await asyncBufferFromFile(join(dir, f)), utf8: true, parsers: { timestampFromNanoseconds: (v: bigint) => v } as never })))
  }
  return rows
}

/** Every point exactly once, every value exact. */
function expectExact(rows: Record<string, unknown>[], expected: Point[]) {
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

describe('failures on the way', () => {
  let dir: string
  let influx: Awaited<ReturnType<typeof startMockInflux>>
  let data: MockMeasurement
  let fault: (q: string, seenBefore: number) => Fault | undefined
  let events: ProgressEvent[]

  const options = (extra: Partial<ExportOptions> = {}): ExportOptions => ({
    influx: { url: influx.url, database: 'db', chunkSize: 100 },
    destination: new LocalDestination(dir),
    to: new Date(Date.UTC(2024, 0, 3)),
    rowGroupSize: 200,
    retry: fast,
    onProgress: (e) => events.push(e),
    ...extra,
  })
  const retries = () => events.filter((e) => e.type === 'retry')
  const asked = (match: (q: string) => boolean) => influx.queries.filter(match).length

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'i2p-res-'))
    data = measurement()
    fault = () => undefined
    events = []
    influx = await startMockInflux({ m: data }, undefined, { fault: (q, n) => fault(q, n) })
  })
  afterEach(async () => {
    await influx.close()
    await rm(dir, { recursive: true, force: true })
  })

  it('retries a window after HTTP 503 and ends with the same files as a clean run', async () => {
    fault = (q, n) => (isFirstWindow(q) && n < 2 ? { status: 503, body: '{"error":"service unavailable"}' } : undefined)
    const result = await exportToParquet(options())
    expect(result.rows).toBe(3000)
    expect(result.files.map((f) => f.path)).toEqual(['db/m/dt=2024-01-01/m-20240101T000000Z-0000.parquet', 'db/m/dt=2024-01-02/m-20240102T000000Z-0000.parquet'])
    expectExact(await readRows(dir), data.points)
    expect(asked(isFirstWindow)).toBe(3)
    expect(retries()).toMatchObject([
      { type: 'retry', measurement: 'm', operation: 'window m 2024-01-01T00:00:00.000Z', attempt: 1, maxAttempts: 6 },
      { type: 'retry', measurement: 'm', attempt: 2 },
    ])
    expect((retries()[0] as unknown as { error: Error }).error.message).toBe('InfluxDB HTTP 503: service unavailable')
  })

  it('starts the window again when the connection is cut in the middle of the answer', async () => {
    // By 60 kB several row groups of the first try are already in the file.
    fault = (q, n) => (isFirstWindow(q) && n === 0 ? { cutAfterBytes: 60_000 } : undefined)
    const result = await exportToParquet(options())
    expect(result.rows).toBe(3000)
    expectExact(await readRows(dir), data.points)
    expect(await parquetFiles(dir)).toEqual(['db/m/dt=2024-01-01/m-20240101T000000Z-0000.parquet', 'db/m/dt=2024-01-02/m-20240102T000000Z-0000.parquet'])
    expect(retries().length).toBe(1)
    const { error } = retries()[0] as unknown as { error: InfluxError }
    expect(error).toBeInstanceOf(InfluxError)
    expect(error.retryable).toBe(true)
    expect(['network', 'protocol']).toContain(error.kind)
    // Each file is reported once, after its window is complete.
    expect(events.filter((e) => e.type === 'file-complete').length).toBe(2)
  })

  it('recovers when something between us and InfluxDB cuts the TCP connection, twice', async () => {
    const proxy = await startFaultProxy(influx.url, { match: 'GROUP+BY', afterBytes: 40_000, times: 2 })
    try {
      const result = await exportToParquet(options({ influx: { url: proxy.url, database: 'db', chunkSize: 100 } }))
      expect(proxy.cuts).toBe(2)
      expect(result.rows).toBe(3000)
      expectExact(await readRows(dir), data.points)
      expect(retries().length).toBe(2)
    } finally {
      await proxy.close()
    }
  })

  it('recovers when a compressed answer is cut (the real server answers with gzip)', async () => {
    await influx.close()
    influx = await startMockInflux({ m: data }, undefined, { fault: (q, n) => fault(q, n), gzip: true })
    for (const cut of [{ cutAfterBytes: 5_000 }, { stallAfterBytes: 5_000 }]) {
      events = []
      await rm(dir, { recursive: true, force: true })
      let failed = 0
      fault = (q) => (isFirstWindow(q) && failed++ === 0 ? cut : undefined)
      const result = await exportToParquet(options({ timeoutMs: 400 }))
      expect(result.rows).toBe(3000)
      expectExact(await readRows(dir), data.points)
      expect(retries().length).toBe(1)
    }
    // The same through a proxy that cuts the TCP connection.
    const proxy = await startFaultProxy(influx.url, { match: 'GROUP+BY', afterBytes: 5_000, times: 2 })
    try {
      events = []
      await rm(dir, { recursive: true, force: true })
      const result = await exportToParquet(options({ influx: { url: proxy.url, database: 'db', chunkSize: 100 } }))
      expect(proxy.cuts).toBe(2)
      expect(result.rows).toBe(3000)
      expectExact(await readRows(dir), data.points)
    } finally {
      await proxy.close()
    }
  })

  it('notices an answer that ends early but cleanly (InfluxDB said more was coming)', async () => {
    fault = (q, n) => (isFirstWindow(q) && n === 0 ? { endAfterLines: 4 } : undefined)
    const result = await exportToParquet(options())
    expect(result.rows).toBe(3000)
    expectExact(await readRows(dir), data.points)
    const { error } = retries()[0] as unknown as { error: InfluxError }
    expect(error.kind).toBe('protocol')
    expect(error.message).toMatch(/^InfluxDB closed the connection before the answer was complete \(SELECT \* FROM "m" WHERE/)
  })

  it('does not take a complete answer in many pieces for a cut one', async () => {
    const result = await exportToParquet(options({ influx: { url: influx.url, database: 'db', chunkSize: 7 } }))
    expect(result.rows).toBe(3000)
    expect(retries()).toEqual([])
    expect(asked(isWindow)).toBe(2)
  })

  it('retries the small queries too (schema, first point, measurement list)', async () => {
    fault = (q, n) => (!isWindow(q) && n === 0 ? { drop: true } : undefined)
    const result = await exportToParquet(options())
    expect(result.rows).toBe(3000)
    expectExact(await readRows(dir), data.points)
    const operations = retries().map((e) => (e as { operation: string }).operation)
    expect(operations).toContain('InfluxDB query SHOW DATABASES')
    expect(operations).toContain('InfluxDB query SHOW MEASUREMENTS')
    expect(operations).toContain('InfluxDB query SHOW FIELD KEYS FROM "m"')
    expect(operations).toContain('InfluxDB query SELECT * FROM "m" ORDER BY time ASC LIMIT 1')
    // Before the first measurement there is no measurement to name.
    expect(retries()[0]).not.toHaveProperty('measurement')
    expect(retries().at(-1)).toMatchObject({ measurement: 'm' })
  })

  it('retries when InfluxDB answers that it is too busy, inside a 200 answer', async () => {
    fault = (q, n) => (isFirstWindow(q) && n === 0 ? { error: 'max-concurrent-queries limit exceeded(10, 10)' } : undefined)
    const result = await exportToParquet(options())
    expect(result.rows).toBe(3000)
    expect(retries().length).toBe(1)
  })

  it('does not retry a query InfluxDB stopped for taking too long, and says what to change', async () => {
    fault = (q) => (isFirstWindow(q) ? { error: 'query-timeout limit exceeded' } : undefined)
    await expect(exportToParquet(options())).rejects.toThrow(
      'InfluxDB stopped the query: query-timeout limit exceeded. Raise query-timeout in the [coordinator] section of influxdb.conf, or export smaller windows (--window).',
    )
    expect(asked(isFirstWindow)).toBe(1)
    expect(retries()).toEqual([])
  })

  it('does not retry a wrong password, and says so', async () => {
    await influx.close()
    influx = await startMockInflux({ m: data }, 'Basic nope')
    const failing = exportToParquet(options({ influx: { url: influx.url, database: 'db', username: 'u', password: 'secret-pw' } }))
    await expect(failing).rejects.toThrow('InfluxDB HTTP 401: authorization failed. Check the InfluxDB user name and password.')
    await expect(failing).rejects.not.toThrow(/secret-pw/)
    // SHOW DATABASES (refused, so the check is skipped) and SHOW MEASUREMENTS, once each.
    expect(influx.queries).toEqual(['SHOW DATABASES', 'SHOW MEASUREMENTS'])
    expect(retries()).toEqual([])
  })

  it('explains a 404: not an InfluxDB 1.x address', async () => {
    fault = () => ({ status: 404, body: '<html><body><h1>404 Not Found</h1></body></html>' })
    const client = new InfluxClient({ url: `${influx.url}/wrong/`, database: 'db', retry: fast })
    await expect(client.listMeasurements()).rejects.toThrow(
      `InfluxDB HTTP 404: 404 Not Found. There is no InfluxDB 1.x /query endpoint at ${influx.url}/wrong; check the URL.`,
    )
    expect(influx.queries.length).toBe(1)
  })

  it('gives up after the configured tries, keeps the checkpoint where it was, and resumes later', async () => {
    const second = (q: string) => isWindow(q) && !isFirstWindow(q)
    let down = true
    fault = (q) => (down && second(q) ? { status: 502, body: 'Bad Gateway' } : undefined)
    const failing = exportToParquet(options({ resume: true, retry: { ...fast, retries: 2 } }))
    await expect(failing).rejects.toThrow('InfluxDB HTTP 502: Bad Gateway (gave up after 3 tries)')
    expect(asked(second)).toBe(3)
    // The first window is done and recorded; the second left nothing behind.
    expect(await parquetFiles(dir)).toEqual(['db/m/dt=2024-01-01/m-20240101T000000Z-0000.parquet'])
    const checkpoint = JSON.parse(await readFile(join(dir, 'db/_checkpoints/m.json'), 'utf8')) as { completedThroughNs: string }
    expect(checkpoint.completedThroughNs).toBe(String(T0 + DAY_NS))

    down = false
    const result = await exportToParquet(options({ resume: true }))
    expect(result.files.map((f) => f.path)).toEqual(['db/m/dt=2024-01-02/m-20240102T000000Z-0000.parquet'])
    expectExact(await readRows(dir), data.points)
  })

  it('retries: 0 turns retries off', async () => {
    fault = (q) => (isFirstWindow(q) ? { status: 503 } : undefined)
    await expect(exportToParquet(options({ retry: { retries: 0 } }))).rejects.toThrow(/^InfluxDB HTTP 503: Service Unavailable$/)
    expect(asked(isFirstWindow)).toBe(1)
  })

  it('waits as long as a 429 answer asks', async () => {
    fault = (q, n) => (isFirstWindow(q) && n === 0 ? { status: 429, body: '{"error":"too many requests"}', headers: { 'retry-after': '1' } } : undefined)
    const started = Date.now()
    const result = await exportToParquet(options({ retry: { minDelayMs: 1, maxDelayMs: 2_000 } }))
    expect(result.rows).toBe(3000)
    expect(retries()).toMatchObject([{ delayMs: 1000 }])
    expect(Date.now() - started).toBeGreaterThanOrEqual(950)
  })

  it('gives up waiting when InfluxDB does not start to answer, then retries', async () => {
    fault = (q, n) => (isFirstWindow(q) && n === 0 ? { delayMs: 3_000 } : undefined)
    const result = await exportToParquet(options({ timeoutMs: 400 }))
    expect(result.rows).toBe(3000)
    expectExact(await readRows(dir), data.points)
    const { error } = retries()[0] as unknown as { error: InfluxError }
    expect(error.kind).toBe('timeout')
    expect(error.message).toBe(
      `InfluxDB at ${influx.url} sent nothing for 0.4 s while waiting for an answer (SELECT * FROM "m" WHERE time >= ${T0} AND time < ${T0 + DAY_NS} GROUP BY *). ` +
        'The server may be overloaded or the query too large; try a smaller --window or a longer --timeout.',
    )
  })

  it('gives up waiting when InfluxDB goes silent in the middle of an answer, then retries', async () => {
    fault = (q, n) => (isFirstWindow(q) && n === 0 ? { stallAfterBytes: 60_000 } : undefined)
    const result = await exportToParquet(options({ timeoutMs: 400 }))
    expect(result.rows).toBe(3000)
    expectExact(await readRows(dir), data.points)
    const { error } = retries()[0] as unknown as { error: InfluxError }
    expect(error.kind).toBe('timeout')
    expect(error.message).toContain('sent nothing for 0.4 s while reading the answer')
  })

  it('does not count the time the destination takes as InfluxDB being silent', async () => {
    const local = new LocalDestination(dir)
    let slowWrites = 0
    const slow: Destination = {
      describe: (p) => local.describe(p),
      readText: (p) => local.readText(p),
      writeText: (p, t) => local.writeText(p, t),
      async openWrite(path) {
        const sink = await local.openWrite(path)
        return {
          ...sink,
          async write(bytes) {
            if (slowWrites++ < 3) await new Promise((r) => setTimeout(r, 250))
            await sink.write(bytes)
          },
        }
      },
    }
    // The first writes each take longer than InfluxDB is allowed to be silent.
    const result = await exportToParquet(options({ destination: slow, timeoutMs: 200, rowGroupSize: 500, to: new Date(Date.UTC(2024, 0, 2)) }))
    expect(result.rows).toBe(1500)
    expect(retries()).toEqual([])
  })

  it('says plainly when nothing listens at the address, without showing credentials', async () => {
    const probe = createServer()
    await new Promise<void>((r) => probe.listen(0, '127.0.0.1', r))
    const { port } = probe.address() as { port: number }
    await new Promise((r) => probe.close(r))
    const failing = exportToParquet(options({ influx: { url: `http://user:hunter2@127.0.0.1:${port}/`, database: 'db' }, retry: { ...fast, retries: 1 } }))
    await expect(failing).rejects.toThrow(`cannot reach InfluxDB at http://127.0.0.1:${port}: connection refused (ECONNREFUSED) (gave up after 2 tries)`)
    await expect(failing).rejects.toMatchObject({ name: 'InfluxError', kind: 'network', retryable: true })
    expect(retries().length).toBe(1)
    expect(JSON.stringify(retries().map((e) => (e as { error: Error }).error.message))).not.toContain('hunter2')
  })

  it('uses a user name and password written into the URL, and never prints them', async () => {
    await influx.close()
    influx = await startMockInflux({ m: data }, `Basic ${Buffer.from('reader:p@ss/word').toString('base64')}`)
    const withCredentials = influx.url.replace('http://', 'http://reader:p%40ss%2Fword@')
    const result = await exportToParquet(options({ influx: { url: withCredentials, database: 'db' } }))
    expect(result.rows).toBe(3000)

    // `username` wins over the URL; here it is wrong, so the server says no.
    const failing = exportToParquet(options({ influx: { url: withCredentials, database: 'db', username: 'other', password: 'wrong' } }))
    await expect(failing).rejects.toThrow('InfluxDB HTTP 401')
    await expect(failing).rejects.not.toThrow(/p@ss|p%40ss|wrong/)
  })

  it('refuses a URL that is not one, without repeating it', async () => {
    const client = new InfluxClient({ url: 'reader:hunter2@influx:8086', database: 'db', retry: fast })
    await expect(client.listMeasurements()).rejects.toThrow('the InfluxDB URL must start with http:// or https://')
    await expect(client.listMeasurements()).rejects.not.toThrow(/hunter2/)
    await expect(new InfluxClient({ url: 'not a url', database: 'db' }).listMeasurements()).rejects.toThrow(
      'the InfluxDB URL is not a valid URL; it should look like http://localhost:8086',
    )
  })

  it('stops at once, without another try, when the caller cancels', async () => {
    const controller = new AbortController()
    fault = (q) => (isFirstWindow(q) ? { status: 503 } : undefined)
    const failing = exportToParquet(
      options({
        influx: { url: influx.url, database: 'db', signal: controller.signal },
        retry: { minDelayMs: 60_000, maxDelayMs: 60_000 },
        onProgress: (e) => e.type === 'retry' && setTimeout(() => controller.abort(), 10),
      }),
    )
    await expect(failing).rejects.toMatchObject({ name: 'AbortError' })
    expect(asked(isFirstWindow)).toBe(1)
    expect(await parquetFiles(dir)).toEqual([])
  })

  it('rejects bad retry and timeout settings before doing anything', async () => {
    await expect(exportToParquet(options({ retry: { retries: -1 } }))).rejects.toThrow('retry.retries must be a whole number of at least 0')
    await expect(exportToParquet(options({ timeoutMs: 0 }))).rejects.toThrow('timeoutMs must be a number greater than zero')
    expect(influx.queries).toEqual([])
  })

  describe('a window written in several parts', () => {
    const parts = (n: number) => Array.from({ length: n }, (_, i) => `db/m/dt=2024-01-01/m-20240101T000000Z-000${i}.parquet`)
    const oneDay = { to: new Date(Date.UTC(2024, 0, 2)), maxRowsPerFile: 400, rowGroupSize: 200 }

    it('is written again from its first part after a failure, with no row twice', async () => {
      // 1500 rows in parts of 400: the cut comes after parts 0 and 1 are finished.
      fault = (q, n) => (isFirstWindow(q) && n === 0 ? { cutAfterBytes: 120_000 } : undefined)
      const result = await exportToParquet(options(oneDay))
      expect(retries().length).toBe(1)
      expect(result.files.map((f) => f.path)).toEqual(parts(4))
      for (const f of result.files.slice(0, -1)) expect(f.rows).toBeGreaterThanOrEqual(400)
      expect(result.rows).toBe(1500)
      expect(await parquetFiles(dir)).toEqual(parts(4))
      expectExact(await readRows(dir), data.points.filter((p) => p.time < T0 + DAY_NS))
      expect(events.filter((e) => e.type === 'file-complete').map((e) => (e as { file: { path: string } }).file.path)).toEqual(parts(4))
    })

    it('removes a part of the failed try that the successful try no longer needs', async () => {
      // Between the two tries most of the data goes away (a retention policy
      // could do that), so the second try needs fewer parts than the first
      // had already finished.
      fault = (q, n) => {
        if (!isFirstWindow(q) || n > 0) return undefined
        setTimeout(() => (data.points = data.points.filter((p) => p.tags.host === 'a' && p.time < T0 + DAY_NS / 4n)), 0)
        return { cutAfterBytes: 120_000 }
      }
      const result = await exportToParquet(options(oneDay))
      expect(result.rows).toBe(data.points.length)
      expect(result.files.map((f) => f.path)).toEqual(parts(1))
      expect(await parquetFiles(dir)).toEqual(parts(1))
      expectExact(await readRows(dir), data.points)
    })

    it('stops with instructions when the destination cannot remove such a part', async () => {
      const local = new LocalDestination(dir)
      const noRemove: Destination = {
        describe: (p) => local.describe(p),
        readText: (p) => local.readText(p),
        writeText: (p, t) => local.writeText(p, t),
        openWrite: (p) => local.openWrite(p),
      }
      fault = (q, n) => {
        if (!isFirstWindow(q) || n > 0) return undefined
        setTimeout(() => (data.points = data.points.filter((p) => p.tags.host === 'a' && p.time < T0 + DAY_NS / 4n)), 0)
        return { cutAfterBytes: 120_000 }
      }
      await expect(exportToParquet(options({ ...oneDay, destination: noRemove, resume: true }))).rejects.toThrow(
        /m-20240101T000000Z-0001\.parquet was written by a failed try of window m 2024-01-01T00:00:00\.000Z and is not part of the finished export; delete it by hand/,
      )
      // The window is not recorded as done.
      expect(await local.readText('db/_checkpoints/m.json')).toBeNull()
    })
  })
})
