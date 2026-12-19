/**
 * The Google Cloud Storage destination with the real @google-cloud/storage
 * client, talking HTTP to an in-memory server (mock-gcs.ts). No network
 * beyond 127.0.0.1, no credentials.
 *
 * The first block is the same set of checks that CI runs against
 * fake-gcs-server. The second covers what an emulator cannot be told to do:
 * refusals, overload answers, uploads that break or stall part way.
 */
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest'
import type { Storage } from '@google-cloud/storage'
import { DestinationError, GcsDestination, exportToParquet, type ExportOptions, type ProgressEvent } from '../src/index.js'
import { startFaultProxy } from './fault-proxy.js'
import {
  CHECKPOINT,
  DAY1,
  DAY2,
  expectExact,
  fast,
  gcsCliSuite,
  gcsRoundTripSuite,
  listNames,
  readObjectRows,
  sampleMeasurement,
  verificationClient,
} from './gcs-suite.js'
import { crc32c, startMockGcs, type MockGcsFault, type MockGcsRequest } from './mock-gcs.js'
import { startMockInflux, type MockMeasurement } from './mock-influx.js'

describe('real storage client against the in-memory server', () => {
  let gcs: Awaited<ReturnType<typeof startMockGcs>>
  beforeAll(async () => {
    gcs = await startMockGcs()
  })
  afterAll(async () => {
    await gcs.close()
  })
  gcsRoundTripSuite(() => gcs.url, { uploadContentTypeHeader: true })
  gcsCliSuite(() => gcs.url)
})

describe('real storage client when Cloud Storage misbehaves', () => {
  const bucket = 'b'
  let gcs: Awaited<ReturnType<typeof startMockGcs>>
  let storage: Storage
  let influx: Awaited<ReturnType<typeof startMockInflux>>
  let data: MockMeasurement
  let events: ProgressEvent[]
  let fault: (request: MockGcsRequest) => MockGcsFault | undefined

  const options = (extra: Partial<ExportOptions> = {}): ExportOptions => ({
    influx: { url: influx.url, database: 'db', chunkSize: 500 },
    destination: new GcsDestination({ bucket, endpoint: gcs.url }),
    to: new Date(Date.UTC(2024, 0, 3)),
    rowGroupSize: 400,
    retry: fast,
    onProgress: (e) => events.push(e),
    ...extra,
  })
  const retries = () => events.filter((e) => e.type === 'retry') as unknown as { operation: string; attempt: number; error: DestinationError }[]
  const failure = (run: Promise<unknown>) =>
    run.then(
      () => {
        throw new Error('expected the export to fail')
      },
      (err: unknown) => err as DestinationError,
    )
  const expectComplete = async () => {
    expect(await listNames(storage, bucket)).toEqual([CHECKPOINT, DAY1, DAY2])
    expectExact([...(await readObjectRows(storage, bucket, DAY1)), ...(await readObjectRows(storage, bucket, DAY2))], data.points)
  }

  beforeEach(async () => {
    fault = () => undefined
    gcs = await startMockGcs({ buckets: [bucket], fault: (request) => fault(request) })
    storage = verificationClient(gcs.url)
    data = sampleMeasurement()
    events = []
    influx = await startMockInflux({ m: data })
  })
  afterEach(async () => {
    await influx.close()
    await gcs.close()
  })

  it('writes the window again when the connection breaks in the middle of an upload', async () => {
    fault = (r) => (r.kind === 'upload-data' && r.object === DAY1 && r.seenBefore === 0 ? { cutAfterBytes: 5_000 } : undefined)
    const result = await exportToParquet(options())
    expect(result.rows).toBe(3000)
    expect(retries().length).toBe(1)
    expect(retries()[0]!.operation).toBe('window m 2024-01-01T00:00:00.000Z')
    expect(retries()[0]!.error).toBeInstanceOf(DestinationError)
    expect(retries()[0]!.error.retryable).toBe(true)
    expect(retries()[0]!.error.message).toMatch(/^lost the connection to Google Cloud Storage on write of gs:\/\/b\/db\/m\/dt=2024-01-01\/.*\(E[A-Z]+\)$/)
    // A new upload each time, never a patched-up one.
    expect(gcs.count('upload-start', DAY1)).toBe(2)
    await expectComplete()
  })

  it('writes the window again after HTTP 503 in the middle of an upload', async () => {
    fault = (r) => (r.kind === 'upload-data' && r.object === DAY2 && r.seenBefore < 2 ? { status: 503, message: 'Backend Error' } : undefined)
    const result = await exportToParquet(options())
    expect(result.rows).toBe(3000)
    expect(retries().map((r) => r.attempt)).toEqual([1, 2])
    expect(retries()[0]!.error.status).toBe(503)
    expect(retries()[0]!.error.message).toMatch(/^Google Cloud Storage HTTP 503 on write of gs:\/\/b\/db\/m\/dt=2024-01-02\//)
    await expectComplete()
  })

  it('retries overload answers when an upload starts and on checkpoints', async () => {
    const once = new Set(['upload-start', 'upload-simple', 'download'])
    fault = (r) => (once.has(r.kind) && r.seenBefore === 0 ? { status: r.kind === 'download' ? 500 : 429, message: 'Slow down' } : undefined)
    const result = await exportToParquet(options({ resume: true }))
    expect(result.rows).toBe(3000)
    expect(retries().map((r) => [r.operation, r.error.status])).toEqual([
      [`reading checkpoint gs://b/${CHECKPOINT}`, 500],
      ['window m 2024-01-01T00:00:00.000Z', 429],
      [`writing checkpoint gs://b/${CHECKPOINT}`, 429],
      ['window m 2024-01-02T00:00:00.000Z', 429],
    ])
    await expectComplete()
  })

  it('gives up a stalled upload after the timeout and writes the window again', async () => {
    fault = (r) => (r.kind === 'upload-data' && r.object === DAY1 && r.seenBefore === 0 ? { hang: true } : undefined)
    const result = await exportToParquet(options({ destination: new GcsDestination({ bucket, endpoint: gcs.url, timeoutMs: 300 }) }))
    expect(result.rows).toBe(3000)
    expect(retries().length).toBe(1)
    expect(retries()[0]!.error.message).toMatch(/^upload of gs:\/\/b\/db\/m\/dt=2024-01-01\/.* for 0\.3 s; gave it up$/)
    await expectComplete()
  })

  it('makes exactly one request per try: the client does not retry underneath', async () => {
    fault = (r) => (r.kind === 'download' ? { status: 503 } : undefined)
    const err = await failure(exportToParquet(options({ resume: true, retry: { ...fast, retries: 2 } })))
    expect(err.status).toBe(503)
    expect(err.message).toContain('(gave up after 3 tries)')
    expect(gcs.count('download')).toBe(3)
    expect(retries().length).toBe(2)

    // With retries turned off, a failure is final at once.
    const before = gcs.count('download')
    await failure(exportToParquet(options({ resume: true, retry: { retries: 0 } })))
    expect(gcs.count('download') - before).toBe(1)
  })

  it('keeps the storage client retries when they are asked for', async () => {
    fault = (r) => (r.kind === 'download' && r.seenBefore < 2 ? { status: 503 } : undefined)
    const destination = new GcsDestination({
      bucket,
      endpoint: gcs.url,
      storageOptions: { retryOptions: { autoRetry: true, maxRetries: 3, retryDelayMultiplier: 1.01, maxRetryDelay: 1 } },
    })
    expect(await destination.readText(CHECKPOINT)).toBeNull()
    expect(gcs.count('download')).toBeGreaterThanOrEqual(3)
  })

  it('explains a refusal when the upload starts, and does not retry it', async () => {
    fault = (r) =>
      r.kind === 'upload-start'
        ? { status: 403, message: 'exporter@proj.iam.gserviceaccount.com does not have storage.objects.create access to the Google Cloud Storage object.' }
        : undefined
    const err = await failure(exportToParquet(options()))
    expect(err).toBeInstanceOf(DestinationError)
    expect(err.status).toBe(403)
    expect(err.retryable).toBe(false)
    expect(err.message).toContain(`not allowed to write gs://b/${DAY1} (HTTP 403)`)
    expect(err.message).toContain('does not have storage.objects.create access')
    expect(err.message).toContain('Storage Object User')
    expect(retries()).toEqual([])
    expect(gcs.count('upload-start')).toBe(1)
    expect(await listNames(storage, bucket)).toEqual([])
  })

  it('explains a refusal that comes in the middle of an upload', async () => {
    fault = (r) => (r.kind === 'upload-data' ? { status: 403, message: 'Access denied by a VPC Service Controls perimeter.' } : undefined)
    const err = await failure(exportToParquet(options()))
    expect(err.status).toBe(403)
    expect(err.message).toContain('not allowed to write')
    expect(err.message).toContain('Access denied by a VPC Service Controls perimeter.')
    expect(err.message).not.toContain('[object Object]')
    expect(retries()).toEqual([])
  })

  it('explains rejected credentials and a refused checkpoint', async () => {
    fault = (r) => (r.kind === 'download' ? { status: 401, message: 'Invalid Credentials' } : undefined)
    const unauthorised = await failure(exportToParquet(options({ resume: true })))
    expect(unauthorised.status).toBe(401)
    expect(unauthorised.message).toContain('rejected the credentials (HTTP 401)')
    expect(unauthorised.message).toContain('Invalid Credentials')
    // The message is Google's sentence, not the JSON document around it.
    expect(unauthorised.message).not.toContain('{"error"')

    fault = (r) => (r.kind === 'upload-simple' ? { status: 403, message: 'no storage.objects.create' } : undefined)
    const refused = await failure(exportToParquet(options()))
    expect(refused.status).toBe(403)
    expect(refused.message).toContain(`not allowed to write gs://b/${CHECKPOINT}`)
    // The Parquet file of the window was complete before the checkpoint was refused.
    expect(await listNames(storage, bucket)).toEqual([DAY1])
  })

  it('reports a refused delete instead of ignoring it', async () => {
    fault = (r) => (r.kind === 'delete' ? { status: 403, message: 'no storage.objects.delete' } : undefined)
    const destination = new GcsDestination({ bucket, endpoint: gcs.url })
    await destination.writeText('x.json', '{}')
    const err = await failure(destination.remove('x.json'))
    expect(err.status).toBe(403)
    expect(err.message).toContain('not allowed to delete gs://b/x.json')
  })

  it('throws away an upload that arrived damaged and sends it again', async () => {
    // Flip one byte of the first upload on its way through.
    const proxy = await startCorruptingProxy(gcs.url)
    try {
      const result = await exportToParquet(options({ destination: new GcsDestination({ bucket, endpoint: proxy.url }) }))
      expect(proxy.corrupted).toBe(1)
      expect(result.rows).toBe(3000)
      expect(retries().length).toBe(1)
      expect(retries()[0]!.error.message).toMatch(/^upload of gs:\/\/b\/.* arrived damaged \(checksum mismatch\) and was deleted/)
      await expectComplete()
    } finally {
      await proxy.close()
    }
  })

  it('uses STORAGE_EMULATOR_HOST when no endpoint is given', async () => {
    const before = process.env.STORAGE_EMULATOR_HOST
    process.env.STORAGE_EMULATOR_HOST = gcs.url
    try {
      const result = await exportToParquet(options({ destination: new GcsDestination({ bucket }) }))
      expect(result.rows).toBe(3000)
      await expectComplete()
    } finally {
      if (before === undefined) delete process.env.STORAGE_EMULATOR_HOST
      else process.env.STORAGE_EMULATOR_HOST = before
    }
  })

  it('says which credentials are missing when a key file does not exist', async () => {
    const destination = new GcsDestination({ bucket, storageOptions: { apiEndpoint: gcs.url, projectId: 'p', keyFilename: '/nonexistent/key.json' } })
    const err = await failure(destination.writeText('x.json', '{}'))
    expect(err).toBeInstanceOf(DestinationError)
    expect(err.retryable).toBe(false)
    expect(err.message).toContain('no usable Google credentials for gs://b/x.json')
    expect(err.message).toContain('--key-file')
    expect(gcs.requests.length).toBe(0)
  })
})

it('computes CRC32C the way Cloud Storage reports it', () => {
  // The check value of CRC-32C for "123456789" is 0xE3069283.
  expect(Buffer.from(crc32c(Buffer.from('123456789')), 'base64').toString('hex')).toBe('e3069283')
})

/**
 * A TCP proxy that changes one byte in the body of the first upload, as a
 * faulty network device would.
 */
async function startCorruptingProxy(upstreamUrl: string) {
  const { connect, createServer } = await import('node:net')
  const upstream = new URL(upstreamUrl)
  let corrupted = 0
  const sockets = new Set<import('node:net').Socket>()
  const server = createServer((client) => {
    const target = connect(Number(upstream.port), upstream.hostname)
    sockets.add(client).add(target)
    let inUpload = false
    client.on('data', (data: Buffer) => {
      if (corrupted === 0) {
        const at = data.indexOf('upload_id=')
        if (at !== -1) inUpload = true
        if (inUpload) {
          const headerEnd = at === -1 ? 0 : data.indexOf('\r\n\r\n', at) + 4
          // Past the headers and the first chunk-size line, inside the data.
          if (headerEnd >= 4 && data.length > headerEnd + 64) {
            data = Buffer.from(data)
            data[headerEnd + 40]! ^= 0xff
            corrupted++
          } else if (at === -1 && data.length > 64) {
            data = Buffer.from(data)
            data[40]! ^= 0xff
            corrupted++
          }
        }
      }
      target.write(data)
    })
    target.on('data', (data: Buffer) => client.write(data))
    const drop = () => {
      client.destroy()
      target.destroy()
    }
    client.on('end', () => target.end())
    target.on('end', () => client.end())
    client.on('error', drop)
    target.on('error', drop)
    client.on('close', drop)
    target.on('close', drop)
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const { port } = server.address() as import('node:net').AddressInfo
  return {
    url: `http://127.0.0.1:${port}`,
    get corrupted() {
      return corrupted
    },
    close: () =>
      new Promise<void>((resolve) => {
        for (const socket of sockets) socket.destroy()
        server.close(() => resolve())
      }),
  }
}
