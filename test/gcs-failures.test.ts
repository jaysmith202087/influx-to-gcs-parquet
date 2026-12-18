/**
 * Google Cloud Storage failing in the ways it does: an upload that breaks
 * part way, one that stops moving, a missing bucket, missing permissions,
 * missing credentials. The storage client is a stand-in; no network, no
 * credentials.
 */
import { Writable } from 'node:stream'
import { parquetReadObjects } from 'hyparquet'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { DestinationError, GcsDestination, exportToParquet, type ProgressEvent } from '../src/index.js'
import { startMockInflux } from './mock-influx.js'

const T0 = BigInt(Date.UTC(2024, 0, 1)) * 1_000_000n
const fast = { minDelayMs: 1, maxDelayMs: 5 }

/** The shape of the errors @google-cloud/storage throws: an HTTP status and Google's message. */
function apiError(status: number, message: string): Error {
  return Object.assign(new Error(message), { status, response: { status } })
}

type Plan = {
  /** What an upload of this path does, by how many uploads of it came before. */
  upload?: (path: string, seenBefore: number) => { failAfterBytes?: number; error?: Error; hang?: 'write' | 'finish' } | undefined
  download?: (path: string, seenBefore: number) => Error | undefined
  save?: (path: string, seenBefore: number) => Error | undefined
  remove?: (path: string) => Error | undefined
}

/** In-memory stand-in for the parts of @google-cloud/storage we call. */
function fakeStorage(plan: Plan = {}) {
  const objects = new Map<string, Buffer>()
  const calls = new Map<string, number>()
  const count = (key: string) => {
    const n = calls.get(key) ?? 0
    calls.set(key, n + 1)
    return n
  }
  const deleted: string[] = []
  const storage = {
    bucket: () => ({
      file: (name: string) => ({
        createWriteStream() {
          const seenBefore = count(`upload ${name}`)
          const behaviour = plan.upload?.(name, seenBefore)
          const parts: Buffer[] = []
          let bytes = 0
          return new Writable({
            highWaterMark: 1024,
            write(chunk: Buffer, _encoding, callback) {
              parts.push(chunk)
              bytes += chunk.length
              if (behaviour?.failAfterBytes !== undefined && bytes >= behaviour.failAfterBytes) return callback(behaviour.error)
              if (behaviour?.hang === 'write' && bytes > 4096) return // never calls back: no drain
              callback()
            },
            final(callback) {
              if (behaviour?.hang === 'finish') return
              // Like a real upload, the object only exists once it is complete.
              objects.set(name, Buffer.concat(parts))
              callback()
            },
          })
        },
        async download() {
          const failure = plan.download?.(name, count(`download ${name}`))
          if (failure) throw failure
          const found = objects.get(name)
          if (!found) throw apiError(404, `No such object: b/${name}`)
          return [found]
        },
        async save(text: string) {
          const failure = plan.save?.(name, count(`save ${name}`))
          if (failure) throw failure
          objects.set(name, Buffer.from(text))
        },
        async delete() {
          const failure = plan.remove?.(name)
          if (failure) throw failure
          deleted.push(name)
          objects.delete(name)
        },
      }),
    }),
  }
  return { storage, objects, calls, deleted }
}

async function rowsOf(objects: Map<string, Buffer>) {
  const rows: Record<string, unknown>[] = []
  for (const [name, bytes] of [...objects].sort()) {
    if (!name.endsWith('.parquet')) continue
    rows.push(...(await parquetReadObjects({ file: bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer })))
  }
  return rows
}

describe('Google Cloud Storage failures', () => {
  let influx: Awaited<ReturnType<typeof startMockInflux>>
  let events: ProgressEvent[]
  const FILE = 'db/m/dt=2024-01-01/m-20240101T000000Z-0000.parquet'
  const CHECKPOINT = 'db/_checkpoints/m.json'

  const run = (storage: unknown, extra: { timeoutMs?: number; retries?: number; resume?: boolean } = {}) =>
    exportToParquet({
      influx: { url: influx.url, database: 'db', chunkSize: 200 },
      destination: new GcsDestination({ bucket: 'b', storage, timeoutMs: extra.timeoutMs }),
      to: new Date(Date.UTC(2024, 0, 2)),
      rowGroupSize: 500,
      resume: extra.resume ?? true,
      retry: { ...fast, ...(extra.retries === undefined ? {} : { retries: extra.retries }) },
      onProgress: (e) => events.push(e),
    })
  const retries = () => events.filter((e) => e.type === 'retry') as unknown as { operation: string; error: DestinationError }[]

  beforeEach(async () => {
    events = []
    influx = await startMockInflux({
      m: {
        fieldTypes: { v: 'float', n: 'integer' },
        tagKeys: ['k'],
        points: Array.from({ length: 3000 }, (_, i) => ({ time: T0 + BigInt(i) * 7n, tags: { k: `series ${i % 3}` }, fields: { v: i / 3, n: 9_007_199_254_740_993n + BigInt(i) } })),
      },
    })
  })
  afterEach(() => influx.close())

  it('starts the window again when an upload breaks part way', async () => {
    const { storage, objects, calls } = fakeStorage({
      upload: (path, n) => (path === FILE && n === 0 ? { failAfterBytes: 20_000, error: apiError(503, 'Service Unavailable') } : undefined),
    })
    const result = await run(storage)
    expect(result.rows).toBe(3000)
    expect(result.files.map((f) => f.location)).toEqual([`gs://b/${FILE}`])
    expect(calls.get(`upload ${FILE}`)).toBe(2)
    const rows = await rowsOf(objects)
    expect(rows.length).toBe(3000)
    expect(new Set(rows.map((r) => `${String(r.n)}`)).size).toBe(3000)
    expect(retries().length).toBe(1)
    const { error, operation } = retries()[0]!
    expect(operation).toBe('window m 2024-01-01T00:00:00.000Z')
    expect(error).toBeInstanceOf(DestinationError)
    expect(error).toMatchObject({ retryable: true, status: 503 })
    expect(error.message).toBe(`Google Cloud Storage HTTP 503 on write of gs://b/${FILE}: Service Unavailable`)
  })

  it('starts the window again when the connection to GCS drops', async () => {
    const reset = Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' })
    const { storage, objects } = fakeStorage({ upload: (_path, n) => (n === 0 ? { failAfterBytes: 1, error: reset } : undefined) })
    expect((await run(storage)).rows).toBe(3000)
    expect((await rowsOf(objects)).length).toBe(3000)
    expect(retries()[0]!.error.message).toBe(`lost the connection to Google Cloud Storage on write of gs://b/${FILE}: the connection was reset (ECONNRESET)`)
  })

  it('gives up an upload that accepts no more data, and tries again', async () => {
    const { storage, objects } = fakeStorage({ upload: (_path, n) => (n === 0 ? { hang: 'write' } : undefined) })
    expect((await run(storage, { timeoutMs: 100 })).rows).toBe(3000)
    expect((await rowsOf(objects)).length).toBe(3000)
    expect(retries()[0]!.error.message).toBe(`upload of gs://b/${FILE} accepted no data for 0.1 s; gave it up`)
  })

  it('gives up an upload that never finishes, and tries again', async () => {
    const { storage, objects } = fakeStorage({ upload: (_path, n) => (n === 0 ? { hang: 'finish' } : undefined) })
    expect((await run(storage, { timeoutMs: 100 })).rows).toBe(3000)
    expect((await rowsOf(objects)).length).toBe(3000)
    expect(retries()[0]!.error.message).toBe(`upload of gs://b/${FILE} did not finish for 0.1 s; gave it up`)
  })

  it('retries reading and writing the checkpoint', async () => {
    const { storage, objects, calls } = fakeStorage({
      download: (_path, n) => (n === 0 ? apiError(500, 'Backend Error') : undefined),
      save: (_path, n) => (n < 2 ? apiError(429, 'Too Many Requests') : undefined),
    })
    expect((await run(storage)).rows).toBe(3000)
    expect(calls.get(`download ${CHECKPOINT}`)).toBe(2)
    expect(calls.get(`save ${CHECKPOINT}`)).toBe(3)
    expect(JSON.parse(objects.get(CHECKPOINT)!.toString()).measurement).toBe('m')
    expect(retries().map((r) => r.operation)).toEqual([
      `reading checkpoint gs://b/${CHECKPOINT}`,
      `writing checkpoint gs://b/${CHECKPOINT}`,
      `writing checkpoint gs://b/${CHECKPOINT}`,
    ])
    // The data file was uploaded once: a checkpoint failure does not redo the window.
    expect(calls.get(`upload ${FILE}`)).toBe(1)
  })

  it('still reads a missing checkpoint as "nothing exported yet"', async () => {
    const { storage } = fakeStorage()
    const destination = new GcsDestination({ bucket: 'b', storage })
    expect(await destination.readText('db/_checkpoints/none.json')).toBeNull()
    // An object name that happens to contain "bucket" is still just a missing object.
    expect(await destination.readText('my-bucket/none.json')).toBeNull()
  })

  it('names a bucket that does not exist, without retrying', async () => {
    const missing = () => apiError(404, 'The specified bucket does not exist.')
    const reading = fakeStorage({ download: missing })
    await expect(run(reading.storage)).rejects.toThrow(`cannot read gs://b/${CHECKPOINT} (HTTP 404): bucket b was not found. Check the bucket name and project.`)
    expect(reading.calls.get(`download ${CHECKPOINT}`)).toBe(1)

    const writing = fakeStorage({ upload: () => ({ failAfterBytes: 1, error: missing() }) })
    await expect(run(writing.storage, { resume: false })).rejects.toThrow(`cannot write gs://b/${FILE} (HTTP 404): bucket b was not found.`)
    expect(writing.calls.get(`upload ${FILE}`)).toBe(1)
    expect(retries()).toEqual([])
  })

  it('says which permissions are missing, without retrying', async () => {
    const denied = apiError(403, 'exporter@p.iam.gserviceaccount.com does not have storage.objects.create access to the Google Cloud Storage object.')
    const { storage, calls } = fakeStorage({ upload: () => ({ failAfterBytes: 1, error: denied }) })
    const failing = run(storage, { resume: false })
    await expect(failing).rejects.toThrow(
      `not allowed to write gs://b/${FILE} (HTTP 403): exporter@p.iam.gserviceaccount.com does not have storage.objects.create access to the Google Cloud Storage object.. ` +
        'The account needs storage.objects.create, storage.objects.get and storage.objects.delete on bucket b (for example the Storage Object User role).',
    )
    await expect(failing).rejects.toMatchObject({ name: 'DestinationError', retryable: false, status: 403, cause: denied })
    expect(calls.get(`upload ${FILE}`)).toBe(1)
  })

  it('says how to log in when there are no credentials', async () => {
    const none = new Error('Could not load the default credentials. Browse to https://cloud.google.com/docs/authentication/getting-started for more information.')
    const { storage } = fakeStorage({ download: () => none })
    await expect(run(storage)).rejects.toThrow(
      /^no usable Google credentials for gs:\/\/b\/db\/_checkpoints\/m\.json: Could not load the default credentials\..*Run "gcloud auth application-default login", set GOOGLE_APPLICATION_CREDENTIALS, or pass --key-file\.$/,
    )
    expect(retries()).toEqual([])
  })

  it('gives up after the configured tries and leaves no object and no checkpoint', async () => {
    const { storage, objects, calls } = fakeStorage({ upload: () => ({ failAfterBytes: 20_000, error: apiError(503, 'Service Unavailable') }) })
    await expect(run(storage, { retries: 2 })).rejects.toThrow(`Google Cloud Storage HTTP 503 on write of gs://b/${FILE}: Service Unavailable (gave up after 3 tries)`)
    expect(calls.get(`upload ${FILE}`)).toBe(3)
    expect([...objects.keys()]).toEqual([])
  })

  it('remove() deletes an object and does not mind one that is already gone', async () => {
    const { storage, objects, deleted } = fakeStorage({ remove: (path) => (path === 'gone' ? apiError(404, 'No such object: b/gone') : path === 'locked' ? apiError(403, 'no') : undefined) })
    objects.set('x', Buffer.from('1'))
    const destination = new GcsDestination({ bucket: 'b', storage })
    await destination.remove('x')
    expect(deleted).toEqual(['x'])
    await expect(destination.remove('gone')).resolves.toBeUndefined()
    await expect(destination.remove('locked')).rejects.toThrow('not allowed to delete gs://b/locked (HTTP 403)')
  })

  it('rejects a timeout that is not a positive number', () => {
    expect(() => new GcsDestination({ bucket: 'b', timeoutMs: -5 })).toThrow('timeoutMs must be a number greater than zero')
  })
})
