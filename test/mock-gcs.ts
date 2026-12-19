import { createHash } from 'node:crypto'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'

/**
 * A small in-memory Google Cloud Storage, speaking the part of the JSON API
 * that @google-cloud/storage uses for what this package does: resumable and
 * one-request uploads, downloads, deletes, listing and creating buckets.
 *
 * It exists so the real storage client can be exercised over real HTTP in
 * the ordinary test run, including answers the emulator in CI cannot be made
 * to give (403, 5xx, a stalled upload). The emulator tests in
 * test/integration run the same checks against fake-gcs-server.
 */

/** What to do with one request instead of serving it. */
export type MockGcsFault =
  /** Answer with this HTTP status and Google's JSON error shape. */
  | { status: number; message?: string; headers?: Record<string, string> }
  /** Take this many bytes of the request body, then drop the connection. */
  | { cutAfterBytes: number }
  /** Read the request and never answer. */
  | { hang: true }

export interface MockGcsRequest {
  /** upload-start, upload-data, upload-status, upload-simple, download, metadata, delete, list, bucket-create */
  kind: string
  bucket: string
  object: string
  /** How many requests of this kind for this object came before. */
  seenBefore: number
}

export interface MockGcsOptions {
  buckets?: string[]
  fault?: (request: MockGcsRequest) => MockGcsFault | undefined
}

interface StoredObject {
  data: Buffer
  contentType: string
  generation: number
}

interface UploadSession {
  bucket: string
  object: string
  contentType: string
  parts: Buffer[]
  received: number
  done: boolean
}

const CRC32C_TABLE = Array.from({ length: 256 }, (_, n) => {
  let c = n
  for (let k = 0; k < 8; k++) c = c & 1 ? 0x82f63b78 ^ (c >>> 1) : c >>> 1
  return c >>> 0
})

/** CRC32C as Cloud Storage reports it: base64 of the big-endian value. */
export function crc32c(data: Uint8Array): string {
  let crc = 0xffffffff
  for (const byte of data) crc = CRC32C_TABLE[(crc ^ byte) & 0xff]! ^ (crc >>> 8)
  const out = Buffer.alloc(4)
  out.writeUInt32BE((crc ^ 0xffffffff) >>> 0)
  return out.toString('base64')
}

function apiError(res: ServerResponse, status: number, message: string, headers: Record<string, string> = {}) {
  const reason = { 400: 'invalid', 401: 'required', 403: 'forbidden', 404: 'notFound', 429: 'rateLimitExceeded' }[status] ?? 'backendError'
  const body = JSON.stringify({ error: { code: status, message, errors: [{ message, domain: 'global', reason }] } })
  res.writeHead(status, { 'content-type': 'application/json; charset=UTF-8', 'content-length': Buffer.byteLength(body), ...headers })
  res.end(body)
}

function json(res: ServerResponse, value: unknown) {
  const body = JSON.stringify(value)
  res.writeHead(200, { 'content-type': 'application/json; charset=UTF-8', 'content-length': Buffer.byteLength(body) })
  res.end(body)
}

async function readBody(req: IncomingMessage): Promise<Buffer> {
  const parts: Buffer[] = []
  for await (const part of req) parts.push(part as Buffer)
  return Buffer.concat(parts)
}

export async function startMockGcs(options: MockGcsOptions = {}) {
  const buckets = new Set(options.buckets ?? [])
  const objects = new Map<string, StoredObject>()
  const sessions = new Map<string, UploadSession>()
  const requests: MockGcsRequest[] = []
  const counts = new Map<string, number>()
  let nextId = 1
  let generation = 1

  const resource = (bucket: string, name: string, stored: StoredObject) => ({
    kind: 'storage#object',
    id: `${bucket}/${name}/${stored.generation}`,
    name,
    bucket,
    generation: String(stored.generation),
    contentType: stored.contentType,
    size: String(stored.data.length),
    // The client compares these with what it sent and deletes the object on a mismatch.
    crc32c: crc32c(stored.data),
    md5Hash: createHash('md5').update(stored.data).digest('base64'),
  })

  const handle = async (req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? '/', 'http://mock')
    const path = url.pathname
    const method = req.method ?? 'GET'
    const query = url.searchParams

    // Work out what is being asked before deciding whether to serve it.
    let kind = ''
    let bucket = ''
    let object = ''
    let match: RegExpExecArray | null
    if ((match = /^\/upload\/storage\/v1\/b\/([^/]+)\/o$/.exec(path))) {
      bucket = decodeURIComponent(match[1]!)
      const uploadId = query.get('upload_id')
      if (uploadId) {
        object = sessions.get(uploadId)?.object ?? ''
        kind = /^bytes \*\//.test(String(req.headers['content-range'] ?? '')) ? 'upload-status' : 'upload-data'
      } else {
        object = query.get('name') ?? ''
        kind = query.get('uploadType') === 'resumable' ? 'upload-start' : 'upload-simple'
      }
    } else if ((match = /^\/(?:download\/)?storage\/v1\/b\/([^/]+)\/o\/(.+)$/.exec(path))) {
      bucket = decodeURIComponent(match[1]!)
      object = decodeURIComponent(match[2]!)
      kind = method === 'DELETE' ? 'delete' : query.get('alt') === 'media' ? 'download' : 'metadata'
    } else if ((match = /^\/storage\/v1\/b\/([^/]+)\/o$/.exec(path))) {
      bucket = decodeURIComponent(match[1]!)
      kind = 'list'
    } else if (path === '/storage/v1/b' && method === 'POST') {
      kind = 'bucket-create'
    } else if (path === '/storage/v1/b') {
      return json(res, { kind: 'storage#buckets', items: [...buckets].sort().map((name) => ({ kind: 'storage#bucket', id: name, name })) })
    } else {
      await readBody(req)
      return apiError(res, 404, `mock GCS does not know ${method} ${path}`)
    }

    const countKey = `${kind} ${bucket}/${object}`
    const seenBefore = counts.get(countKey) ?? 0
    counts.set(countKey, seenBefore + 1)
    const request: MockGcsRequest = { kind, bucket, object, seenBefore }
    requests.push(request)
    const fault = options.fault?.(request)

    if (fault && 'hang' in fault) {
      req.resume()
      return
    }
    if (fault && 'status' in fault) {
      await readBody(req)
      return apiError(res, fault.status, fault.message ?? `injected HTTP ${fault.status}`, fault.headers)
    }

    if (kind === 'bucket-create') {
      const { name } = JSON.parse((await readBody(req)).toString()) as { name: string }
      if (buckets.has(name)) return apiError(res, 409, 'Your previous request to create the named bucket succeeded and you already own it.')
      buckets.add(name)
      return json(res, { kind: 'storage#bucket', id: name, name })
    }
    if (!buckets.has(bucket)) {
      await readBody(req)
      return apiError(res, 404, 'The specified bucket does not exist.')
    }

    if (kind === 'upload-start') {
      // The storage client names the content type in this header, not in
      // the metadata; Google reads both.
      const metadata = JSON.parse((await readBody(req)).toString() || '{}') as { contentType?: string }
      const id = `session-${nextId++}`
      sessions.set(id, {
        bucket,
        object,
        contentType: metadata.contentType ?? String(req.headers['x-upload-content-type'] ?? 'application/octet-stream'),
        parts: [],
        received: 0,
        done: false,
      })
      const location = `http://${req.headers.host}${path}?uploadType=resumable&name=${encodeURIComponent(object)}&upload_id=${id}`
      res.writeHead(200, { location, 'content-length': 0 })
      return res.end()
    }

    if (kind === 'upload-status' || kind === 'upload-data') {
      const session = sessions.get(query.get('upload_id') ?? '')
      if (!session) {
        await readBody(req)
        return apiError(res, 404, 'Upload session not found.')
      }
      const finish = () => {
        session.done = true
        const stored = { data: Buffer.concat(session.parts), contentType: session.contentType, generation: generation++ }
        objects.set(`${session.bucket}/${session.object}`, stored)
        json(res, resource(session.bucket, session.object, stored))
      }
      const incomplete = () => {
        res.writeHead(308, { 'content-length': 0, ...(session.received > 0 ? { range: `bytes=0-${session.received - 1}` } : {}) })
        res.end()
      }
      const range = String(req.headers['content-range'] ?? '')
      if (kind === 'upload-status') {
        await readBody(req)
        if (session.done) return json(res, resource(session.bucket, session.object, objects.get(`${session.bucket}/${session.object}`)!))
        // "bytes */123" with everything already here completes the upload.
        const total = /^bytes \*\/(\d+)$/.exec(range)
        if (total && Number(total[1]) === session.received) return finish()
        return incomplete()
      }
      const parsed = /^bytes (\d+)-(\d+|\*)\/(\d+|\*)$/.exec(range)
      if (!parsed) {
        await readBody(req)
        return apiError(res, 400, `Invalid Content-Range: ${range}`)
      }
      const offset = Number(parsed[1])
      if (offset !== session.received) {
        await readBody(req)
        return apiError(res, 400, `Invalid request. Upload has ${session.received} bytes; got a chunk starting at ${offset}.`)
      }
      const cutAfter = fault && 'cutAfterBytes' in fault ? fault.cutAfterBytes : undefined
      let taken = 0
      // Bytes count as received as they arrive, as on the real service: a
      // broken request leaves what got through.
      for await (const part of req) {
        let chunk = part as Buffer
        if (cutAfter !== undefined && taken + chunk.length >= cutAfter) {
          chunk = chunk.subarray(0, cutAfter - taken)
          session.parts.push(chunk)
          session.received += chunk.length
          req.socket.destroy()
          return
        }
        taken += chunk.length
        session.parts.push(chunk)
        session.received += chunk.length
      }
      if (cutAfter !== undefined) {
        req.socket.destroy()
        return
      }
      const total = parsed[3] === '*' ? (parsed[2] === '*' ? session.received : undefined) : Number(parsed[3])
      return total === session.received ? finish() : incomplete()
    }

    if (kind === 'upload-simple') {
      const body = await readBody(req)
      const type = String(req.headers['content-type'] ?? '')
      const boundary = /boundary="?([^";]+)"?/.exec(type)?.[1]
      let data = body
      let contentType = type || 'application/octet-stream'
      if (boundary) {
        // multipart/related: a JSON part with the metadata, then the content.
        const marker = Buffer.from(`--${boundary}`)
        const sections: Buffer[] = []
        let from = body.indexOf(marker)
        while (from !== -1) {
          const next = body.indexOf(marker, from + marker.length)
          if (next === -1) break
          sections.push(body.subarray(from + marker.length + 2, next - 2))
          from = next
        }
        if (sections.length !== 2) return apiError(res, 400, 'Expected a metadata part and a content part.')
        const split = (section: Buffer) => {
          const at = section.indexOf('\r\n\r\n')
          return { headers: section.subarray(0, at).toString(), content: section.subarray(at + 4) }
        }
        const metadata = JSON.parse(split(sections[0]!).content.toString() || '{}') as { contentType?: string; name?: string }
        const content = split(sections[1]!)
        data = content.content
        contentType = metadata.contentType ?? /content-type:\s*(.+)/i.exec(content.headers)?.[1]?.trim() ?? 'application/octet-stream'
        object ||= metadata.name ?? ''
      }
      const stored = { data: Buffer.from(data), contentType, generation: generation++ }
      objects.set(`${bucket}/${object}`, stored)
      return json(res, resource(bucket, object, stored))
    }

    await readBody(req)
    if (kind === 'list') {
      const prefix = query.get('prefix') ?? ''
      const items = [...objects.entries()]
        .filter(([key]) => key.startsWith(`${bucket}/${prefix}`))
        .sort(([a], [b]) => (a < b ? -1 : 1))
        .map(([key, stored]) => resource(bucket, key.slice(bucket.length + 1), stored))
      return json(res, { kind: 'storage#objects', items })
    }
    const stored = objects.get(`${bucket}/${object}`)
    if (!stored) return apiError(res, 404, `No such object: ${bucket}/${object}`)
    if (kind === 'delete') {
      objects.delete(`${bucket}/${object}`)
      res.writeHead(204)
      return res.end()
    }
    if (kind === 'download') {
      res.writeHead(200, { 'content-type': stored.contentType, 'content-length': stored.data.length, 'x-goog-generation': stored.generation })
      return res.end(stored.data)
    }
    return json(res, resource(bucket, object, stored))
  }

  const server = createServer((req, res) => {
    handle(req, res).catch((err: unknown) => {
      if (!res.headersSent) apiError(res, 500, `mock GCS failed: ${err instanceof Error ? err.message : String(err)}`)
      else res.destroy()
    })
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const { port } = server.address() as AddressInfo

  return {
    url: `http://127.0.0.1:${port}`,
    /** Every request, in order. */
    requests,
    /** How many requests of a kind were made, for one object or for all. */
    count: (kind: string, object?: string) => requests.filter((r) => r.kind === kind && (object === undefined || r.object === object)).length,
    /** Names of the complete objects in a bucket. */
    names: (bucket: string) =>
      [...objects.keys()]
        .filter((key) => key.startsWith(`${bucket}/`))
        .map((key) => key.slice(bucket.length + 1))
        .sort(),
    get: (bucket: string, name: string) => objects.get(`${bucket}/${name}`)?.data,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections()
        server.close(() => resolve())
      }),
  }
}
