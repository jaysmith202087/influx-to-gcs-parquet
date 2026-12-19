import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'
import { gzipSync } from 'node:zlib'

export interface Point {
  time: bigint
  tags: Record<string, string>
  fields: Record<string, number | bigint | string | boolean>
}

export interface MockMeasurement {
  /**
   * A field with one type, or with several (different types in different
   * shards). The type a point holds is the JS type of its value: number =
   * float, bigint = integer.
   */
  fieldTypes: Record<string, string | string[]>
  tagKeys: string[]
  points: Point[]
}

/** JSON.stringify that prints BigInt as a bare integer, like InfluxDB does. */
function stringify(value: unknown): string {
  if (typeof value === 'bigint') return value.toString()
  if (Array.isArray(value)) return `[${value.map(stringify).join(',')}]`
  if (value && typeof value === 'object') {
    return `{${Object.entries(value)
      .filter(([, v]) => v !== undefined)
      .map(([k, v]) => `${JSON.stringify(k)}:${stringify(v)}`)
      .join(',')}}`
  }
  return JSON.stringify(value)
}

const PRECEDENCE = ['float', 'integer', 'string', 'boolean']

/**
 * What InfluxDB returns when a stored value is read as a given type: floats
 * and integers are converted into each other, anything else is left out.
 */
function castValue(value: Point['fields'][string] | undefined, type: string): unknown {
  switch (type) {
    case 'float':
      return typeof value === 'number' ? value : typeof value === 'bigint' ? Number(value) : null
    case 'integer':
      if (typeof value === 'bigint') return value
      if (typeof value !== 'number') return null
      // Go's int64(float): truncates; out of range gives the smallest int64 on x86.
      return Math.abs(value) < 2 ** 63 ? BigInt(Math.trunc(value)) : -(2n ** 63n)
    case 'string':
      return typeof value === 'string' ? value : null
    case 'boolean':
      return typeof value === 'boolean' ? value : null
    default:
      return null
  }
}

/** Something going wrong with one request, for testing retries and timeouts. */
export type Fault =
  /** Answer with an HTTP error. */
  | { status: number; body?: string; headers?: Record<string, string> }
  /** Close the connection without answering. */
  | { drop: true }
  /** Send this many bytes of the answer, then cut the connection. */
  | { cutAfterBytes: number }
  /** Send only the first lines of the answer and end it normally, as a proxy that lost its upstream would. */
  | { endAfterLines: number }
  /** Wait this long before answering. */
  | { delayMs: number }
  /** Send this many bytes, then go silent with the connection open. */
  | { stallAfterBytes: number }
  /** Answer 200 with an InfluxDB error message. */
  | { error: string }

/**
 * A tiny stand-in for the InfluxDB 1.x /query endpoint. It understands only
 * the statements this package sends, and answers in the same chunked JSON
 * shape as the real server.
 */
export async function startMockInflux(
  measurements: Record<string, MockMeasurement>,
  auth?: string,
  options: {
    denyShowDatabases?: boolean
    retentionPolicies?: string[]
    denyShowRetentionPolicies?: boolean
    /** Called for every request with the statement and how often it was asked before; return a fault to inject it. */
    fault?: (q: string, seenBefore: number) => Fault | undefined
    /** Compress answers when the client accepts gzip, as the real server does. */
    gzip?: boolean
  } = {},
) {
  const queries: string[] = []
  const seen = new Map<string, number>()
  const methods: string[] = []
  const server: Server = createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://x')
    let q = url.searchParams.get('q') ?? ''
    if (req.method === 'POST') {
      const parts: Buffer[] = []
      for await (const part of req) parts.push(part as Buffer)
      q = new URLSearchParams(Buffer.concat(parts).toString()).get('q') ?? q
    }
    queries.push(q)
    methods.push(req.method ?? '')
    const before = seen.get(q) ?? 0
    seen.set(q, before + 1)
    const fault = options.fault?.(q, before)
    if (fault && 'drop' in fault) {
      req.socket.destroy()
      return
    }
    if (fault && 'status' in fault) {
      res.writeHead(fault.status, { 'content-type': 'application/json', ...fault.headers })
      res.end(fault.body ?? '')
      return
    }
    if (fault && 'delayMs' in fault) await new Promise((resolve) => setTimeout(resolve, fault.delayMs))
    if (auth && req.headers.authorization !== auth) {
      res.writeHead(401, { 'content-type': 'application/json' })
      res.end('{"error":"authorization failed"}')
      return
    }
    const chunkSize = Number(url.searchParams.get('chunk_size') ?? 10000)
    const lines: string[] = []
    // Like the real server, every piece of an answer except the last says
    // "partial": true, on the result and (when the same series goes on in
    // the next piece) on the series.
    const pieces: (unknown[] | undefined)[] = []
    const emit = (series: unknown[] | undefined) => pieces.push(series)
    const finishPieces = () => {
      pieces.forEach((series, i) =>
        lines.push(stringify({ results: [{ statement_id: 0, series, partial: i < pieces.length - 1 ? true : undefined }] }) + '\n'),
      )
    }
    const name = /FROM (?:"[^"]*"\.)?"((?:[^"\\]|\\.)*)"/.exec(q)?.[1]?.replace(/\\(.)/g, (_, c: string) => (c === 'n' ? '\n' : c))
    const m = name === undefined ? undefined : measurements[name]

    if (q === 'SHOW DATABASES') {
      if (options.denyShowDatabases) lines.push('{"results":[{"statement_id":0,"error":"not authorized"}]}\n')
      else emit([{ name: 'databases', columns: ['name'], values: [['_internal'], ['db']] }])
    } else if (q.startsWith('SHOW RETENTION POLICIES ON ')) {
      if (options.denyShowRetentionPolicies) lines.push('{"results":[{"statement_id":0,"error":"not authorized"}]}\n')
      else {
        const policies = options.retentionPolicies ?? ['autogen']
        emit([
          {
            columns: ['name', 'duration', 'shardGroupDuration', 'replicaN', 'default'],
            values: policies.map((rp, i) => [rp, '0s', '168h0m0s', 1, i === 0]),
          },
        ])
      }
    } else if (q === 'SHOW MEASUREMENTS') {
      emit([{ name: 'measurements', columns: ['name'], values: Object.keys(measurements).map((n) => [n]) }])
    } else if (q.startsWith('SHOW FIELD KEYS')) {
      // One row per type, like the real server.
      emit(m && [{ name, columns: ['fieldKey', 'fieldType'], values: Object.entries(m.fieldTypes).flatMap(([k, t]) => [t].flat().map((type) => [k, type])) }])
    } else if (q.startsWith('SHOW TAG KEYS')) {
      emit(m && m.tagKeys.length ? [{ name, columns: ['tagKey'], values: m.tagKeys.map((k) => [k]) }] : undefined)
    } else if (q.startsWith('SELECT') && m) {
      // What is selected: `*` (every field, as the type InfluxDB prefers) or
      // a list of "field"::type.
      const list = q.slice('SELECT '.length, q.indexOf(' FROM '))
      const selected: { field: string; type: string }[] = []
      const fieldNames: string[] = []
      if (list === '*') {
        for (const field of Object.keys(m.fieldTypes).sort()) {
          const types = [m.fieldTypes[field]!].flat()
          selected.push({ field, type: PRECEDENCE.find((t) => types.includes(t))! })
          fieldNames.push(field)
        }
      } else {
        const item = /"((?:[^"\\]|\\.)*)"::(float|integer|string|boolean)(?:, |$)/y
        let match: RegExpExecArray | null
        let end = 0
        while ((match = item.exec(list))) {
          const field = match[1]!.replace(/\\(.)/g, (_, c: string) => (c === 'n' ? '\n' : c))
          // A field asked for twice gets a numbered name, as on the real server.
          const seen = selected.filter((s) => s.field === field).length
          selected.push({ field, type: match[2]! })
          fieldNames.push(seen ? `${field}_${seen}` : field)
          end = item.lastIndex
        }
        if (end !== list.length) throw new Error(`mock InfluxDB cannot parse: ${list}`)
      }
      const fields = fieldNames
      const read = (p: Point) => selected.map((s) => castValue(p.fields[s.field], s.type))
      const visible = (p: Point) => read(p).some((v) => v !== null)
      const limit = /ORDER BY time (ASC|DESC) LIMIT 1/.exec(q)
      if (limit) {
        const sorted = m.points.filter(visible).sort((a, b) => (a.time < b.time ? -1 : 1))
        const p = limit[1] === 'ASC' ? sorted[0] : sorted.at(-1)
        emit(p && [{ name, columns: ['time', ...fields], values: [[p.time, ...read(p)]] }])
      } else {
        const range = /time >= (-?\d+) AND time < (-?\d+)/.exec(q)!
        const lo = BigInt(range[1]!)
        const hi = BigInt(range[2]!)
        const groups = new Map<string, Point[]>()
        for (const p of m.points) {
          // A point with nothing to show in the selected columns is left out.
          if (p.time < lo || p.time >= hi || !visible(p)) continue
          const key = JSON.stringify(m.tagKeys.map((k) => p.tags[k] ?? ''))
          const group = groups.get(key)
          if (group) group.push(p)
          else groups.set(key, [p])
        }
        if (groups.size === 0) emit(undefined)
        for (const points of groups.values()) {
          points.sort((a, b) => (a.time < b.time ? -1 : 1))
          const tags = Object.fromEntries(m.tagKeys.map((k) => [k, points[0]!.tags[k] ?? '']))
          for (let i = 0; i < points.length; i += chunkSize) {
            const values = points.slice(i, i + chunkSize).map((p) => [p.time, ...read(p)])
            const partial = i + chunkSize < points.length ? true : undefined
            emit([{ name, tags: m.tagKeys.length ? tags : undefined, columns: ['time', ...fields], values, partial }])
          }
        }
      }
    } else {
      lines.push('{"results":[{"statement_id":0,"error":"unsupported query"}]}\n')
    }

    finishPieces()
    if (fault && 'error' in fault) lines.splice(0, lines.length, stringify({ results: [{ statement_id: 0, error: fault.error }] }) + '\n')
    if (fault && 'endAfterLines' in fault) lines.length = Math.min(lines.length, fault.endAfterLines)

    const gzip = options.gzip === true && /\bgzip\b/.test(String(req.headers['accept-encoding'] ?? ''))
    res.writeHead(200, { 'content-type': 'application/json', 'transfer-encoding': 'chunked', ...(gzip ? { 'content-encoding': 'gzip' } : {}) })
    // Cut the body at awkward places so lines and UTF-8 characters straddle
    // network chunks, the way they do on a real connection.
    let body: Buffer = Buffer.from(lines.join(''))
    if (gzip) body = gzipSync(body)
    const cut = fault && 'cutAfterBytes' in fault ? fault.cutAfterBytes : fault && 'stallAfterBytes' in fault ? fault.stallAfterBytes : undefined
    if (cut !== undefined) body = body.subarray(0, cut)
    for (let i = 0; i < body.length; i += 777) res.write(body.subarray(i, i + 777))
    if (fault && 'cutAfterBytes' in fault) {
      // Let the bytes leave before the connection is cut.
      setTimeout(() => req.socket.destroy(), 20)
      return
    }
    if (fault && 'stallAfterBytes' in fault) return
    res.end()
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const { port } = server.address() as AddressInfo
  return {
    url: `http://127.0.0.1:${port}`,
    queries,
    methods,
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve())
        server.closeAllConnections()
      }),
  }
}
