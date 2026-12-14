import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'

export interface Point {
  time: bigint
  tags: Record<string, string>
  fields: Record<string, number | bigint | string | boolean>
}

export interface MockMeasurement {
  fieldTypes: Record<string, string>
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

/**
 * A tiny stand-in for the InfluxDB 1.x /query endpoint. It understands only
 * the statements this package sends, and answers in the same chunked JSON
 * shape as the real server.
 */
export async function startMockInflux(
  measurements: Record<string, MockMeasurement>,
  auth?: string,
  options: { denyShowDatabases?: boolean; retentionPolicies?: string[]; denyShowRetentionPolicies?: boolean } = {},
) {
  const queries: string[] = []
  const server: Server = createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://x')
    const q = url.searchParams.get('q') ?? ''
    queries.push(q)
    if (auth && req.headers.authorization !== auth) {
      res.writeHead(401, { 'content-type': 'application/json' })
      res.end('{"error":"authorization failed"}')
      return
    }
    const chunkSize = Number(url.searchParams.get('chunk_size') ?? 10000)
    const lines: string[] = []
    const emit = (series: unknown[] | undefined) =>
      lines.push(stringify({ results: [{ statement_id: 0, series }] }) + '\n')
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
      emit(m && [{ name, columns: ['fieldKey', 'fieldType'], values: Object.entries(m.fieldTypes) }])
    } else if (q.startsWith('SHOW TAG KEYS')) {
      emit(m && m.tagKeys.length ? [{ name, columns: ['tagKey'], values: m.tagKeys.map((k) => [k]) }] : undefined)
    } else if (q.startsWith('SELECT') && m) {
      const fields = Object.keys(m.fieldTypes).sort()
      const limit = /ORDER BY time (ASC|DESC) LIMIT 1/.exec(q)
      if (limit) {
        const sorted = [...m.points].sort((a, b) => (a.time < b.time ? -1 : 1))
        const p = limit[1] === 'ASC' ? sorted[0] : sorted.at(-1)
        emit(p && [{ name, columns: ['time', ...fields], values: [[p.time, ...fields.map((f) => p.fields[f] ?? null)]] }])
      } else {
        const range = /time >= (-?\d+) AND time < (-?\d+)/.exec(q)!
        const lo = BigInt(range[1]!)
        const hi = BigInt(range[2]!)
        const groups = new Map<string, Point[]>()
        for (const p of m.points) {
          if (p.time < lo || p.time >= hi) continue
          const key = JSON.stringify(m.tagKeys.map((k) => p.tags[k] ?? ''))
          groups.set(key, [...(groups.get(key) ?? []), p])
        }
        if (groups.size === 0) emit(undefined)
        for (const points of groups.values()) {
          points.sort((a, b) => (a.time < b.time ? -1 : 1))
          const tags = Object.fromEntries(m.tagKeys.map((k) => [k, points[0]!.tags[k] ?? '']))
          for (let i = 0; i < points.length; i += chunkSize) {
            const values = points.slice(i, i + chunkSize).map((p) => [p.time, ...fields.map((f) => p.fields[f] ?? null)])
            emit([{ name, tags: m.tagKeys.length ? tags : undefined, columns: ['time', ...fields], values, partial: true }])
          }
        }
      }
    } else {
      lines.push('{"results":[{"statement_id":0,"error":"unsupported query"}]}\n')
    }

    res.writeHead(200, { 'content-type': 'application/json', 'transfer-encoding': 'chunked' })
    // Cut the body at awkward places so lines and UTF-8 characters straddle
    // network chunks, the way they do on a real connection.
    const body = Buffer.from(lines.join(''))
    for (let i = 0; i < body.length; i += 777) res.write(body.subarray(i, i + 777))
    res.end()
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const { port } = server.address() as AddressInfo
  return {
    url: `http://127.0.0.1:${port}`,
    queries,
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  }
}
