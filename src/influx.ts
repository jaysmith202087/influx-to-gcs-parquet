/**
 * Minimal streaming client for the InfluxDB 1.x HTTP API (InfluxQL).
 * Uses chunked responses so results of any size are read with bounded memory.
 */

export type InfluxFieldType = 'float' | 'integer' | 'string' | 'boolean'

export interface InfluxConnection {
  /** Base URL, e.g. http://localhost:8086 */
  url: string
  database: string
  /** Retention policy. Omit to use the database default. */
  retentionPolicy?: string
  username?: string
  password?: string
  /** Extra headers sent with every request (e.g. a proxy auth header). */
  headers?: Record<string, string>
  /** Points per chunk requested from InfluxDB. Default 10000. */
  chunkSize?: number
  /** Abort signal applied to every request. */
  signal?: AbortSignal
}

/** One series block from an InfluxQL response. */
export interface InfluxSeries {
  name: string
  tags?: Record<string, string>
  columns: string[]
  values: unknown[][]
}

export interface FieldSchema {
  name: string
  /** The field's type. For a field with several types, the one InfluxDB prefers (float, integer, string, boolean). */
  type: InfluxFieldType
  /**
   * Only present when the field has different types in different shards:
   * every type InfluxDB reports for it, in InfluxDB's order of preference.
   */
  types?: InfluxFieldType[]
}

export interface MeasurementSchema {
  measurement: string
  tags: string[]
  fields: FieldSchema[]
}

export class InfluxError extends Error {
  constructor(message: string, readonly status?: number) {
    super(message)
    this.name = 'InfluxError'
  }
}

/**
 * Quote an InfluxQL identifier (measurement, tag key, field key, RP).
 * InfluxQL knows three escapes inside double quotes: \\ \" and \n. A raw
 * line break inside the quotes is a syntax error, so it is written as \n.
 */
export function quoteIdent(name: string): string {
  return '"' + name.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n') + '"'
}

/**
 * When one field has different types in different shards, a plain SELECT
 * returns the type that comes first in this list (integers are converted to
 * floats on the way; strings and booleans are left out).
 */
export const TYPE_PRECEDENCE: readonly InfluxFieldType[] = ['float', 'integer', 'string', 'boolean']

/** Queries longer than this are sent in a POST body instead of the URL. */
const MAX_URL_QUERY_LENGTH = 2000

/**
 * Parse JSON keeping integers beyond 2^53 exact (as BigInt). Nanosecond
 * timestamps and int64 fields both exceed what a JS number can hold.
 */
export function parseLossless(text: string): unknown {
  return JSON.parse(text, function (_key, value, context?: { source?: string }) {
    if (typeof value === 'number' && !Number.isSafeInteger(value)) {
      const source = context?.source
      if (source !== undefined && /^-?\d+$/.test(source)) return BigInt(source)
    }
    return value
  } as (this: unknown, key: string, value: unknown) => unknown)
}

export class InfluxClient {
  constructor(readonly conn: InfluxConnection) {}

  private async request(q: string, chunked: boolean): Promise<Response> {
    const { conn } = this
    // A SELECT that names every field can be far longer than proxies allow
    // in a URL, so long statements travel in the request body.
    const post = q.length > MAX_URL_QUERY_LENGTH
    const params = new URLSearchParams({ db: conn.database, epoch: 'ns' })
    if (!post) params.set('q', q)
    if (conn.retentionPolicy) params.set('rp', conn.retentionPolicy)
    if (chunked) {
      params.set('chunked', 'true')
      params.set('chunk_size', String(conn.chunkSize ?? 10000))
    }
    const headers: Record<string, string> = { accept: 'application/json', ...conn.headers }
    if (conn.username !== undefined) {
      const basic = Buffer.from(`${conn.username}:${conn.password ?? ''}`).toString('base64')
      headers.authorization = `Basic ${basic}`
    }
    const url = `${conn.url.replace(/\/+$/, '')}/query?${params}`
    const res = await fetch(url, {
      headers,
      signal: conn.signal,
      ...(post ? { method: 'POST', body: new URLSearchParams({ q }) } : {}),
    })
    if (!res.ok) {
      let detail = ''
      try {
        const body = await res.text()
        detail = (JSON.parse(body) as { error?: string }).error ?? body
      } catch {
        // keep the status line only
      }
      throw new InfluxError(`InfluxDB HTTP ${res.status}: ${detail || res.statusText}`, res.status)
    }
    return res
  }

  /**
   * Run a query and yield series blocks as they arrive.
   * A large series arrives as several blocks with the same name and tags.
   */
  async *querySeries(q: string): AsyncGenerator<InfluxSeries> {
    const res = await this.request(q, true)
    if (!res.body) return
    const decoder = new TextDecoder()
    let pending = ''
    const handle = function* (line: string): Generator<InfluxSeries> {
      if (!line.trim()) return
      const doc = parseLossless(line) as {
        error?: string
        results?: { error?: string; series?: InfluxSeries[] }[]
      }
      if (doc.error) throw new InfluxError(doc.error)
      for (const result of doc.results ?? []) {
        if (result.error) throw new InfluxError(result.error)
        for (const series of result.series ?? []) yield series
      }
    }
    for await (const chunk of res.body as unknown as AsyncIterable<Uint8Array>) {
      pending += decoder.decode(chunk, { stream: true })
      let newline: number
      while ((newline = pending.indexOf('\n')) >= 0) {
        const line = pending.slice(0, newline)
        pending = pending.slice(newline + 1)
        yield* handle(line)
      }
    }
    pending += decoder.decode()
    yield* handle(pending)
  }

  /** Run a small query and collect every series. */
  async queryAll(q: string): Promise<InfluxSeries[]> {
    const out: InfluxSeries[] = []
    for await (const series of this.querySeries(q)) out.push(series)
    return out
  }

  /**
   * Whether the database exists. InfluxDB answers queries against a missing
   * database with an empty result rather than an error, so a mistyped name
   * would otherwise look like a database with nothing in it.
   * Returns null when the server will not say (SHOW DATABASES refused).
   */
  async databaseExists(): Promise<boolean | null> {
    let series: InfluxSeries[]
    try {
      series = await this.queryAll('SHOW DATABASES')
    } catch (err) {
      if (err instanceof InfluxError) return null
      throw err
    }
    return series.some((s) => s.values.some((v) => v[0] === this.conn.database))
  }

  /**
   * Whether the retention policy exists in the database. InfluxDB answers
   * SHOW FIELD KEYS on a missing retention policy with an empty result, so a
   * mistyped name would otherwise look like a measurement without fields.
   * Returns null when the server will not say.
   */
  async retentionPolicyExists(name: string): Promise<boolean | null> {
    let series: InfluxSeries[]
    try {
      series = await this.queryAll(`SHOW RETENTION POLICIES ON ${quoteIdent(this.conn.database)}`)
    } catch (err) {
      if (err instanceof InfluxError) return null
      throw err
    }
    return series.some((s) => {
      const column = Math.max(0, s.columns.indexOf('name'))
      return s.values.some((v) => v[column] === name)
    })
  }

  async listMeasurements(): Promise<string[]> {
    const series = await this.queryAll('SHOW MEASUREMENTS')
    return series.flatMap((s) => s.values.map((v) => String(v[0])))
  }

  private from(measurement: string): string {
    const rp = this.conn.retentionPolicy
    return rp ? `${quoteIdent(rp)}.${quoteIdent(measurement)}` : quoteIdent(measurement)
  }

  async describeMeasurement(measurement: string): Promise<MeasurementSchema> {
    const from = this.from(measurement)
    const [fieldSeries, tagSeries] = await Promise.all([
      this.queryAll(`SHOW FIELD KEYS FROM ${from}`),
      this.queryAll(`SHOW TAG KEYS FROM ${from}`),
    ])
    // A field that has different types in different shards is listed once
    // per type.
    const fieldTypes = new Map<string, Set<InfluxFieldType>>()
    for (const s of fieldSeries) {
      for (const [name, type] of s.values as [string, InfluxFieldType][]) {
        if (!TYPE_PRECEDENCE.includes(type)) {
          throw new InfluxError(`field ${JSON.stringify(name)} of ${JSON.stringify(measurement)} has a type this package cannot export: ${String(type)}`)
        }
        let types = fieldTypes.get(name)
        if (!types) fieldTypes.set(name, (types = new Set()))
        types.add(type)
      }
    }
    const tags = [...new Set(tagSeries.flatMap((s) => s.values.map((v) => String(v[0]))))]
    return {
      measurement,
      tags,
      fields: [...fieldTypes].map(([name, found]): FieldSchema => {
        const types = TYPE_PRECEDENCE.filter((t) => found.has(t))
        return types.length > 1 ? { name, type: types[0]!, types } : { name, type: types[0]! }
      }),
    }
  }

  /**
   * Timestamp (ns) of the oldest or newest point, or null if there is none.
   * `select` is the field list to look at (see `planMeasurement`); the
   * default `*` does not see string or boolean values of a field that is
   * numeric in other shards.
   */
  async edgeTime(measurement: string, edge: 'first' | 'last', select = '*'): Promise<bigint | null> {
    const order = edge === 'first' ? 'ASC' : 'DESC'
    const series = await this.queryAll(`SELECT ${select} FROM ${this.from(measurement)} ORDER BY time ${order} LIMIT 1`)
    const value = series[0]?.values[0]?.[0]
    return value === undefined || value === null ? null : BigInt(value as number | bigint)
  }

  /**
   * Stream every point of a measurement in [startNs, endNs), all fields
   * together, grouped by series so tags arrive once per block.
   */
  selectWindow(measurement: string, startNs: bigint, endNs: bigint, select = '*'): AsyncGenerator<InfluxSeries> {
    return this.querySeries(
      `SELECT ${select} FROM ${this.from(measurement)} WHERE time >= ${startNs} AND time < ${endNs} GROUP BY *`,
    )
  }
}
