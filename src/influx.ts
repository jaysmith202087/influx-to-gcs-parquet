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

export interface MeasurementSchema {
  measurement: string
  tags: string[]
  fields: { name: string; type: InfluxFieldType }[]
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

// When InfluxDB reports one field with different types in different shards,
// SELECT returns the type highest in this order.
const TYPE_PRECEDENCE: InfluxFieldType[] = ['float', 'integer', 'string', 'boolean']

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
    const params = new URLSearchParams({ db: conn.database, q, epoch: 'ns' })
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
    const res = await fetch(url, { headers, signal: conn.signal })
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
    const fieldTypes = new Map<string, InfluxFieldType>()
    for (const s of fieldSeries) {
      for (const [name, type] of s.values as [string, InfluxFieldType][]) {
        const current = fieldTypes.get(name)
        if (current === undefined || TYPE_PRECEDENCE.indexOf(type) < TYPE_PRECEDENCE.indexOf(current)) {
          fieldTypes.set(name, type)
        }
      }
    }
    const tags = [...new Set(tagSeries.flatMap((s) => s.values.map((v) => String(v[0]))))]
    return {
      measurement,
      tags,
      fields: [...fieldTypes].map(([name, type]) => ({ name, type })),
    }
  }

  /** Timestamp (ns) of the oldest or newest point, or null if there is none. */
  async edgeTime(measurement: string, edge: 'first' | 'last'): Promise<bigint | null> {
    const order = edge === 'first' ? 'ASC' : 'DESC'
    const series = await this.queryAll(`SELECT * FROM ${this.from(measurement)} ORDER BY time ${order} LIMIT 1`)
    const value = series[0]?.values[0]?.[0]
    return value === undefined || value === null ? null : BigInt(value as number | bigint)
  }

  /**
   * Stream every point of a measurement in [startNs, endNs), all fields
   * together, grouped by series so tags arrive once per block.
   */
  selectWindow(measurement: string, startNs: bigint, endNs: bigint): AsyncGenerator<InfluxSeries> {
    return this.querySeries(
      `SELECT * FROM ${this.from(measurement)} WHERE time >= ${startNs} AND time < ${endNs} GROUP BY *`,
    )
  }
}
