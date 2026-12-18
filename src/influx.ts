/**
 * Minimal streaming client for the InfluxDB 1.x HTTP API (InfluxQL).
 * Uses chunked responses so results of any size are read with bounded memory.
 */

import {
  DEFAULT_TIMEOUT_MS,
  describeNetworkError,
  isAbort,
  isRetryable,
  isRetryableStatus,
  withRetry,
  type RetryOptions,
} from './retry.js'

export type InfluxFieldType = 'float' | 'integer' | 'string' | 'boolean'

export interface InfluxConnection {
  /**
   * Base URL, e.g. http://localhost:8086. A user name and password in the
   * URL (http://user:pass@host:8086) are used when `username` is not set.
   */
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
  /**
   * How long InfluxDB may stay silent, in milliseconds: before it starts to
   * answer, and between two pieces of an answer. Default 300000 (5 minutes).
   * Time the reader spends on its own work does not count. Node's HTTP
   * client gives up after 5 minutes of silence by itself, so larger values
   * change nothing.
   */
  timeoutMs?: number
  /**
   * Retries for the small queries (`queryAll` and everything built on it).
   * `querySeries` and `selectWindow` are streams and are not retried here:
   * the caller has to start the stream again (`exportToParquet` does).
   */
  retry?: RetryOptions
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

/**
 * What went wrong: `network` = no usable connection, `timeout` = InfluxDB
 * stayed silent too long, `http` = an HTTP error status, `query` = InfluxDB
 * answered with an error message, `protocol` = the answer was cut short or
 * was not what an InfluxDB 1.x server sends.
 */
export type InfluxErrorKind = 'network' | 'timeout' | 'http' | 'query' | 'protocol'

export class InfluxError extends Error {
  readonly kind: InfluxErrorKind
  /** Whether the same request may work a moment later. */
  readonly retryable: boolean
  /** How long the server asked us to wait (Retry-After), in milliseconds. */
  readonly retryAfterMs?: number

  constructor(
    message: string,
    readonly status?: number,
    details: { kind?: InfluxErrorKind; retryable?: boolean; retryAfterMs?: number; cause?: unknown } = {},
  ) {
    super(message, details.cause === undefined ? undefined : { cause: details.cause })
    this.name = 'InfluxError'
    this.kind = details.kind ?? (status === undefined ? 'query' : 'http')
    this.retryable = details.retryable ?? (status !== undefined && isRetryableStatus(status))
    if (details.retryAfterMs !== undefined) this.retryAfterMs = details.retryAfterMs
  }
}

/** A statement shortened for error messages and logs. */
function brief(q: string): string {
  return q.length > 120 ? `${q.slice(0, 120)}…` : q
}

/** Error messages InfluxDB puts in an answer that go away by themselves. */
const TRANSIENT_QUERY_ERRORS = /max-concurrent-queries limit exceeded|query interrupted|engine is closed|shard is disabled|server is shutting down/i

/** Turn an error message from an InfluxDB answer into an InfluxError, with advice where there is some. */
function queryError(message: string): InfluxError {
  if (/query-timeout limit exceeded/i.test(message)) {
    return new InfluxError(
      `InfluxDB stopped the query: ${message}. Raise query-timeout in the [coordinator] section of influxdb.conf, or export smaller windows (--window).`,
    )
  }
  if (/max-select-(point|series|buckets) limit exceeded/i.test(message)) {
    return new InfluxError(
      `InfluxDB refused the query: ${message}. Raise that limit in the [coordinator] section of influxdb.conf, or export smaller windows (--window).`,
    )
  }
  return new InfluxError(message, undefined, { retryable: TRANSIENT_QUERY_ERRORS.test(message) })
}

function retryAfterMs(res: Response): number | undefined {
  const value = res.headers.get('retry-after')
  if (!value) return undefined
  const seconds = Number(value)
  if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000)
  const date = Date.parse(value)
  return Number.isNaN(date) ? undefined : Math.max(0, date - Date.now())
}

/**
 * Cancels one request when InfluxDB stays silent for too long. The clock
 * only runs while we are waiting for the server (`waiting()` … `idle()`).
 */
class Watchdog {
  private readonly controller = new AbortController()
  private timer: ReturnType<typeof setTimeout> | undefined
  readonly signal: AbortSignal
  /** Set when the time ran out: what we were waiting for. */
  timedOut: string | undefined

  constructor(
    readonly timeoutMs: number,
    outer: AbortSignal | undefined,
  ) {
    this.signal = outer ? AbortSignal.any([outer, this.controller.signal]) : this.controller.signal
  }

  waiting(what: string): void {
    this.idle()
    this.timer = setTimeout(() => {
      this.timedOut = what
      this.controller.abort()
    }, this.timeoutMs)
  }

  idle(): void {
    clearTimeout(this.timer)
  }

  /** Stop the clock and drop the connection if it is still open. */
  release(): void {
    this.idle()
    this.controller.abort()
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

/**
 * The server answered, and the answer was "no" (not allowed, not supported).
 * A server that could not be reached is a different matter and is not
 * swallowed.
 */
function refused(err: unknown): boolean {
  return err instanceof InfluxError && !err.retryable && (err.kind === 'query' || err.kind === 'http')
}

export class InfluxClient {
  constructor(readonly conn: InfluxConnection) {}

  /**
   * The configured URL taken apart: the address without credentials or
   * query string (also what messages show), and a user name and password
   * written into the URL (http://user:pass@host), which fetch refuses to
   * send and which must never end up in an error message.
   */
  private target(): { base: string; username?: string; password?: string } {
    let url: URL
    try {
      url = new URL(this.conn.url)
    } catch {
      // The text is not echoed: it may hold a password.
      throw new InfluxError('the InfluxDB URL is not a valid URL; it should look like http://localhost:8086', undefined, { kind: 'network' })
    }
    if (url.protocol !== 'http:' && url.protocol !== 'https:') {
      throw new InfluxError(`the InfluxDB URL must start with http:// or https://, not ${url.protocol}//`, undefined, { kind: 'network' })
    }
    const base = `${url.origin}${url.pathname.replace(/\/+$/, '')}`
    if (!url.username && !url.password) return { base }
    return { base, username: decodeURIComponent(url.username), password: decodeURIComponent(url.password) }
  }

  /** The server address for messages. */
  private where(): string {
    try {
      return this.target().base
    } catch {
      return 'the configured URL'
    }
  }

  /** Turn whatever a failed request threw into an InfluxError that says what happened. */
  private failure(err: unknown, watchdog: Watchdog, q: string): unknown {
    if (err instanceof InfluxError) return err
    if (watchdog.timedOut) {
      const seconds = Math.round(watchdog.timeoutMs / 100) / 10
      return new InfluxError(
        `InfluxDB at ${this.where()} sent nothing for ${seconds} s while ${watchdog.timedOut} (${brief(q)}). ` +
          'The server may be overloaded or the query too large; try a smaller --window or a longer --timeout.',
        undefined,
        { kind: 'timeout', retryable: true, cause: err },
      )
    }
    // Cancelled by the caller: pass it on untouched, it is not a failure.
    if (this.conn.signal?.aborted || isAbort(err)) return err
    return new InfluxError(`cannot reach InfluxDB at ${this.where()}: ${describeNetworkError(err)}`, undefined, {
      kind: 'network',
      // Dropped and refused connections are retried; a bad certificate or a
      // malformed URL is not going to get better.
      retryable: isRetryable(err) || (err instanceof TypeError && err.message === 'terminated'),
      cause: err,
    })
  }

  private async request(q: string, chunked: boolean, watchdog: Watchdog): Promise<Response> {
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
    const target = this.target()
    const headers: Record<string, string> = { accept: 'application/json', ...conn.headers }
    // `username` wins over credentials written into the URL.
    const username = conn.username ?? target.username
    if (username !== undefined) {
      const password = conn.username !== undefined ? conn.password : target.password
      headers.authorization = `Basic ${Buffer.from(`${username}:${password ?? ''}`).toString('base64')}`
    }
    const url = `${target.base}/query?${params}`
    watchdog.waiting('waiting for an answer')
    const res = await fetch(url, {
      headers,
      signal: watchdog.signal,
      ...(post ? { method: 'POST', body: new URLSearchParams({ q }) } : {}),
    })
    if (!res.ok) {
      let detail = ''
      try {
        watchdog.waiting('reading an error answer')
        const body = await res.text()
        try {
          detail = (JSON.parse(body) as { error?: string }).error ?? body
        } catch {
          // Not JSON: most likely a proxy's error page. Keep it short.
          detail = body.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 200)
        }
      } catch (err) {
        if (watchdog.timedOut || conn.signal?.aborted) throw err
        // keep the status line only
      }
      detail ||= res.statusText
      const { status } = res
      let message = `InfluxDB HTTP ${status}: ${detail}`
      if (status === 401) message += '. Check the InfluxDB user name and password.'
      else if (status === 403) message += '. This InfluxDB user is not allowed to read the database.'
      else if (status === 404) message += `. There is no InfluxDB 1.x /query endpoint at ${this.where()}; check the URL.`
      throw new InfluxError(message, status, { retryAfterMs: retryAfterMs(res) })
    }
    return res
  }

  /**
   * Run a query and yield series blocks as they arrive.
   * A large series arrives as several blocks with the same name and tags.
   *
   * This is a stream and is not retried: when it fails part way (an
   * InfluxError with `retryable` set), the blocks already yielded have to be
   * thrown away and the query run again.
   */
  async *querySeries(q: string): AsyncGenerator<InfluxSeries> {
    const watchdog = new Watchdog(this.conn.timeoutMs ?? DEFAULT_TIMEOUT_MS, this.conn.signal)
    try {
      const res = await this.request(q, true, watchdog)
      if (!res.body) return
      const decoder = new TextDecoder()
      let pending = ''
      // InfluxDB marks every piece of a chunked answer that has more coming
      // with "partial": true. An answer that ends on such a piece was cut off.
      let moreExpected = false
      const handle = function* (line: string, last: boolean): Generator<InfluxSeries> {
        if (!line.trim()) return
        let doc: {
          error?: string
          results?: { error?: string; partial?: boolean; series?: (InfluxSeries & { partial?: boolean })[] }[]
        }
        try {
          doc = parseLossless(line) as typeof doc
        } catch (err) {
          if (last) {
            throw new InfluxError(`InfluxDB closed the connection in the middle of an answer (${brief(q)})`, undefined, {
              kind: 'protocol',
              retryable: true,
              cause: err,
            })
          }
          throw new InfluxError(`InfluxDB sent something that is not JSON: ${line.trim().slice(0, 100)}`, undefined, {
            kind: 'protocol',
            cause: err,
          })
        }
        if (doc.error) throw queryError(doc.error)
        for (const result of doc.results ?? []) {
          if (result.error) throw queryError(result.error)
          moreExpected = result.partial === true || result.series?.at(-1)?.partial === true
          for (const series of result.series ?? []) yield series
        }
      }
      const reader = res.body.getReader()
      try {
        for (;;) {
          watchdog.waiting('reading the answer')
          const { done, value } = await reader.read()
          watchdog.idle()
          if (done) break
          pending += decoder.decode(value, { stream: true })
          let newline: number
          while ((newline = pending.indexOf('\n')) >= 0) {
            const line = pending.slice(0, newline)
            pending = pending.slice(newline + 1)
            yield* handle(line, false)
          }
        }
      } finally {
        watchdog.idle()
        reader.cancel().catch(() => {})
      }
      pending += decoder.decode()
      yield* handle(pending, true)
      if (moreExpected) {
        throw new InfluxError(`InfluxDB closed the connection before the answer was complete (${brief(q)})`, undefined, {
          kind: 'protocol',
          retryable: true,
        })
      }
    } catch (err) {
      throw this.failure(err, watchdog, q)
    } finally {
      watchdog.release()
    }
  }

  /**
   * Run a small query and collect every series. Tried again after a
   * failure that may pass (see `InfluxConnection.retry`).
   */
  async queryAll(q: string): Promise<InfluxSeries[]> {
    return withRetry(
      `InfluxDB query ${brief(q)}`,
      async () => {
        const out: InfluxSeries[] = []
        for await (const series of this.querySeries(q)) out.push(series)
        return out
      },
      this.conn.retry,
      this.conn.signal,
    )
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
      if (refused(err)) return null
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
      if (refused(err)) return null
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
