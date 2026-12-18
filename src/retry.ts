/**
 * Retries with exponential backoff, and the rules for which failures are
 * worth trying again.
 */

export interface RetryOptions {
  /** How many times a failed step is tried again. 0 turns retries off. Default 5. */
  retries?: number
  /** Wait before the first retry, in milliseconds. Doubles each time. Default 500. */
  minDelayMs?: number
  /** Longest wait between two tries, in milliseconds. Default 30000. */
  maxDelayMs?: number
  /** Called before each wait. */
  onRetry?: (info: RetryInfo) => void
}

export interface RetryInfo {
  /** What is being tried again, in words. */
  operation: string
  /** The try that just failed, counting from 1. */
  attempt: number
  /** The most tries this step gets (retries + 1). */
  maxAttempts: number
  /** How long the wait before the next try is, in milliseconds. */
  delayMs: number
  error: Error
}

export const DEFAULT_RETRIES = 5
export const DEFAULT_MIN_DELAY_MS = 500
export const DEFAULT_MAX_DELAY_MS = 30_000
/** Default for how long InfluxDB or an upload may make no progress: 5 minutes. */
export const DEFAULT_TIMEOUT_MS = 300_000

/** Check retry settings once, up front, so a typo does not surface hours into a run. */
export function validateRetryOptions(options: RetryOptions | undefined): void {
  if (!options) return
  const whole = (value: number | undefined, name: string, min: number) => {
    if (value !== undefined && (!Number.isInteger(value) || value < min)) {
      throw new Error(`retry.${name} must be a whole number of at least ${min}`)
    }
  }
  whole(options.retries, 'retries', 0)
  whole(options.minDelayMs, 'minDelayMs', 0)
  whole(options.maxDelayMs, 'maxDelayMs', 0)
}

export function validateTimeout(timeoutMs: number | undefined): void {
  if (timeoutMs !== undefined && (!Number.isFinite(timeoutMs) || timeoutMs <= 0)) {
    throw new Error('timeoutMs must be a number greater than zero')
  }
}

/** Network failures that are usually gone a moment later. */
const TRANSIENT_CODES = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ECONNABORTED',
  'ETIMEDOUT',
  'EPIPE',
  'EAI_AGAIN',
  'ENOTFOUND',
  'ENETUNREACH',
  'ENETDOWN',
  'EHOSTUNREACH',
  'EHOSTDOWN',
  'ESOCKETTIMEDOUT',
  'UND_ERR_SOCKET',
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_BODY_TIMEOUT',
  'ERR_STREAM_PREMATURE_CLOSE',
])

const CODE_WORDS: Record<string, string> = {
  ECONNRESET: 'the connection was reset',
  ECONNREFUSED: 'connection refused',
  ECONNABORTED: 'the connection was aborted',
  ETIMEDOUT: 'the connection timed out',
  EPIPE: 'the connection was closed',
  EAI_AGAIN: 'the host name could not be looked up',
  ENOTFOUND: 'host name not found',
  ENETUNREACH: 'the network is unreachable',
  EHOSTUNREACH: 'the host is unreachable',
  UND_ERR_SOCKET: 'the connection was closed',
  UND_ERR_CONNECT_TIMEOUT: 'connecting took too long',
  UND_ERR_HEADERS_TIMEOUT: 'the server did not answer in time',
  UND_ERR_BODY_TIMEOUT: 'the server stopped sending',
  ERR_STREAM_PREMATURE_CLOSE: 'the connection closed early',
  CERT_HAS_EXPIRED: 'the TLS certificate has expired',
  DEPTH_ZERO_SELF_SIGNED_CERT: 'the TLS certificate is self-signed',
  SELF_SIGNED_CERT_IN_CHAIN: 'the TLS certificate chain has a self-signed certificate',
  UNABLE_TO_VERIFY_LEAF_SIGNATURE: 'the TLS certificate could not be verified',
  ERR_TLS_CERT_ALTNAME_INVALID: 'the TLS certificate is for a different host name',
}

/** HTTP answers that are worth another try. */
export function isRetryableStatus(status: number): boolean {
  return status === 408 || status === 429 || (status >= 500 && status !== 501 && status !== 505)
}

/**
 * The network error code behind an error, looking through `cause` (fetch
 * wraps the real reason) and through grouped errors (one per address tried).
 */
export function networkCode(err: unknown): string | undefined {
  let current: unknown = err
  for (let depth = 0; depth < 6 && current && typeof current === 'object'; depth++) {
    const { code, errors, cause } = current as { code?: unknown; errors?: unknown; cause?: unknown }
    if (typeof code === 'string' && /^[A-Z][A-Z0-9_]+$/.test(code)) return code
    if (Array.isArray(errors)) {
      for (const inner of errors) {
        const found = networkCode(inner)
        if (found) return found
      }
    }
    current = cause
  }
  return undefined
}

/** A short plain description of a network failure, for error messages. */
export function describeNetworkError(err: unknown): string {
  const code = networkCode(err)
  if (code) return CODE_WORDS[code] ? `${CODE_WORDS[code]} (${code})` : code
  const inner = (err as { cause?: { message?: string } } | undefined)?.cause?.message
  const message = err instanceof Error ? err.message : String(err)
  return inner && inner !== message ? `${message}: ${inner}` : message
}

/** The HTTP status an error carries, if any (Google's client libraries put it in several places). */
export function httpStatus(err: unknown): number | undefined {
  if (!err || typeof err !== 'object') return undefined
  const { status, code, response } = err as { status?: unknown; code?: unknown; response?: { status?: unknown } }
  for (const value of [status, code, response?.status]) {
    if (typeof value === 'number' && value >= 100 && value <= 599) return value
  }
  return undefined
}

export function isAbort(err: unknown): boolean {
  return err instanceof Error && err.name === 'AbortError'
}

/**
 * Whether trying again can help. An error can say so itself with a boolean
 * `retryable` (InfluxError and DestinationError do); otherwise HTTP 408,
 * 429 and 5xx answers and dropped or refused connections count. A cancelled
 * request never does.
 */
export function isRetryable(err: unknown): boolean {
  if (!err || typeof err !== 'object' || isAbort(err)) return false
  const flag = (err as { retryable?: unknown }).retryable
  if (typeof flag === 'boolean') return flag
  const status = httpStatus(err)
  if (status !== undefined) return isRetryableStatus(status)
  const code = networkCode(err)
  return code !== undefined && TRANSIENT_CODES.has(code)
}

/** Wait, or stop waiting (and throw) as soon as the signal is aborted. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    const abortError = () => (signal?.reason instanceof Error ? signal.reason : new DOMException('This operation was aborted', 'AbortError'))
    if (signal?.aborted) return reject(abortError())
    const onAbort = () => {
      clearTimeout(timer)
      reject(abortError())
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

/**
 * The wait before retry number `attempt` (1 = first retry): doubling from
 * minDelayMs up to maxDelayMs, then a random point in the upper half of
 * that, so many exporters started together do not all come back at once.
 * `random` is in [0, 1).
 */
export function backoffDelay(attempt: number, options: RetryOptions = {}, random = Math.random()): number {
  const min = options.minDelayMs ?? DEFAULT_MIN_DELAY_MS
  const max = Math.max(min, options.maxDelayMs ?? DEFAULT_MAX_DELAY_MS)
  const ceiling = Math.min(max, min * 2 ** Math.min(attempt - 1, 30))
  return Math.round(ceiling / 2 + (ceiling / 2) * random)
}

/**
 * Run `fn`, and run it again after a wait when it fails in a way that
 * `isRetryable` accepts. The last error is thrown as it is, with the number
 * of tries added to its message.
 */
export async function withRetry<T>(
  operation: string,
  fn: (attempt: number) => Promise<T>,
  options: RetryOptions = {},
  signal?: AbortSignal,
): Promise<T> {
  const maxAttempts = (options.retries ?? DEFAULT_RETRIES) + 1
  for (let attempt = 1; ; attempt++) {
    try {
      return await fn(attempt)
    } catch (err) {
      if (signal?.aborted || !isRetryable(err)) throw err
      const error = err as Error
      if (attempt >= maxAttempts) {
        if (maxAttempts > 1) {
          try {
            error.message += ` (gave up after ${maxAttempts} tries)`
          } catch {
            // a frozen error keeps its message
          }
        }
        throw error
      }
      let delayMs = backoffDelay(attempt, options)
      // A server that says when to come back (Retry-After) is taken at its
      // word, up to the longest wait allowed.
      const asked = (error as { retryAfterMs?: unknown }).retryAfterMs
      if (typeof asked === 'number' && asked > delayMs) {
        delayMs = Math.min(asked, Math.max(delayMs, options.maxDelayMs ?? DEFAULT_MAX_DELAY_MS))
      }
      options.onRetry?.({ operation, attempt, maxAttempts, delayMs, error })
      await sleep(delayMs, signal)
    }
  }
}
