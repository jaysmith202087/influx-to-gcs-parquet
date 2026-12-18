import { describe, expect, it } from 'vitest'
import { DestinationError, InfluxError, backoffDelay, isRetryable, withRetry, type RetryInfo } from '../src/index.js'
import { describeNetworkError, networkCode, sleep, validateRetryOptions } from '../src/retry.js'

const fast = { minDelayMs: 1, maxDelayMs: 4 }

/** What fetch throws when nothing listens on the port. */
function fetchFailed(code: string): Error {
  return new TypeError('fetch failed', { cause: Object.assign(new Error(`connect ${code} 127.0.0.1:1`), { code }) })
}

describe('backoffDelay', () => {
  it('doubles from the minimum up to the maximum, with the wait in the upper half', () => {
    const options = { minDelayMs: 500, maxDelayMs: 30_000 }
    expect([1, 2, 3, 4, 5, 6, 7, 8].map((n) => backoffDelay(n, options, 0.999999))).toEqual([500, 1000, 2000, 4000, 8000, 16000, 30000, 30000])
    expect([1, 2, 3, 7].map((n) => backoffDelay(n, options, 0))).toEqual([250, 500, 1000, 15000])
    for (let i = 0; i < 200; i++) {
      const d = backoffDelay(3, options)
      expect(d).toBeGreaterThanOrEqual(1000)
      expect(d).toBeLessThanOrEqual(2000)
    }
  })

  it('stays finite for very many tries and copes with a maximum below the minimum', () => {
    expect(backoffDelay(5000, { minDelayMs: 500, maxDelayMs: 30_000 }, 0.999999)).toBe(30_000)
    expect(backoffDelay(3, { minDelayMs: 100, maxDelayMs: 10 }, 0.999999)).toBe(100)
  })
})

describe('isRetryable', () => {
  it('retries dropped and refused connections, also when fetch wraps them', () => {
    for (const code of ['ECONNRESET', 'ECONNREFUSED', 'ETIMEDOUT', 'EPIPE', 'EAI_AGAIN', 'UND_ERR_SOCKET']) {
      expect(isRetryable(fetchFailed(code)), code).toBe(true)
      expect(isRetryable(Object.assign(new Error('x'), { code })), code).toBe(true)
    }
    // Node tries every address of a host and reports the failures as a group.
    const group = new TypeError('fetch failed', { cause: new AggregateError([Object.assign(new Error('a'), { code: 'ECONNREFUSED' })]) })
    expect(networkCode(group)).toBe('ECONNREFUSED')
    expect(isRetryable(group)).toBe(true)
  })

  it('retries 408, 429 and 5xx answers wherever the status is kept', () => {
    for (const status of [408, 429, 500, 502, 503, 504]) {
      expect(isRetryable({ status }), String(status)).toBe(true)
      expect(isRetryable({ code: status }), String(status)).toBe(true)
      expect(isRetryable({ response: { status } }), String(status)).toBe(true)
      expect(isRetryable(new InfluxError('x', status)), String(status)).toBe(true)
    }
  })

  it('does not retry what will not get better', () => {
    for (const status of [400, 401, 403, 404, 412, 501]) expect(isRetryable({ status }), String(status)).toBe(false)
    expect(isRetryable(new Error('boom'))).toBe(false)
    expect(isRetryable(Object.assign(new Error('disk full'), { code: 'ENOSPC' }))).toBe(false)
    expect(isRetryable(fetchFailed('CERT_HAS_EXPIRED'))).toBe(false)
    expect(isRetryable(new InfluxError('syntax error'))).toBe(false)
    expect(isRetryable(new DOMException('aborted', 'AbortError'))).toBe(false)
    expect(isRetryable(undefined)).toBe(false)
    expect(isRetryable('ECONNRESET')).toBe(false)
  })

  it('lets an error decide for itself', () => {
    expect(isRetryable(new DestinationError('stalled', { retryable: true }))).toBe(true)
    expect(isRetryable(new DestinationError('server said 503, but no', { status: 503 }))).toBe(false)
    expect(isRetryable(new InfluxError('busy', undefined, { retryable: true }))).toBe(true)
  })
})

describe('describeNetworkError', () => {
  it('says what happened in words and keeps the code', () => {
    expect(describeNetworkError(fetchFailed('ECONNREFUSED'))).toBe('connection refused (ECONNREFUSED)')
    expect(describeNetworkError(fetchFailed('ENOTFOUND'))).toBe('host name not found (ENOTFOUND)')
    expect(describeNetworkError(fetchFailed('E_SOMETHING_NEW'))).toBe('E_SOMETHING_NEW')
    expect(describeNetworkError(new TypeError('fetch failed', { cause: new Error('bad port') }))).toBe('fetch failed: bad port')
  })
})

describe('withRetry', () => {
  it('returns the first success and reports each failed try', async () => {
    const seen: RetryInfo[] = []
    let calls = 0
    const value = await withRetry(
      'step',
      async (attempt) => {
        calls++
        if (attempt < 3) throw new InfluxError('busy', 503)
        return 'ok'
      },
      { ...fast, retries: 4, onRetry: (info) => seen.push(info) },
    )
    expect(value).toBe('ok')
    expect(calls).toBe(3)
    expect(seen.map((s) => [s.operation, s.attempt, s.maxAttempts, s.error.message])).toEqual([
      ['step', 1, 5, 'busy'],
      ['step', 2, 5, 'busy'],
    ])
    expect(seen[0]!.delayMs).toBeLessThanOrEqual(1)
  })

  it('gives up after retries + 1 tries and says so in the message', async () => {
    let calls = 0
    const failing = withRetry('step', async () => {
      calls++
      throw new InfluxError('InfluxDB HTTP 503: busy', 503)
    }, { ...fast, retries: 2 })
    await expect(failing).rejects.toThrow('InfluxDB HTTP 503: busy (gave up after 3 tries)')
    await expect(failing).rejects.toBeInstanceOf(InfluxError)
    expect(calls).toBe(3)
  })

  it('does not retry an error that will not get better, and leaves its message alone', async () => {
    let calls = 0
    await expect(
      withRetry('step', async () => {
        calls++
        throw new InfluxError('InfluxDB HTTP 401: authorization failed', 401)
      }, fast),
    ).rejects.toThrow(/^InfluxDB HTTP 401: authorization failed$/)
    expect(calls).toBe(1)
  })

  it('retries: 0 means one try and an untouched message', async () => {
    let calls = 0
    await expect(
      withRetry('step', async () => {
        calls++
        throw new InfluxError('busy', 503)
      }, { retries: 0 }),
    ).rejects.toThrow(/^busy$/)
    expect(calls).toBe(1)
  })

  it('waits as long as the server asks (Retry-After), but not longer than maxDelayMs', async () => {
    const delays: number[] = []
    let calls = 0
    await withRetry(
      'step',
      async () => {
        if (calls++ < 2) throw new InfluxError('slow down', 429, { retryAfterMs: calls === 1 ? 30 : 60_000 })
      },
      { minDelayMs: 1, maxDelayMs: 40, onRetry: (info) => delays.push(info.delayMs) },
    )
    expect(delays).toEqual([30, 40])
  })

  it('stops at once when cancelled during a wait', async () => {
    const controller = new AbortController()
    let calls = 0
    const started = Date.now()
    const running = withRetry(
      'step',
      async () => {
        calls++
        throw new InfluxError('busy', 503)
      },
      { minDelayMs: 60_000, maxDelayMs: 60_000, onRetry: () => setTimeout(() => controller.abort(), 10) },
      controller.signal,
    )
    await expect(running).rejects.toMatchObject({ name: 'AbortError' })
    expect(calls).toBe(1)
    expect(Date.now() - started).toBeLessThan(5_000)
  })

  it('does not retry after the caller cancelled, whatever the error', async () => {
    const controller = new AbortController()
    let calls = 0
    await expect(
      withRetry('step', async () => {
        calls++
        controller.abort()
        throw new InfluxError('busy', 503)
      }, fast, controller.signal),
    ).rejects.toThrow('busy')
    expect(calls).toBe(1)
  })
})

describe('sleep', () => {
  it('rejects straight away on a signal that is already aborted', async () => {
    await expect(sleep(60_000, AbortSignal.abort())).rejects.toMatchObject({ name: 'AbortError' })
  })
})

describe('validateRetryOptions', () => {
  it('rejects values that are not whole numbers of 0 or more', () => {
    expect(() => validateRetryOptions({ retries: -1 })).toThrow('retry.retries must be a whole number of at least 0')
    expect(() => validateRetryOptions({ retries: 1.5 })).toThrow('retry.retries')
    expect(() => validateRetryOptions({ minDelayMs: Number.NaN })).toThrow('retry.minDelayMs')
    expect(() => validateRetryOptions({ retries: 0, minDelayMs: 0, maxDelayMs: 0 })).not.toThrow()
    expect(() => validateRetryOptions(undefined)).not.toThrow()
  })
})
