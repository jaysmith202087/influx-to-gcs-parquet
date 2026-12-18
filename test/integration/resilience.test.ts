/**
 * Retries against a real InfluxDB 1.x server.
 *
 * The exporter decides that an answer was cut short from the "partial"
 * marks InfluxDB puts on the pieces of a chunked answer. These tests check
 * that the real server marks its answers the way the exporter expects, that
 * a complete answer in very many pieces is never taken for a cut one, and
 * that a connection cut in the middle of a real answer ends in exactly the
 * rows that were written.
 *
 * Runs when INFLUX_TEST_URL points at a reachable server; see helpers.ts.
 */
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { InfluxClient, InfluxError, LocalDestination, exportToParquet, type ProgressEvent } from '../../src/index.js'
import { startFaultProxy } from '../fault-proxy.js'
import type { LpPoint } from '../line-protocol.js'
import { BASE, authHeaders, conn, expectRowsMatch, influxql, reachable, readRaw, run, serverVersion, writePoints } from './helpers.js'

const NS_PER_MS = 1_000_000n
const day = (d: number) => new Date(Date.UTC(2024, 0, d))
const T0 = BigInt(day(3).getTime()) * NS_PER_MS
const DB = `i2p_retry_${run}`
const fast = { minDelayMs: 1, maxDelayMs: 20 }

/** 6000 points in one day: three series of different sizes, one of them tiny. */
function points(): LpPoint[] {
  const out: LpPoint[] = []
  for (let i = 0; i < 6000; i++) {
    const host = i % 1000 === 0 ? 'tiny' : i % 3 === 0 ? 'a' : 'b'
    out.push({
      measurement: 'load',
      tags: { host },
      fields: { v: i / 7, n: 9_007_199_254_740_993n + BigInt(i), s: `row ${i} with some text to make the answer bigger ✓` },
      time: T0 + BigInt(i) * 1_000_003n,
    })
  }
  return out
}

describe.skipIf(!reachable)(`real InfluxDB retries (${serverVersion ?? 'not reachable'})`, { timeout: 60_000 }, () => {
  let dir: string
  const data = points()

  beforeAll(async () => {
    dir = await mkdtemp(join(tmpdir(), 'i2p-retry-'))
    await influxql(`CREATE DATABASE "${DB}"`)
    await writePoints(DB, data)
  })
  afterAll(async () => {
    await influxql(`DROP DATABASE "${DB}"`).catch(() => {})
    await rm(dir, { recursive: true, force: true })
  })

  it('marks every piece of a chunked answer except the last as partial', async () => {
    const q = `SELECT * FROM "load" WHERE time >= ${T0} AND time < ${T0 + 86_400_000_000_000n} GROUP BY *`
    const params = new URLSearchParams({ db: DB, epoch: 'ns', q, chunked: 'true', chunk_size: '500' })
    const res = await fetch(`${BASE}/query?${params}`, { headers: authHeaders })
    expect(res.status).toBe(200)
    type Piece = { results: { partial?: boolean; series?: { tags: { host: string }; partial?: boolean; values: unknown[][] }[] }[] }
    const pieces = (await res.text()).split('\n').filter((line) => line.trim()).map((line) => JSON.parse(line) as Piece)
    // 3996 + 1998 + 6 points in pieces of 500: 8 + 4 + 1.
    expect(pieces.length).toBe(13)
    const more = (p: Piece) => p.results[0]!.partial === true || p.results[0]!.series?.at(-1)?.partial === true
    expect(pieces.map(more)).toEqual([...Array.from({ length: 12 }, () => true), false])
    // The marks in detail: the series mark means "this series goes on", the
    // result mark means "another piece follows".
    for (const [i, piece] of pieces.entries()) {
      const series = piece.results[0]!.series![0]!
      const next = pieces[i + 1]?.results[0]!.series![0]
      expect(series.partial === true, `series mark of piece ${i}`).toBe(next?.tags.host === series.tags.host)
      expect(piece.results[0]!.partial === true, `result mark of piece ${i}`).toBe(next !== undefined)
    }
  })

  it('reads a complete answer in very many pieces without taking it for a cut one', async () => {
    const out = join(dir, 'pieces')
    const events: ProgressEvent[] = []
    const result = await exportToParquet({
      influx: { ...conn(DB), chunkSize: 7 },
      destination: new LocalDestination(out),
      to: day(4),
      retry: { retries: 0 },
      onProgress: (e) => events.push(e),
    })
    expect(events.filter((e) => e.type === 'retry')).toEqual([])
    expectRowsMatch(await readRaw(out, result), data, ['host'], ['v', 'n', 's'])
  })

  it('exports every row exactly once when the connection is cut in the middle of an answer', async () => {
    const out = join(dir, 'cut')
    // Twice in a row, each time well into the answer. InfluxDB compresses
    // its answers (gzip), so the whole day is only some 100 kB on the wire.
    const proxy = await startFaultProxy(BASE, { match: 'GROUP+BY', afterBytes: 20_000, times: 2 })
    const events: ProgressEvent[] = []
    try {
      const result = await exportToParquet({
        influx: { ...conn(DB), url: proxy.url, chunkSize: 500 },
        destination: new LocalDestination(out),
        to: day(4),
        rowGroupSize: 1000,
        retry: fast,
        onProgress: (e) => events.push(e),
      })
      expect(proxy.cuts).toBe(2)
      expect(proxy.matched).toBe(3)
      const retries = events.filter((e) => e.type === 'retry') as unknown as { operation: string; error: InfluxError }[]
      expect(retries.map((r) => r.operation)).toEqual(['window load 2024-01-03T00:00:00.000Z', 'window load 2024-01-03T00:00:00.000Z'])
      for (const { error } of retries) {
        expect(error).toBeInstanceOf(InfluxError)
        expect(error.retryable).toBe(true)
      }
      expect(result.rows).toBe(6000)
      expect(result.files.length).toBe(1)
      expectRowsMatch(await readRaw(out, result), data, ['host'], ['v', 'n', 's'])
      // Nothing of the failed tries is left next to the finished file.
      const left = (await readdir(out, { recursive: true })).filter((e) => e.endsWith('.parquet') || e.endsWith('.partial'))
      expect(left).toEqual([result.files[0]!.path])
    } finally {
      await proxy.close()
    }
  })

  it('gives up with a clear message when the connection is cut every time', async () => {
    const proxy = await startFaultProxy(BASE, { match: 'GROUP+BY', afterBytes: 20_000, times: 99 })
    try {
      const failing = exportToParquet({
        influx: { ...conn(DB), url: proxy.url, chunkSize: 500 },
        destination: new LocalDestination(join(dir, 'never')),
        to: day(4),
        retry: { ...fast, retries: 2 },
      })
      await expect(failing).rejects.toThrow(/\(gave up after 3 tries\)$/)
      await expect(failing).rejects.toMatchObject({ name: 'InfluxError', retryable: true })
      expect(proxy.cuts).toBe(3)
    } finally {
      await proxy.close()
    }
  })

  it('answers a statement it cannot run with an error that is not retried', async () => {
    const client = new InfluxClient({ ...conn(DB), retry: fast })
    const failing = client.queryAll('SELECT FROM nothing sensible')
    await expect(failing).rejects.toMatchObject({ name: 'InfluxError', retryable: false })
    await expect(failing).rejects.not.toThrow(/gave up/)
  })
})
