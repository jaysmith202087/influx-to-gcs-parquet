/**
 * Shared plumbing for the tests that talk to a real InfluxDB 1.x server.
 *
 * The server is probed once when this module loads. Tests run when
 * INFLUX_TEST_URL points at a reachable server and skip themselves otherwise.
 * With INFLUX_TEST_REQUIRED=1 an unreachable server is a failure, so CI can
 * never pass by silently skipping.
 */
import { join } from 'node:path'
import { asyncBufferFromFile, parquetReadObjects } from 'hyparquet'
import { expect } from 'vitest'
import type { ExportResult } from '../../src/index.js'
import { toLineProtocol, type LpPoint } from '../line-protocol.js'

export const BASE = (process.env.INFLUX_TEST_URL ?? '').replace(/\/+$/, '')
export const REQUIRED = process.env.INFLUX_TEST_REQUIRED === '1'
export const USERNAME = process.env.INFLUX_TEST_USERNAME
export const PASSWORD = process.env.INFLUX_TEST_PASSWORD

const authHeaders: Record<string, string> =
  USERNAME === undefined ? {} : { authorization: `Basic ${Buffer.from(`${USERNAME}:${PASSWORD ?? ''}`).toString('base64')}` }

async function ping(): Promise<string | null> {
  if (!BASE) return null
  // The container may still be starting; give it a little while.
  const deadline = Date.now() + (REQUIRED ? 60_000 : 1_500)
  for (;;) {
    try {
      const res = await fetch(`${BASE}/ping`, { headers: authHeaders, signal: AbortSignal.timeout(1_500) })
      if (res.status === 204 || res.ok) return res.headers.get('x-influxdb-version') ?? 'unknown'
    } catch {
      // not up yet
    }
    if (Date.now() > deadline) return null
    await new Promise((r) => setTimeout(r, 500))
  }
}

export const serverVersion = await ping()
export const reachable = serverVersion !== null

/** Unique per test file and run, so runs against a shared server never collide. */
export const run = `${Date.now().toString(36)}_${Math.floor(Math.random() * 1e6).toString(36)}`

export const conn = (database: string) => ({ url: BASE, database, username: USERNAME, password: PASSWORD })

/** Run a query and return the raw response body, exactly as the server sent it. */
export async function rawQuery(q: string, db?: string, rp?: string): Promise<string> {
  const params = new URLSearchParams({ q, epoch: 'ns' })
  if (db) params.set('db', db)
  if (rp) params.set('rp', rp)
  const res = await fetch(`${BASE}/query?${params}`, { headers: authHeaders })
  return `HTTP ${res.status} ${(await res.text()).trim()}`
}

export async function influxql(q: string, db?: string): Promise<void> {
  const body = new URLSearchParams({ q })
  if (db) body.set('db', db)
  const res = await fetch(`${BASE}/query`, { method: 'POST', headers: authHeaders, body })
  const text = await res.text()
  if (!res.ok) throw new Error(`${q}: HTTP ${res.status} ${text}`)
  const doc = JSON.parse(text) as { error?: string; results?: { error?: string }[] }
  const error = doc.error ?? doc.results?.find((r) => r.error)?.error
  if (error) throw new Error(`${q}: ${error}`)
}

export async function writePoints(db: string, points: LpPoint[], rp?: string): Promise<void> {
  const params = new URLSearchParams({ db, precision: 'ns' })
  if (rp) params.set('rp', rp)
  for (let i = 0; i < points.length; i += 5000) {
    const res = await fetch(`${BASE}/write?${params}`, {
      method: 'POST',
      headers: authHeaders,
      body: toLineProtocol(points.slice(i, i + 5000)),
    })
    if (res.status !== 204) throw new Error(`write failed: HTTP ${res.status} ${await res.text()}`)
  }
}

export type Row = Record<string, unknown>

export async function readRaw(dir: string, result: ExportResult): Promise<Row[]> {
  const rows: Row[] = []
  for (const f of result.files) {
    const file = await asyncBufferFromFile(join(dir, f.path))
    // Keep the int64 time as a bigint so nanoseconds can be compared exactly.
    rows.push(...(await parquetReadObjects({ file, utf8: true, parsers: { timestampFromNanoseconds: (v: bigint) => v } as never })))
  }
  return rows
}

/** Compare exported rows with the points that were written, value by value. */
export function expectRowsMatch(
  rows: Row[],
  points: LpPoint[],
  tagKeys: string[],
  fieldKeys: string[],
  /** Parquet column holding a field, when it is not the field's own name. */
  fieldColumn: (field: string) => string = (field) => field,
) {
  const key = (time: unknown, tags: Record<string, unknown>) => `${time}|${tagKeys.map((k) => tags[k] ?? '').join('|')}`
  expect(rows.length).toBe(points.length)
  const got = new Map(rows.map((r) => [key(r.time, r), r]))
  expect(got.size).toBe(points.length)
  for (const p of points) {
    const row = got.get(key(p.time, p.tags))
    expect(row, `row at ${p.time} ${JSON.stringify(p.tags)}`).toBeDefined()
    for (const k of tagKeys) expect(row![k] ?? null, `tag ${k} at ${p.time}`).toBe(p.tags[k] ?? null)
    for (const k of fieldKeys) expect(row![fieldColumn(k)] ?? null, `field ${k} at ${p.time}`).toBe(p.fields[k] ?? null)
  }
}

