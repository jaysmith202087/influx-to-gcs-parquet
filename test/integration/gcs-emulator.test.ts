/**
 * Integration tests against a Google Cloud Storage emulator
 * (fake-gcs-server), through the real @google-cloud/storage client.
 *
 * They run when GCS_TEST_ENDPOINT points at a reachable emulator (CI starts
 * fsouza/fake-gcs-server in the integration job) and skip themselves
 * otherwise. With GCS_TEST_REQUIRED=1 an unreachable emulator is a failure,
 * so CI can never pass by silently skipping. To run them on your machine:
 *
 *   docker run -d -p 4443:4443 fsouza/fake-gcs-server -scheme http -backend memory -external-url http://127.0.0.1:4443
 *   GCS_TEST_ENDPOINT=http://127.0.0.1:4443 npm run test:integration
 *
 * The checks themselves are in ../gcs-suite.ts and also run, in every test
 * run, against the in-memory server of ../mock-gcs.ts. Each test makes its
 * own bucket.
 */
import { describe, expect, it } from 'vitest'
import { GcsDestination, exportToParquet } from '../../src/index.js'
import { bucketName, gcsCliSuite, gcsRoundTripSuite, listNames, readObjectRows, verificationClient } from '../gcs-suite.js'
import type { LpPoint } from '../line-protocol.js'
import { conn, expectRowsMatch, influxql, reachable as influxReachable, run, writePoints } from './helpers.js'

const ENDPOINT = (process.env.GCS_TEST_ENDPOINT ?? '').replace(/\/+$/, '')
const REQUIRED = process.env.GCS_TEST_REQUIRED === '1'

async function probe(): Promise<boolean> {
  if (!ENDPOINT) return false
  // The container may still be starting; give it a little while.
  const deadline = Date.now() + (REQUIRED ? 60_000 : 1_500)
  for (;;) {
    try {
      const res = await fetch(`${ENDPOINT}/storage/v1/b?project=test`, { signal: AbortSignal.timeout(1_500) })
      await res.arrayBuffer()
      if (res.ok) return true
    } catch {
      // not up yet
    }
    if (Date.now() > deadline) return false
    await new Promise((r) => setTimeout(r, 500))
  }
}

const reachable = await probe()

it.runIf(REQUIRED)('the GCS emulator is reachable (GCS_TEST_REQUIRED=1)', () => {
  expect(reachable, `no GCS emulator answers at GCS_TEST_ENDPOINT=${ENDPOINT || '(not set)'}`).toBe(true)
})

describe.skipIf(!reachable)('real storage client against fake-gcs-server', () => {
  gcsRoundTripSuite(() => ENDPOINT, { uploadContentTypeHeader: false })
  gcsCliSuite(() => ENDPOINT)
})

// The whole way, with nothing simulated at either end: a real InfluxDB 1.x
// into the emulator.
describe.skipIf(!reachable || !influxReachable)('real InfluxDB to fake-gcs-server', () => {
  const DB = `i2p_gcs_${run}`
  const DAY_NS = 86_400_000_000_000n
  const T0 = BigInt(Date.UTC(2024, 0, 3)) * 1_000_000n

  it('exports complete rows that read back exactly from the bucket', async () => {
    const points: LpPoint[] = []
    for (let day = 0; day < 2; day++) {
      for (let i = 0; i < 2000; i++) {
        points.push({
          measurement: 'cpu',
          time: T0 + BigInt(day) * DAY_NS + BigInt(i) * 1_000_000_007n,
          tags: { host: `h${i % 4}`, ...(i % 5 === 0 ? {} : { region: i % 2 ? 'eu' : 'us' }) },
          fields: { usage: i * 0.5 + day, count: 9_007_199_254_740_993n + BigInt(i), note: `n${i} ✓`, ok: i % 2 === 0 },
        })
      }
    }
    const storage = verificationClient(ENDPOINT)
    const bucket = bucketName()
    await storage.createBucket(bucket)
    await influxql(`CREATE DATABASE "${DB}"`)
    try {
      await writePoints(DB, points)
      const options = () => ({
        influx: conn(DB),
        destination: new GcsDestination({ bucket, endpoint: ENDPOINT }),
        to: new Date(Date.UTC(2024, 0, 5)),
        prefix: 'from-influx',
        resume: true,
      })
      const result = await exportToParquet(options())
      expect(result.rows).toBe(4000)
      expect(result.files.map((f) => f.location)).toEqual([
        `gs://${bucket}/from-influx/${DB}/cpu/dt=2024-01-03/cpu-20240103T000000Z-0000.parquet`,
        `gs://${bucket}/from-influx/${DB}/cpu/dt=2024-01-04/cpu-20240104T000000Z-0000.parquet`,
      ])
      expect(await listNames(storage, bucket)).toEqual([`from-influx/${DB}/_checkpoints/cpu.json`, ...result.files.map((f) => f.path)].sort())
      const rows = (await Promise.all(result.files.map((f) => readObjectRows(storage, bucket, f.path)))).flat()
      expectRowsMatch(rows, points, ['host', 'region'], ['usage', 'count', 'note', 'ok'])
      expect((await exportToParquet(options())).files).toEqual([])
    } finally {
      await influxql(`DROP DATABASE "${DB}"`)
    }
  })
})
