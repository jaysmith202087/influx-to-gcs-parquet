import { PassThrough } from 'node:stream'
import { parquetReadObjects } from 'hyparquet'
import { expect, it } from 'vitest'
import { GcsDestination, exportToParquet } from '../src/index.js'
import { startMockInflux } from './mock-influx.js'

/** In-memory stand-in for the parts of @google-cloud/storage we call. */
function fakeStorage() {
  const objects = new Map<string, Buffer>()
  const storage = {
    bucket: () => ({
      file: (name: string) => ({
        createWriteStream() {
          const stream = new PassThrough()
          const parts: Buffer[] = []
          stream.on('data', (d: Buffer) => parts.push(d))
          stream.on('end', () => objects.set(name, Buffer.concat(parts)))
          return stream
        },
        async download() {
          const found = objects.get(name)
          if (!found) throw Object.assign(new Error('Not Found'), { code: 404 })
          return [found]
        },
        async save(text: string) {
          objects.set(name, Buffer.from(text))
        },
      }),
    }),
  }
  return { storage, objects }
}

it('streams Parquet and checkpoints through the GCS destination', async () => {
  const T0 = BigInt(Date.UTC(2024, 0, 1)) * 1_000_000n
  const influx = await startMockInflux({
    m: {
      fieldTypes: { v: 'float' },
      tagKeys: ['k'],
      points: Array.from({ length: 300 }, (_, i) => ({ time: T0 + BigInt(i), tags: { k: 'x' }, fields: { v: i } })),
    },
  })
  const { storage, objects } = fakeStorage()
  try {
    const destination = new GcsDestination({ bucket: 'b', storage })
    const run = () =>
      exportToParquet({ influx: { url: influx.url, database: 'db' }, destination, to: new Date(Date.UTC(2024, 0, 2)), resume: true })
    const result = await run()
    expect(result.files[0]!.location).toBe('gs://b/db/m/dt=2024-01-01/m-20240101T000000Z-0000.parquet')
    const bytes = objects.get('db/m/dt=2024-01-01/m-20240101T000000Z-0000.parquet')!
    const rows = await parquetReadObjects({ file: bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer })
    expect(rows.length).toBe(300)
    expect(JSON.parse(objects.get('db/_checkpoints/m.json')!.toString()).measurement).toBe('m')
    expect((await run()).files).toEqual([])
  } finally {
    await influx.close()
  }
})
