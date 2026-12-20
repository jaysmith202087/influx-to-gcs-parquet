import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { asyncBufferFromFile, parquetMetadataAsync } from 'hyparquet'
import { describe, expect, it } from 'vitest'
import { LocalDestination, VERSION, exportToParquet } from '../src/index.js'
import { startMockInflux } from './mock-influx.js'

describe('version', () => {
  it('is the version in package.json', async () => {
    const pkg = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8')) as { version: string }
    expect(VERSION).toBe(pkg.version)
    expect(VERSION).toMatch(/^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/)
  })

  it('is written into every Parquet file as created_by', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'i2p-version-'))
    const influx = await startMockInflux({
      m: { fieldTypes: { v: 'float' }, tagKeys: [], points: [{ time: BigInt(Date.UTC(2024, 0, 1)) * 1_000_000n + 1n, tags: {}, fields: { v: 1.5 } }] },
    })
    try {
      await exportToParquet({
        influx: { url: influx.url, database: 'db' },
        destination: new LocalDestination(dir),
        to: new Date('2024-01-03T00:00:00Z'),
      })
      const files = (await readdir(dir, { recursive: true })).filter((f) => f.endsWith('.parquet'))
      expect(files.length).toBe(1)
      const metadata = await parquetMetadataAsync(await asyncBufferFromFile(join(dir, files[0]!)))
      expect(metadata.created_by).toBe(`influx-to-gcs-parquet version ${VERSION}`)
    } finally {
      await influx.close()
      await rm(dir, { recursive: true, force: true })
    }
  })
})
