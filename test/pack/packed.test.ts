/**
 * Tests of the package as it would be published: `npm pack` builds the
 * tarball, it is installed into an empty project the way a user would install
 * it, and the library, its types and the command line are used from there.
 *
 * Not part of `npm test` (it installs the dependencies from the registry and
 * takes a while). Run with `npm run test:pack`; CI and the release workflow do.
 */
import { execFile } from 'node:child_process'
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { promisify } from 'node:util'
import { asyncBufferFromFile, parquetMetadataAsync, parquetReadObjects } from 'hyparquet'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { startMockInflux, type Point } from '../mock-influx.js'

const run = promisify(execFile)
const enabled = process.env.PACK_TEST === '1'
const repo = resolve('.')
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm'

const T0 = BigInt(Date.UTC(2024, 0, 1)) * 1_000_000n
const BIG = 9_007_199_254_740_993n // 2^53 + 1: not a JS number

describe.skipIf(!enabled)('the packed package, installed into an empty project', () => {
  let work: string
  let project: string
  let files: string[]
  let pkg: { name: string; version: string }
  const installed = () => join(project, 'node_modules', pkg.name)

  beforeAll(async () => {
    pkg = JSON.parse(await readFile(join(repo, 'package.json'), 'utf8')) as typeof pkg
    work = await mkdtemp(join(tmpdir(), 'i2p-pack-'))
    project = join(work, 'project')
    await mkdir(project)
    // `prepack` builds dist/, so the tarball is never older than the sources.
    const { stdout } = await run(npm, ['pack', '--json', '--pack-destination', work], { cwd: repo, maxBuffer: 1 << 24 })
    const packed = (JSON.parse(stdout.slice(stdout.indexOf('['))) as { filename: string; files: { path: string }[] }[])[0]!
    files = packed.files.map((f) => f.path).sort()
    await writeFile(join(project, 'package.json'), JSON.stringify({ name: 'consumer', private: true, type: 'module' }))
    await run(npm, ['install', join(work, packed.filename), '--no-audit', '--no-fund', '--ignore-scripts'], {
      cwd: project,
      maxBuffer: 1 << 24,
    })
  }, 300_000)

  afterAll(async () => {
    if (work) await rm(work, { recursive: true, force: true })
  })

  it('contains what a user needs and nothing else', () => {
    for (const needed of ['package.json', 'README.md', 'LICENSE', 'CHANGELOG.md', 'dist/index.js', 'dist/index.d.ts', 'dist/cli.js', 'dist/version.js']) {
      expect(files).toContain(needed)
    }
    const unexpected = files.filter(
      (f) => !['package.json', 'README.md', 'LICENSE', 'CHANGELOG.md'].includes(f) && !/^dist\/[a-z-]+\.(js|d\.ts|js\.map)$/.test(f),
    )
    expect(unexpected).toEqual([])
  })

  it('has source maps that carry their sources, since src/ is not shipped', async () => {
    const map = JSON.parse(await readFile(join(installed(), 'dist', 'export.js.map'), 'utf8')) as { sourcesContent?: string[] }
    expect(map.sourcesContent?.[0]).toContain('exportToParquet')
  })

  it('installs only the declared runtime dependencies', async () => {
    const manifest = JSON.parse(await readFile(join(installed(), 'package.json'), 'utf8')) as { dependencies: Record<string, string> }
    expect(Object.keys(manifest.dependencies).sort()).toEqual(['@google-cloud/storage', 'hyparquet-writer'])
    // devDependencies must not have come along.
    expect((await readdir(join(project, 'node_modules'))).includes('vitest')).toBe(false)
  })

  it('can be imported, and exports the documented names', async () => {
    await writeFile(
      join(project, 'use.mjs'),
      `import * as lib from '${pkg.name}'
       const d = new lib.GcsDestination({ bucket: 'b', endpoint: 'http://127.0.0.1:9' })
       console.log(JSON.stringify({ names: Object.keys(lib).sort(), version: lib.VERSION, gcs: typeof d.openWrite }))`,
    )
    const { stdout } = await run(process.execPath, ['use.mjs'], { cwd: project })
    const seen = JSON.parse(stdout) as { names: string[]; version: string; gcs: string }
    expect(seen.version).toBe(pkg.version)
    expect(seen.gcs).toBe('function')
    for (const name of ['exportToParquet', 'GcsDestination', 'LocalDestination', 'InfluxClient', 'InfluxError', 'DestinationError', 'withRetry', 'VERSION']) {
      expect(seen.names).toContain(name)
    }
  })

  it('gives a TypeScript project its types', async () => {
    await writeFile(
      join(project, 'use.ts'),
      `import { exportToParquet, LocalDestination, VERSION, type ExportResult, type ProgressEvent } from '${pkg.name}'
       const version: string = VERSION
       const onProgress = (e: ProgressEvent): string => e.type
       export async function go(): Promise<ExportResult> {
         return exportToParquet({ influx: { url: 'http://localhost:8086', database: 'db' }, destination: new LocalDestination('out'), onProgress })
       }
       // @ts-expect-error a wrong option type must be noticed: the types are really there
       exportToParquet({ influx: { url: 1, database: 'db' }, destination: new LocalDestination('out') })
       void version`,
    )
    await writeFile(
      join(project, 'tsconfig.json'),
      JSON.stringify({
        compilerOptions: { module: 'NodeNext', moduleResolution: 'NodeNext', target: 'ES2022', strict: true, noEmit: true, skipLibCheck: true, types: [] },
        files: ['use.ts'],
      }),
    )
    const tsc = join(repo, 'node_modules', 'typescript', 'bin', 'tsc')
    await expect(run(process.execPath, [tsc, '-p', project], { cwd: project }).catch((e: { stdout?: string }) => Promise.reject(new Error(e.stdout)))).resolves.toBeDefined()
  })

  it('has a working command: --version, --help, and an export with exact values', async () => {
    const bin = join(project, 'node_modules', '.bin', process.platform === 'win32' ? `${pkg.name}.cmd` : pkg.name)
    expect((await run(bin, ['--version'], { cwd: project })).stdout.trim()).toBe(pkg.version)
    expect((await run(bin, ['--help'], { cwd: project })).stdout).toContain('--bucket')

    const points: Point[] = Array.from({ length: 300 }, (_, i) => ({
      time: T0 + BigInt(i) * 600_000_000_000n + 7n,
      tags: { host: i % 2 ? 'a' : 'b' },
      fields: { usage: i / 7, count: BIG + BigInt(i) },
    }))
    const influx = await startMockInflux({ cpu: { fieldTypes: { usage: 'float', count: 'integer' }, tagKeys: ['host'], points } })
    const out = join(work, 'out')
    try {
      const { stdout } = await run(bin, ['--url', influx.url, '--database', 'db', '--out-dir', out, '--to', '2024-01-04', '--quiet'], { cwd: project })
      expect(stdout).toMatch(/^Exported 300 rows in 3 files /)
    } finally {
      await influx.close()
    }
    const written = (await readdir(out, { recursive: true })).filter((f) => f.endsWith('.parquet')).sort()
    expect(written.length).toBe(3)
    const rows: Record<string, unknown>[] = []
    for (const f of written) rows.push(...(await parquetReadObjects({ file: await asyncBufferFromFile(join(out, f)), utf8: true })))
    expect(rows.length).toBe(300)
    expect(new Set(rows.map((r) => r.count))).toEqual(new Set(points.map((p) => p.fields.count)))
    const metadata = await parquetMetadataAsync(await asyncBufferFromFile(join(out, written[0]!)))
    expect(metadata.created_by).toBe(`influx-to-gcs-parquet version ${pkg.version}`)
  })
})
