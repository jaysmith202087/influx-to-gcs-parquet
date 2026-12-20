import { execFile } from 'node:child_process'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { promisify } from 'node:util'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'

const script = resolve('scripts/release-check.mjs')
const REPO = 'git+https://github.com/jaysmith202087/influx-to-gcs-parquet.git'

describe('scripts/release-check.mjs', () => {
  let dir: string
  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'i2p-release-'))
  })
  afterEach(async () => {
    await rm(dir, { recursive: true, force: true })
  })

  async function setUp(o: { version?: string; lockVersion?: string; changelog?: string; repository?: string; private?: boolean } = {}) {
    const version = o.version ?? '1.2.3'
    await writeFile(
      join(dir, 'package.json'),
      JSON.stringify({ name: 'influx-to-gcs-parquet', version, private: o.private, repository: { url: o.repository ?? REPO } }),
    )
    const lockVersion = o.lockVersion ?? version
    await writeFile(join(dir, 'package-lock.json'), JSON.stringify({ version: lockVersion, packages: { '': { version: lockVersion } } }))
    await writeFile(
      join(dir, 'CHANGELOG.md'),
      o.changelog ?? `# Changelog\n\n## Unreleased\n\nNothing yet.\n\n## ${version}\n\n### Added\n- Something new.\n\n## 1.2.2\n\n- Older.\n`,
    )
  }

  async function check(...args: string[]) {
    try {
      const { stdout } = await promisify(execFile)(process.execPath, [script, '--root', dir, ...args])
      return { code: 0, stdout, stderr: '' }
    } catch (err) {
      const e = err as { code: number; stdout: string; stderr: string }
      return { code: e.code, stdout: e.stdout, stderr: e.stderr }
    }
  }

  it('passes a ready release and prints its notes only', async () => {
    await setUp()
    const result = await check('--tag', 'v1.2.3')
    expect(result.code).toBe(0)
    expect(result.stdout).toContain('influx-to-gcs-parquet@1.2.3 is ready (tag v1.2.3)')
    expect(result.stdout).toContain('npm dist-tag: latest')
    expect((await check('--notes')).stdout).toBe('### Added\n- Something new.\n')
  })

  it('sends a pre-release to the next dist-tag', async () => {
    await setUp({ version: '2.0.0-beta.1' })
    const result = await check('--tag', 'v2.0.0-beta.1')
    expect(result.code).toBe(0)
    expect(result.stdout).toContain('npm dist-tag: next')
  })

  it('refuses a tag that is not the version', async () => {
    await setUp()
    for (const tag of ['v1.2.4', '1.2.3', 'v1.2.30', 'release']) {
      const result = await check('--tag', tag)
      expect(result.code).toBe(1)
      expect(result.stderr).toContain(`the tag must be "v1.2.3"`)
    }
  })

  it('refuses a version without a changelog section, or with an empty one', async () => {
    await setUp({ changelog: '# Changelog\n\n## Unreleased\n\n- Something.\n\n## 1.2.30\n\n- Not this one.\n' })
    let result = await check()
    expect(result.code).toBe(1)
    expect(result.stderr).toContain('CHANGELOG.md has no "## 1.2.3" section')
    await setUp({ changelog: '# Changelog\n\n## 1.2.3\n\n## 1.2.2\n\n- Older.\n' })
    result = await check()
    expect(result.code).toBe(1)
    expect(result.stderr).toContain('section is empty')
  })

  it('accepts a dated or bracketed changelog heading', async () => {
    await setUp({ changelog: '## [1.2.3] — 2027-01-11\n\n- Dated.\n' })
    expect((await check('--notes')).stdout).toBe('- Dated.\n')
    await setUp({ changelog: '## 1.2.3 — 2027-01-11\n\n- Dated.\n' })
    expect((await check('--notes')).stdout).toBe('- Dated.\n')
  })

  it('refuses a lock file left at another version, a malformed version, a private package and a foreign repository', async () => {
    await setUp({ lockVersion: '1.2.2' })
    expect((await check()).stderr).toContain('package-lock.json says 1.2.2, package.json says 1.2.3')
    await setUp({ version: 'v1.2' })
    expect((await check()).stderr).toContain('is not a version like')
    await setUp({ private: true })
    expect((await check()).stderr).toContain('"private" is set')
    await setUp({ repository: 'git+https://github.com/someone/else.git' })
    expect((await check()).stderr).toContain('needed for provenance')
  })

  it('passes for this repository as it stands', async () => {
    const { stdout } = await promisify(execFile)(process.execPath, [script])
    expect(stdout).toMatch(/^release check: influx-to-gcs-parquet@\d+\.\d+\.\d+\S* is ready\./)
  })
})
