#!/usr/bin/env node
/**
 * Checks that the repository is ready to be published as the version in
 * package.json, and prints that version's section of CHANGELOG.md (the text
 * for the GitHub release).
 *
 *   node scripts/release-check.mjs                 # check the working tree
 *   node scripts/release-check.mjs --tag v0.1.0    # also: the tag is this version
 *   node scripts/release-check.mjs --registry      # also: not on npm yet
 *   node scripts/release-check.mjs --notes         # print only the notes
 *   node scripts/release-check.mjs --root <dir>    # check another folder (used by the tests)
 *
 * Exits with 1 and one line per problem when something is wrong.
 */
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { parseArgs } from 'node:util'

const { values } = parseArgs({
  options: { tag: { type: 'string' }, registry: { type: 'boolean' }, notes: { type: 'boolean' }, root: { type: 'string' } },
})
const root = values.root ? pathToFileURL(resolve(values.root) + '/') : new URL('../', import.meta.url)
const read = (name) => readFileSync(new URL(name, root), 'utf8')
const pkg = JSON.parse(read('package.json'))
const lock = JSON.parse(read('package-lock.json'))
const changelog = read('CHANGELOG.md')
const problems = []

/** The body of the `## <version>` section of the changelog, or null. */
function notesFor(text, version) {
  const lines = text.split('\n')
  const escaped = version.replace(/[.+]/g, '\\$&')
  const start = lines.findIndex((line) => new RegExp(`^## \\[?v?${escaped}\\]?(\\s|$)`).test(line))
  if (start < 0) return null
  let end = lines.findIndex((line, i) => i > start && /^## /.test(line))
  if (end < 0) end = lines.length
  return lines.slice(start + 1, end).join('\n').trim()
}

if (!/^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/.test(pkg.version)) problems.push(`package.json: "${pkg.version}" is not a version like 1.2.3 or 1.2.3-beta.1`)
if (lock.version !== pkg.version || lock.packages?.['']?.version !== pkg.version) {
  problems.push(`package-lock.json says ${lock.version}, package.json says ${pkg.version}: run "npm install --package-lock-only"`)
}
if (pkg.private) problems.push('package.json: "private" is set, npm would refuse to publish')
// npm checks the provenance statement against this; a mismatch fails the publish.
if (!/github\.com\/jaysmith202087\/influx-to-gcs-parquet(\.git)?$/.test(pkg.repository?.url ?? '')) {
  problems.push('package.json: "repository.url" must point at the GitHub repository the release is built in (needed for provenance)')
}

const notes = notesFor(changelog, pkg.version)
if (notes === null) problems.push(`CHANGELOG.md has no "## ${pkg.version}" section`)
else if (notes === '') problems.push(`CHANGELOG.md: the "## ${pkg.version}" section is empty`)

if (values.tag !== undefined && values.tag !== `v${pkg.version}`) {
  problems.push(`the release tag is "${values.tag}" but package.json is version ${pkg.version}: the tag must be "v${pkg.version}"`)
}

if (values.registry) {
  const url = `https://registry.npmjs.org/${pkg.name}`
  try {
    const res = await fetch(url, { headers: { accept: 'application/vnd.npm.install-v1+json' } })
    if (res.status === 200) {
      const published = Object.keys((await res.json()).versions ?? {})
      if (published.includes(pkg.version)) {
        problems.push(`${pkg.name}@${pkg.version} is already on npm; a version cannot be published twice — raise the version`)
      }
    } else if (res.status !== 404) {
      problems.push(`could not ask npm whether ${pkg.version} exists: HTTP ${res.status} from ${url}`)
    }
  } catch (err) {
    problems.push(`could not ask npm whether ${pkg.version} exists: ${err instanceof Error ? err.message : err}`)
  }
}

if (problems.length > 0) {
  for (const problem of problems) console.error(`release check: ${problem}`)
  process.exit(1)
}
if (values.notes) {
  console.log(notes)
} else {
  console.log(`release check: ${pkg.name}@${pkg.version} is ready${values.tag ? ` (tag ${values.tag})` : ''}.`)
  console.log(`npm dist-tag: ${pkg.version.includes('-') ? 'next' : 'latest'}\n`)
  console.log(notes)
}
