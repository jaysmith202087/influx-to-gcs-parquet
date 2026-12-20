import { readFileSync } from 'node:fs'

/**
 * The version of this package, read from its package.json (one folder up from
 * both `src/` and `dist/`, and always part of the published package), so there
 * is one place where the version is written down.
 */
export const VERSION: string = (
  JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as { version: string }
).version
