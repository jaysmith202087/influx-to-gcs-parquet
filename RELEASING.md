# Releasing

Releases are published to npm by GitHub Actions, never from a laptop: `package.json` asks for a provenance statement, which npm only accepts from CI. The workflow is [.github/workflows/release.yml](.github/workflows/release.yml).

## Once: let the workflow publish

Pick one. Both give the package a provenance statement (the "Built and signed on GitHub Actions" mark on npmjs.com).

**A. An npm token** — works for the very first release, when the package does not exist on npm yet.

1. On npmjs.com: *Access Tokens → Generate New Token → Granular Access Token*, permission **Read and write**. For the first release it must cover *All packages* (the package is not there to be selected yet); give it a short expiry.
2. On GitHub: *Settings → Secrets and variables → Actions → New repository secret*, name `NPM_TOKEN`, value the token.

**B. npm trusted publishing** — no secret to keep; npm trusts this repository's workflow directly.

1. On npmjs.com, in the package's *Settings → Trusted Publisher*, choose GitHub Actions and enter: owner `jaysmith202087`, repository `influx-to-gcs-parquet`, workflow file `release.yml`, environment empty.
2. Delete the `NPM_TOKEN` secret on GitHub if there is one (when the secret exists, the workflow uses it).

npm sets trusted publishing up per package, so the usual order is: A for `0.1.0`, then B, then delete the token on both sides.

## Each release

1. Set the version: `npm version <new version> --no-git-tag-version` (changes `package.json` and `package-lock.json`).
2. In `CHANGELOG.md`, put what changed under a `## <new version>` heading (move it out of `## Unreleased`).
3. `npm run release:check` — says what is missing, and prints the changelog section.
4. Commit, push to `main`, wait for CI to be green.
5. Optional rehearsal: *Actions → Release → Run workflow* on `main`. It runs everything and ends with `npm publish --dry-run`; nothing is published.
6. On GitHub: *Releases → Draft a new release*, tag `v<new version>` (create it on `main`), paste the notes from `npm run release:check -- --notes`, **Publish release**.

Publishing the release starts the workflow. It runs the whole CI on the tagged commit (unit tests on Node 22 and 24, real InfluxDB 1.8 and 1.7, the GCS emulator, the packed-package test), checks the release, publishes, and then asks npm whether the version is there.

A version with a hyphen (`1.0.0-rc.1`) is published under the `next` dist-tag, so `npm install influx-to-gcs-parquet` keeps giving the last stable version.

## When the workflow fails

| Message | What to do |
| --- | --- |
| `the tag must be "v…"` | The tag and `package.json` disagree. Delete the release and the tag, fix whichever is wrong, release again. |
| `CHANGELOG.md has no "## …" section` | Add it, push, move the tag (or delete and recreate the release). |
| `… is already on npm` | npm never accepts a version twice, also not after unpublishing. Raise the version. |
| `npm audit` reports a vulnerability | Update the dependency, push, release again. |
| npm answers `ENEEDAUTH`, `401` or `404` on publish | No valid sign-in: the `NPM_TOKEN` secret is missing, expired or not allowed to write this package, or trusted publishing is not set up for this repository and `release.yml`. |
| A test fails | Nothing was published. Fix, push, and release again with the same version. |

A release that failed before `npm publish` has published nothing, so the same version can be used again. After fixing, either delete the GitHub release and tag and create them again on the new commit, or re-run the failed workflow if the tagged commit itself was fine.

## What gets published

`dist/` (JavaScript, type declarations, source maps with the TypeScript inside), `README.md`, `CHANGELOG.md`, `LICENSE`, `package.json`. `npm pack --dry-run` lists it; `npm run test:pack` installs the tarball into an empty project and uses it from there.
