# 30-day roadmap (Dec 13, 2026 – Jan 11, 2027)

One item per day, in order. Each day: do the item, add or extend tests, keep `npm test` green, update the README and CHANGELOG, tick the box, commit. Open problems go in [KNOWN_ISSUES.md](KNOWN_ISSUES.md).

## Week 1 — correct against a real server

- [x] **Day 1 (Dec 13)** Working core: streaming InfluxQL client, Parquet writer, GCS + local destinations, checkpoints, CLI, tests against a simulated server.
- [x] **Day 2 (Dec 13)** Integration test against real InfluxDB 1.8 (Docker service in GitHub Actions): write line protocol, export, read back, compare.
  - Done: `test/integration/influx-real.test.ts` (9 tests) passes in CI on 1.8.10 and 1.7.11 (1.7 added to the matrix as a cheap extra). Found and fixed: a missing database exported nothing without an error. Decisions: tests skip locally unless `INFLUX_TEST_URL` is reachable; CI also runs on `day-**` branches so real-server work can be proven before it reaches main. Follow-ups for Day 3 are in KNOWN_ISSUES.md.
- [x] **Day 3 (Dec 14)** Fix whatever Day 2 finds. Verify behaviour for missing tags, field/tag name clashes, special characters in names, empty windows.
  - Done: all verified on real 1.8.10 and 1.7.11 (17 integration tests) and on the simulated server; both versions answer identically. Fixed three bugs found on the way: measurements whose names differ only in special characters shared a folder and a checkpoint (and `..` could leave the output folder); times before 1970 rounded the wrong way in micros/millis; a line break in a name broke the query. Decisions: names with special characters now get a hash suffix in their path (plain names unchanged) — this changes paths for such names, acceptable before 0.1 is published; a missing retention policy is an error up front; a missing measurement is skipped, not an error. Follow-up: tag keys are database-wide, so a non-default retention policy can show extra all-null tag columns (KNOWN_ISSUES, Day 10).
- [x] **Day 4 (Dec 15)** Field type conflicts across shards: detect them, document, add option to cast (`field::integer`) or emit one column per type.
  - Done: conflicts are detected from `SHOW FIELD KEYS`, reported, and the measurement is read with every field named by type; `--on-type-conflict split|error` and `--cast <field>=<type>`; 20 new tests, 7 of them on real 1.8.10 and 1.7.11 (both behave the same). Decisions: the default is one column per type, because the package promises complete rows and `SELECT *` drops strings, booleans, big-integer digits and whole rows (this replaces the old lossy single column — fine before 0.1 is published); a string cast is done here, not by InfluxQL, so it keeps everything; whole-number floats go to the integer column since InfluxDB cannot say which type they were stored as; long statements go by POST. CI caught one bug before main: the largest int64 was filed as a float. Follow-ups in KNOWN_ISSUES (schema change when a conflict first appears → Day 14; unsigned fields → Day 8).
- [x] **Day 5 (Dec 18)** Retries with backoff for InfluxDB requests and GCS uploads; request timeouts; clear error messages.
  - Done: `--retries` (default 5, backoff 0.5 s → 30 s with jitter, `Retry-After` respected) and `--timeout` (default 300 s of silence, for InfluxDB and for uploads); a window that fails part way is discarded and written again, and is only reported and checkpointed when complete; answers cut short are detected from InfluxDB's `partial` marks (checked on real 1.8 and 1.7 behind a proxy that cuts connections); errors say what to change. 58 new tests (53 local, 5 on the real servers). Decisions: the retry unit is the whole window, not a position inside it; `file-complete` now fires when the window is done; host-name failures are retried too; `query-timeout limit exceeded` is not retried (it would only repeat) but explained; no new dependency. Found and fixed on the way: a password in `--url` was printed in the error text. Follow-ups in KNOWN_ISSUES (5-minute silence cap of Node's fetch → Day 9; real GCS client behaviour → Day 6).
- [x] **Day 6 (Dec 19)** Integration test against the GCS emulator (fake-gcs-server) in CI.
  - Done: the GCS destination now runs through the real `@google-cloud/storage` client against fake-gcs-server in the CI integration job (13 tests, one of them real InfluxDB → emulator) and against an in-memory GCS in every `npm test` (25 tests, including 401/403/429/5xx, broken, stalled and damaged uploads). Found and fixed: an upload that broke after it started ended the export instead of being retried (the Day 5 stand-in did not behave like the real client); a 403 mid-upload read `[object Object]`. Decisions: the storage client's own retries are turned off so there is one reported retry layer; new `--gcs-endpoint` / `STORAGE_EMULATOR_HOST` (anonymous, via an API-key client, no new dependency); the emulator is started with `docker run` (service containers take no arguments) and pinned by digest; the Parquet content type is not checked on the emulator (it ignores the header the client uses). Follow-up: one manual run against a real bucket before publishing (KNOWN_ISSUES, Day 7).
- [x] **Day 7 (Dec 20)** Publish `0.1.x` to npm with provenance from a GitHub Actions release workflow. Add CHANGELOG.
  - Done: everything up to the publish itself, which is Jared's to do (the daily build never publishes or creates releases). `.github/workflows/release.yml` publishes with provenance when a GitHub release `v<version>` is published, after the whole CI (now reusable) has passed on the tag; by hand it is a dry run. New: `npm run test:pack` (6 tests on the tarball installed into an empty project, in CI), `npm run release:check` (tag, lock file, changelog section, not on npm yet), `--version`, `VERSION`, the version in every file's `created_by`, RELEASING.md. Found and fixed: the shipped source maps pointed at `src/`, which is not shipped. Decisions: the first published version stays `0.1.0` (nothing was published before, the name is free on npm; the changelog's Day 1 entry was folded into it); the workflow takes trusted publishing or an `NPM_TOKEN` secret, since trusted publishing is set up per package and so needs the package to exist; `publishConfig.provenance` makes npm refuse a publish from a laptop on purpose; `npm audit --omit=dev` gates the release, not every push. **Waiting on Jared:** add the `NPM_TOKEN` secret, then create the GitHub release `v0.1.0` (RELEASING.md); one manual run against a real bucket first is still worth it (KNOWN_ISSUES).

## Week 2 — fit real InfluxDB 1.x deployments

- [ ] **Day 8** Compatibility matrix: InfluxDB 1.0–1.8 quirks, InfluxDB Enterprise, plus 1.x-compatible servers (VictoriaMetrics InfluxQL is out of scope; note it).
- [ ] **Day 9** Auth options: Basic, `Authorization: Token user:pass` (1.8), JWT bearer, query-string credentials; custom CA / self-signed TLS.
- [ ] **Day 10** Multiple retention policies and "all databases" mode.
- [ ] **Day 11** Measurement selection by regex / include / exclude lists; tag filters (`--where`).
- [ ] **Day 12** Late-arriving data: `--lookback` re-exports the last N windows and replaces their files atomically.
- [ ] **Day 13** Follow mode: keep running and export each window shortly after it closes.
- [ ] **Day 14** Schema drift: when fields or tags appear mid-export, start a new file with the wider schema; record schema in file metadata.

## Week 3 — speed and scale

- [ ] **Day 15** Benchmarks (rows/s, peak memory) with a generator script; record a baseline in the repo.
- [ ] **Day 16** Parallel export across measurements and windows with a concurrency limit.
- [ ] **Day 17** High-cardinality measurements: verify `GROUP BY *` memory on InfluxDB's side; add per-series or time-slice fallback.
- [ ] **Day 18** Compression choices (ZSTD, GZIP), dictionary and page-size tuning, sort order metadata.
- [ ] **Day 19** Adaptive windows: split a window automatically when it is too large, merge tiny ones.
- [ ] **Day 20** Faster JSON path for big responses (avoid per-value reviver when a measurement has no integer fields).
- [ ] **Day 21** Optional offline source: read TSM shard files directly by reusing `tsm-as-json` (design note first).

## Week 4 — usable by other people

- [ ] **Day 22** Verify output loads in BigQuery, DuckDB, Spark and pandas; add copy-paste load commands (BigQuery external table with Hive partitioning).
- [ ] **Day 23** Manifest file per run (files, row counts, time range, checksums) and a `verify` command that compares row counts with InfluxDB.
- [ ] **Day 24** Config file support (`influx-to-gcs-parquet.config.json`) and environment-variable docs.
- [ ] **Day 25** Dockerfile and examples: cron, Kubernetes CronJob, Cloud Run job.
- [ ] **Day 26** Other destinations behind the same `Destination` interface (S3, Azure) as optional add-ons — keep GCS the default.
- [ ] **Day 27** Security pass: dependency audit, least-privilege IAM guide, no credentials in logs, `SECURITY.md`.
- [ ] **Day 28** API docs (TypeDoc), typed events, stable public surface review.
- [ ] **Day 29** Full dry run on a large realistic dataset; fix findings.
- [ ] **Day 30 (Jan 11)** Release `1.0.0`; write the announcement README section and migration notes.
