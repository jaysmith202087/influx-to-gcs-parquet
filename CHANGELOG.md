# Changelog

All notable changes to this package. Dates are America/New_York.

## Unreleased

### Added
- Integration tests against a real InfluxDB (`test/integration/influx-real.test.ts`): line protocol is written to the server, exported through the package, and the Parquet is read back and compared value by value (exact int64, nanosecond times, all four field types, sparse fields and tags, special characters in names, data spanning two shards, non-default retention policy, resume, empty ranges, the CLI). They run in GitHub Actions against `influxdb:1.8` and `influxdb:1.7` service containers and skip themselves when `INFLUX_TEST_URL` is not set or not reachable. (Day 2)
- `InfluxClient.databaseExists()`.
- `npm run test:integration`; CI also runs `npm pack --dry-run` and builds pushes to `day-**` branches.

### Fixed
- Exporting a database that does not exist now fails with `database not found: <name>`. InfluxDB answers queries on a missing database with an empty result, so a mistyped `--database` used to finish "successfully" with 0 rows. Found by the Day 2 tests on 1.8.10 and 1.7.11. If the user is not allowed to run `SHOW DATABASES` the check is skipped.

### Dependencies
- No new runtime or development dependencies.

## 0.1.0 — 2026-12-13

- First working version: streaming InfluxQL client (chunked `/query`), Parquet writer (hyparquet-writer, Snappy), GCS and local destinations, per-measurement checkpoints, CLI, tests against a simulated InfluxDB. (Day 1)
