# Changelog

All notable changes to this package. Dates are America/New_York.

## Unreleased

### Added
- Integration tests against a real InfluxDB (`test/integration/influx-real.test.ts`): line protocol is written to the server, exported through the package, and the Parquet is read back and compared value by value (exact int64, nanosecond times, all four field types, sparse fields and tags, special characters in names, data spanning two shards, non-default retention policy, resume, empty ranges, the CLI). They run in GitHub Actions against `influxdb:1.8` and `influxdb:1.7` service containers and skip themselves when `INFLUX_TEST_URL` is not set or not reachable. (Day 2)
- Edge cases checked against real InfluxDB 1.8.10 and 1.7.11 (`test/integration/edge-cases.test.ts`) and against the simulated server (`test/edge-cases.test.ts`): a tag and a field with the same name; backslashes in measurement, tag and field names and in tag values; line breaks, tabs, quotes and a trailing backslash in string fields; points before 1970; both int64 limits; windows with no points; measurements whose names differ only in special characters; a missing measurement; a missing retention policy; tag keys shared across retention policies. All of these behave the same on both versions. (Day 3)
- `InfluxClient.retentionPolicyExists()`.
- `InfluxClient.databaseExists()`.
- `npm run test:integration`; CI also runs `npm pack --dry-run` and builds pushes to `day-**` branches.

### Changed
- **Output paths for names with special characters.** A database or measurement name that contains anything other than letters, digits and `. _ = -` now gets a short hash of the real name appended to its folder, file and checkpoint name (`disk io` → `disk_io-<8 hex>`). Before, `disk io`, `disk/io` and `disk_io` all became `disk_io`: their files landed in one folder and they overwrote each other's checkpoint, so `--resume` could skip data. A measurement called `..` could also have written outside the output folder. Plain names are unchanged. Names longer than 120 characters are shortened the same way. `safeSegment()` is exported. (Day 3)

### Fixed
- Times before 1970 with `--timestamp-unit micros` or `millis` were rounded towards zero instead of down, so every such point came out one unit late and a point 1 ns before 1970 was stamped 1970. (Day 3)
- A retention policy that does not exist now fails before any work starts with `retention policy not found: <rp> (database <db>)`. (InfluxDB 1.7 and 1.8 already answered `SHOW FIELD KEYS` with an error; the message now names the database and is the same on every version. Skipped if the user may not run `SHOW RETENTION POLICIES`.) (Day 3)
- A line break in a measurement or retention policy name is now sent to InfluxQL as `\n`; a raw line break inside quotes is a syntax error there. (Day 3)
- Exporting a database that does not exist now fails with `database not found: <name>`. InfluxDB answers queries on a missing database with an empty result, so a mistyped `--database` used to finish "successfully" with 0 rows. Found by the Day 2 tests on 1.8.10 and 1.7.11. If the user is not allowed to run `SHOW DATABASES` the check is skipped.

### Dependencies
- No new runtime or development dependencies.

## 0.1.0 — 2026-12-13

- First working version: streaming InfluxQL client (chunked `/query`), Parquet writer (hyparquet-writer, Snappy), GCS and local destinations, per-measurement checkpoints, CLI, tests against a simulated InfluxDB. (Day 1)
