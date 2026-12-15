# Changelog

All notable changes to this package. Dates are America/New_York.

## Unreleased

### Added
- **Field type conflicts across shards.** A field that is a float in some shards and an integer, string or boolean in others is now detected (`SHOW FIELD KEYS` lists it once per type) and exported in full. By default it is written as one column per type, `<field>_<type>`, and each point fills exactly one of them. New options: `--on-type-conflict split|error` (`onTypeConflict`) and `--cast <field>=<type>` (`casts`), where a string cast keeps every value as text and float/integer/boolean casts behave like InfluxQL's `::type`. Conflicts are reported on stderr, as a `type-conflict` progress event and in the file metadata (`influx.type_conflicts`). New exports: `planMeasurement`, `FieldTypeConflictError` and the types `FieldSchema`, `FieldCast`, `MeasurementPlan`, `PlanOptions`, `TypeConflict`, `TypeConflictMode`. Verified on real InfluxDB 1.8.10 and 1.7.11 (`test/integration/type-conflicts.test.ts`, 7 tests) and on the simulated server (`test/type-conflicts.test.ts`, 13 tests). (Day 4)
- Statements longer than 2,000 characters are sent to InfluxDB in a POST body, so a measurement with hundreds of fields can be read with every field named. (Day 4)
- Integration tests against a real InfluxDB (`test/integration/influx-real.test.ts`): line protocol is written to the server, exported through the package, and the Parquet is read back and compared value by value (exact int64, nanosecond times, all four field types, sparse fields and tags, special characters in names, data spanning two shards, non-default retention policy, resume, empty ranges, the CLI). They run in GitHub Actions against `influxdb:1.8` and `influxdb:1.7` service containers and skip themselves when `INFLUX_TEST_URL` is not set or not reachable. (Day 2)
- Edge cases checked against real InfluxDB 1.8.10 and 1.7.11 (`test/integration/edge-cases.test.ts`) and against the simulated server (`test/edge-cases.test.ts`): a tag and a field with the same name; backslashes in measurement, tag and field names and in tag values; line breaks, tabs, quotes and a trailing backslash in string fields; points before 1970; both int64 limits; windows with no points; measurements whose names differ only in special characters; a missing measurement; a missing retention policy; tag keys shared across retention policies. All of these behave the same on both versions. (Day 3)
- `InfluxClient.retentionPolicyExists()`.
- `InfluxClient.databaseExists()`.
- `npm run test:integration`; CI also runs `npm pack --dry-run` and builds pushes to `day-**` branches.

### Changed
- **A field with more than one type is no longer exported the way `SELECT *` returns it.** Before, such a field became one column of the type InfluxDB prefers (float, then integer, string, boolean): integers beyond 2^53 lost digits, strings and booleans were dropped, and points holding nothing else were missing, also from the start of the export range. Now the column `value` is replaced by `value_float`, `value_integer`, … unless a cast is given. Measurements without a conflict are read and written exactly as before. (Day 4)
- `MeasurementSchema.fields[].types` lists every type of a conflicting field; `InfluxClient.edgeTime()` and `selectWindow()` take an optional field list. (Day 4)
- A field of a type other than float, integer, string or boolean (InfluxDB's optional unsigned type) now stops the export with a clear message instead of producing a broken file. (Day 4)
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
