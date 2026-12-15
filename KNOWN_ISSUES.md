# Known issues and open questions

Things found but not yet fixed, and things not yet verified. Remove an entry when it is done (and say so in the CHANGELOG).

## Not yet verified against a real server

- **Servers with authentication enabled** are only covered by the simulated server; the CI containers run without auth. The integration tests accept `INFLUX_TEST_USERNAME` / `INFLUX_TEST_PASSWORD`. (Day 9)
- **InfluxDB older than 1.7**, Enterprise and 1.x-compatible servers. CI covers 1.8.10 and 1.7.11. (Day 8)

## Known behaviour to improve

- **Extra null tag columns with a non-default retention policy.** `SHOW TAG KEYS FROM "rp"."m"` answers with the tag keys of `m` in every retention policy of the database (seen on 1.8.10 and 1.7.11; it even answers for a retention policy that does not exist). A measurement that exists in two retention policies with different tags therefore gets the other policy's tags as all-null columns. Rows are correct. Could be trimmed by reading the tag keys from the data instead. (Day 10)
- **Column names that differ only in case** (`Host` and `host`) are both written; Parquet allows it, BigQuery does not. (Day 22)
- **Tag keys or values and measurement names ending in a backslash**, and line breaks in tag values, are not tested: line protocol cannot express them reliably. String field values ending in a backslash are tested.
- **The smallest timestamp InfluxDB accepts** (`-9223372036854775806`, year 1677) is not tested; points in 1969 are.

- **Type conflicts: whole-number floats are written to the integer column.** For a field that is float in some shards and integer in others, InfluxDB answers `::float` and `::integer` for every point, so `2.0` stored as a float and `2` stored as an integer look the same. The value is exact either way; only "which type was it stored as" is lost for whole numbers. Could be settled per shard if a reliable way to ask one shard for its field type turns up (`SHOW FIELD KEYS` has no time filter in 1.x). Minus zero stays a float.
- **Type conflicts: a float of exactly 2^63 on an ARM server** would be written as the integer 9223372036854775807: there the overflowing `::integer` conversion answers 2^63 − 1 instead of x86's −2^63, which is also what the largest int64 looks like. Not testable in CI (x86 only).
- **Type conflicts change a measurement's columns** from the run in which the conflict first shows up (`value` → `value_float`, `value_integer`). Files from before keep the old column. (Day 14, schema drift)
- **`--cast` is by field name for all measurements** on the command line; only the library can limit a cast to one measurement. A cast naming a field that exists nowhere is ignored without a warning. (Day 24, config file)
- **Unsigned integer fields** (InfluxDB built with uint support) stop the export with an error. (Day 8)

## Development environment

- A real InfluxDB cannot be run in the scheduled build workspace (no Docker daemon, downloads blocked), so the integration tests only run in GitHub Actions. Work that needs them goes to a `day-NN-<slug>` branch first; CI runs on those branches.
