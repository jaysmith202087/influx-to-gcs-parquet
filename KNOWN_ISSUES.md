# Known issues and open questions

Things found but not yet fixed, and things not yet verified. Remove an entry when it is done (and say so in the CHANGELOG).

## Not yet verified against a real server

- **Servers with authentication enabled** are only covered by the simulated server; the CI containers run without auth. The integration tests accept `INFLUX_TEST_USERNAME` / `INFLUX_TEST_PASSWORD`. (Day 9)
- **Google Cloud Storage itself.** The GCS side is tested through the real storage client, against fake-gcs-server and against an in-memory server written from Google's API documentation; no automated test talks to Google. Not seen against the real service: the exact wording of its 401/403/404 answers (the messages here are built from the HTTP status, so they should hold), sign-in with real credentials, and whether a project id is needed for some credential types (if so, the message says to pass `--project`). Worth one manual run against a real bucket before 0.1.0 is published: `npm run build`, then `node dist/cli.js --url … --database … --bucket <a real bucket> --prefix trial --to <a date>`. (Waiting on Jared: the daily build has no Google credentials.)
- **Content type of Parquet objects.** The storage client names it in the `X-Upload-Content-Type` header, which Google documents and the in-memory server honours; fake-gcs-server ignores it and stores `application/octet-stream`, so the emulator test cannot check it.
- **`Retry-After` from GCS** is not read (it is for InfluxDB); a 429 from GCS is retried with the normal backoff.
- **InfluxDB's passing errors** (`max-concurrent-queries limit exceeded`, `query interrupted`, `engine is closed`) and its limit errors (`query-timeout limit exceeded`, `max-select-point limit exceeded`) are recognised by their wording in the 1.8 source; they were not provoked on a real server, because the CI containers run with the default configuration. HTTP 401/403 from a real server likewise (Day 9).
- **InfluxDB older than 1.7**, Enterprise and 1.x-compatible servers. CI covers 1.8.10 and 1.7.11. (Day 8)

- **The release workflow has not published anything yet.** `.github/workflows/release.yml` is checked as far as it can be without a release: the CI it calls, `npm run test:pack`, `npm run release:check` and a dry run (started by hand on `main` on 20 Dec 2026: CI on Node 22 and 24, InfluxDB 1.8 and 1.7, the emulator, then `npm publish --dry-run`, all green). The real `npm publish --provenance` first runs when the `v0.1.0` release is created. If it fails there, nothing is published and the same version can be released again (RELEASING.md).

## Known behaviour to improve

- **InfluxDB may not stay silent for more than 5 minutes.** `--timeout` cannot raise the limit above 300 s: Node's built-in `fetch` gives up after 5 minutes without data and offers no setting for it without an extra dependency. A window so heavy that InfluxDB needs longer before the first rows arrive fails (after retries) with a timeout message; the way out today is a smaller `--window`. Could be lifted by moving the client to `node:http`, which is on the table anyway for custom CA support. (Day 9; adaptive windows, Day 19)
- **A run that ends in the middle of a window that has several parts leaves the finished parts behind** (process killed, or retries used up). The next run writes the window again from part 0 under the same names, so normally nothing is wrong; only if it then needs *fewer* parts does an old part stay and double its rows. Within one run this case is handled (the old part is deleted). Pre-dates Day 5. (Day 12, atomic replace; Day 23, manifest)
- **A retry reads its whole window again.** There is no resuming in the middle of a window. (Day 19, adaptive windows)
- **A host name that cannot be resolved is retried** like any other network failure, so a typo in `--url` takes about 15 s to fail with the default settings. Each try is reported.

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

- A real InfluxDB and the GCS emulator cannot be run in the scheduled build workspace (no Docker daemon, downloads blocked), so the integration tests only run in GitHub Actions. The emulator image in CI is pinned by digest (`latest` as of 19 Dec 2026); move it on purpose now and then. Work that needs them goes to a `day-NN-<slug>` branch first; CI runs on those branches.
