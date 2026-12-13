# Known issues and open questions

Things found but not yet fixed, and things not yet verified. Remove an entry when it is done (and say so in the CHANGELOG).

## Not yet verified against a real server

- **Field and tag with the same name.** The package names the field column `<name>_field`, but real InfluxDB may return such columns as `<name>` and `<name>_1` in `SELECT *`. Not covered by the Day 2 tests. (Day 3)
- **Backslashes in measurement, tag or field names, and newlines in string fields.** Special characters tested so far: space, comma, `=`, `"`, `/`, non-ASCII. (Day 3)
- **A retention policy that does not exist** (`--retention-policy typo`): behaviour unknown; it may export nothing without an error, like a missing database did. (Day 3)
- **Points before 1970** (negative timestamps) and the int64 minimum `-9223372036854775808`. (Day 3)
- **Field type conflicts across shards.** (Day 4)
- **Servers with authentication enabled** are only covered by the simulated server; the CI containers run without auth. The integration tests accept `INFLUX_TEST_USERNAME` / `INFLUX_TEST_PASSWORD`. (Day 9)
- **InfluxDB older than 1.7**, Enterprise and 1.x-compatible servers. CI covers 1.8.10 and 1.7.11. (Day 8)

## Development environment

- A real InfluxDB cannot be run in the scheduled build workspace (no Docker daemon, downloads blocked), so the integration tests only run in GitHub Actions. Work that needs them goes to a `day-NN-<slug>` branch first; CI runs on those branches.
