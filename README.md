# influx-to-gcs-parquet

Stream complete rows out of **InfluxDB 1.x** into **Parquet files on Google Cloud Storage**.

InfluxDB 1.x has no plugin system, so this runs beside the database: it reads through the standard InfluxQL HTTP API (`/query`) and uploads straight to GCS. Nothing is installed on the InfluxDB server.

- **Complete rows** – each point becomes one row: `time`, every tag, every field. Missing values are nulls.
- **Streaming** – chunked reads from InfluxDB, row-group-at-a-time Parquet encoding, resumable streamed uploads. Memory stays flat no matter how big the measurement is.
- **Exact values** – nanosecond timestamps and 64-bit integers are kept exact.
- **Resumable** – a small checkpoint per measurement lets the next run continue where the last one finished.
- **No partial files** – a GCS object appears only when its upload completes.

> Status: early (0.1). Every push is tested against real InfluxDB 1.8 and 1.7 servers (write, export, read the Parquet back, compare every value), including awkward names, tag/field name clashes, points before 1970 and the int64 limits. See [ROADMAP.md](ROADMAP.md) for what is planned and [KNOWN_ISSUES.md](KNOWN_ISSUES.md) for what is not verified yet.

## Install

```sh
npm install influx-to-gcs-parquet
```

Requires Node.js 22 or newer.

## Command line

```sh
export INFLUX_USERNAME=reader INFLUX_PASSWORD=secret   # only if auth is on

npx influx-to-gcs-parquet \
  --url http://localhost:8086 \
  --database telegraf \
  --bucket my-archive-bucket \
  --prefix influx \
  --resume
```

GCS uses Application Default Credentials (`gcloud auth application-default login`, a service account on GCE/GKE, or `GOOGLE_APPLICATION_CREDENTIALS`). Pass `--key-file` to use a specific service account key. Use `--out-dir ./export` to write to a local folder instead of GCS.

Run `npx influx-to-gcs-parquet --help` for every option.

## Library

```ts
import { exportToParquet, GcsDestination } from 'influx-to-gcs-parquet'

const result = await exportToParquet({
  influx: { url: 'http://localhost:8086', database: 'telegraf', username: 'reader', password: 'secret' },
  destination: new GcsDestination({ bucket: 'my-archive-bucket' }),
  measurements: ['cpu', 'mem'], // default: all
  from: new Date('2024-01-01T00:00:00Z'), // default: oldest point
  windowMs: 24 * 60 * 60 * 1000, // one file per day (default)
  resume: true,
  onProgress: (e) => e.type === 'file-complete' && console.log(e.file.location, e.file.rows),
})
console.log(result.rows, 'rows in', result.files.length, 'files')
```

## Output layout

```
gs://<bucket>/<prefix>/<database>/<measurement>/dt=2024-01-01/<measurement>-20240101T000000Z-0000.parquet
gs://<bucket>/<prefix>/<database>/_checkpoints/<measurement>.json
```

One file per measurement per time window (default one day), split into numbered parts after `maxRowsPerFile` rows. The `dt=` folders are Hive-style partitions that BigQuery, Spark, DuckDB and Athena-style engines pick up.

| Column | Parquet type |
| --- | --- |
| `time` | INT64 timestamp, UTC, nanoseconds (or `micros` / `millis` with `timestampUnit`) |
| each tag | string, nullable |
| float field | DOUBLE, nullable |
| integer field | INT64, nullable |
| string field | string, nullable |
| boolean field | BOOLEAN, nullable |

Files are Snappy-compressed.

**Names.** Column names are the InfluxDB tag and field names, unchanged, whatever characters they contain. If a field has the same name as a tag, the tag keeps the name and the field column is named `<name>_field`. (InfluxDB itself refuses a tag called `time` and drops a field called `time`, so nothing can clash with the time column.)

Database and measurement names become folder and file names. A name made only of letters, digits and `. _ = -` is used as it is. Any other name has its other characters replaced by `_` and a short hash of the real name added, for example `disk io` → `disk_io-1a2b3c4d`, so two measurements such as `disk io` and `disk/io` never share a folder. The real name is stored in each file's metadata under `influx.measurement`.

**Empty windows.** A window with no points produces no file; the checkpoint still moves past it.

**Times before 1970** are exported like any other (`dt=1969-12-31/…`), and with `micros` or `millis` they round down, not towards zero.

**BigQuery note:** BigQuery reads nanosecond Parquet timestamps as plain integers. Use `--timestamp-unit micros` if you want a `TIMESTAMP` column there. Points closer together than a microsecond keep their own rows, but their times round to the same value.

## How it reads

For each measurement and window it sends:

```sql
SELECT * FROM "measurement" WHERE time >= <start> AND time < <end> GROUP BY *
```

with `chunked=true`, so InfluxDB streams the answer. The schema comes from `SHOW FIELD KEYS` and `SHOW TAG KEYS`. By default the export stops at the last *finished* window, so a file is never written for a period that is still receiving points.

## Limits to know

- A field whose type differs between shards is exported with the type InfluxDB itself returns for `SELECT` (float, then integer, string, boolean); values of the other types become null.
- Fields or tags added after an export starts appear from the next run.
- Points written late into a window that was already exported are not picked up; re-export that window with `--from` / `--to`.
- Measurements are exported one at a time.
- With `--retention-policy`, a measurement that also exists in another retention policy may get extra tag columns that are entirely null: InfluxDB keeps tag keys per database, not per retention policy. The rows themselves are right.
- A measurement name that does not exist is skipped (`no fields found`), not an error.
- A retention policy that does not exist is an error (`retention policy not found`).
- A database that does not exist is an error (`database not found`). The check uses `SHOW DATABASES`; if your user may not run it, the check is skipped and a mistyped database name exports nothing.

## Development

```sh
npm install
npm test        # runs against a simulated InfluxDB and reads the Parquet back
npm run build
```

### Tests against a real InfluxDB

`test/integration` writes line protocol to a real InfluxDB 1.x, exports it and compares the Parquet with what was written. The tests skip themselves unless a server is reachable:

```sh
docker run -d --name influx18 -p 8086:8086 influxdb:1.8
npm run build                                   # the CLI test uses dist/
INFLUX_TEST_URL=http://127.0.0.1:8086 npm run test:integration
```

Each run creates its own `i2p_*` databases and drops them at the end. Set `INFLUX_TEST_USERNAME` / `INFLUX_TEST_PASSWORD` for a server with authentication (the user must be allowed to create databases), and `INFLUX_TEST_REQUIRED=1` to fail instead of skip when the server cannot be reached. GitHub Actions runs them against `influxdb:1.8` and `influxdb:1.7`.

## License

MIT
