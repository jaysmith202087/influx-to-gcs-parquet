# influx-to-gcs-parquet

Stream complete rows out of **InfluxDB 1.x** into **Parquet files on Google Cloud Storage**.

InfluxDB 1.x has no plugin system, so this runs beside the database: it reads through the standard InfluxQL HTTP API (`/query`) and uploads straight to GCS. Nothing is installed on the InfluxDB server.

- **Complete rows** – each point becomes one row: `time`, every tag, every field. Missing values are nulls.
- **Streaming** – chunked reads from InfluxDB, row-group-at-a-time Parquet encoding, resumable streamed uploads. Memory stays flat no matter how big the measurement is.
- **Exact values** – nanosecond timestamps and 64-bit integers are kept exact.
- **Nothing dropped quietly** – a field that changed type over the years (float in old shards, integer or string in new ones) is exported in full, one column per type. InfluxDB's own `SELECT *` leaves part of it out.
- **Resumable** – a small checkpoint per measurement lets the next run continue where the last one finished.
- **No partial files** – a GCS object appears only when its upload completes.

> Status: early (0.1). Every push is tested against real InfluxDB 1.8 and 1.7 servers (write, export, read the Parquet back, compare every value), including awkward names, tag/field name clashes, fields whose type differs between shards, points before 1970 and the int64 limits. See [ROADMAP.md](ROADMAP.md) for what is planned and [KNOWN_ISSUES.md](KNOWN_ISSUES.md) for what is not verified yet.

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
  onTypeConflict: 'split', // default; 'error' stops instead
  casts: [{ field: 'value', type: 'float' }], // optional; add `measurement` to limit it to one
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

### Fields whose type differs between shards

InfluxDB 1.x fixes a field's type per shard, not per measurement. If `value` was written as a float one week and as an integer (or a string, or a boolean) in a later shard, both are stored, and `SHOW FIELD KEYS` lists `value` once per type. A plain `SELECT *` then answers with one type only, the first of float, integer, string, boolean: integers are turned into floats (so integers beyond 2^53 lose digits), strings and booleans are left out, and a point that held nothing else disappears from the result. Checked on InfluxDB 1.8.10 and 1.7.11.

This package finds such fields before it exports, reports each one (a line on stderr from the command line, a `type-conflict` progress event from the library), and reads the measurement with every field named by type (`"value"::float, "value"::integer, …`) instead of `SELECT *`. What it writes is your choice:

| Choice | Result |
| --- | --- |
| default (`--on-type-conflict split`) | One column per type: `value_float`, `value_integer`, `value_string`, `value_boolean` (only the types the field really has). Each point fills exactly one of them. No value and no row is lost. |
| `--cast value=string` | One string column `value` holding every value as text (`1.5`, `9007199254740993`, `true`, …). No value and no row is lost. |
| `--cast value=float` | One DOUBLE column. Integers become floats (beyond 2^53 they are rounded). Strings and booleans become null. |
| `--cast value=integer` | One INT64 column. Floats are cut off at the decimal point by InfluxDB (`1.9` → `1`). Strings and booleans become null. |
| `--cast value=boolean` | One BOOLEAN column; everything else becomes null. |
| `--on-type-conflict error` | Nothing is exported. The error names every conflicting field. All measurements are checked before the first file is written. Fields that have a `--cast` do not count. |

Things to know:

- **Whole numbers land in the integer column.** When a field is both float and integer, InfluxDB answers both questions for every point (a float shard also answers as an integer, cut off; an integer shard also answers as a float), so the stored type is worked out from the two answers. A value with a fraction, or too large for int64, is a float. A whole number is written to `value_integer`, exactly, whichever way it was stored: `2.0` stored as a float and `2` stored as an integer cannot be told apart. `COALESCE(value_float, CAST(value_integer AS DOUBLE))` gives one numeric series back.
- **With a float, integer or boolean cast, a point whose only values became null has no row**, because InfluxDB does not return it. Use the default or a string cast to keep every row.
- `--cast` also works on a field without a conflict, and applies to that field name in every measurement (the library's `casts` can name one measurement). A cast for a field a measurement does not have is ignored.
- If another column already has the name (`value_float` is a field of its own), the new column gets a `_field` suffix: `value_float_field`.
- Files written with a conflict carry it in their metadata under `influx.type_conflicts`.
- The columns of a measurement change on the day a conflict first appears (`value` before, `value_float` and `value_integer` after). Query engines that merge schemas across files handle this; see the roadmap for schema drift.

**Empty windows.** A window with no points produces no file; the checkpoint still moves past it.

**Times before 1970** are exported like any other (`dt=1969-12-31/…`), and with `micros` or `millis` they round down, not towards zero.

**BigQuery note:** BigQuery reads nanosecond Parquet timestamps as plain integers. Use `--timestamp-unit micros` if you want a `TIMESTAMP` column there. Points closer together than a microsecond keep their own rows, but their times round to the same value.

## How it reads

For each measurement and window it sends:

```sql
SELECT * FROM "measurement" WHERE time >= <start> AND time < <end> GROUP BY *
```

with `chunked=true`, so InfluxDB streams the answer. The schema comes from `SHOW FIELD KEYS` and `SHOW TAG KEYS`. A measurement with a type conflict or a cast is read with every field named instead of `*` (`SELECT "a"::float, "value"::float, "value"::integer … GROUP BY *`); statements longer than 2,000 characters are sent in a POST body rather than the URL. By default the export stops at the last *finished* window, so a file is never written for a period that is still receiving points.

## Limits to know

- Fields of InfluxDB's optional unsigned integer type are not supported; the export stops with a message naming the field.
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
