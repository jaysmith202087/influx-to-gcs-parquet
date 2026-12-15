#!/usr/bin/env node
import { parseArgs } from 'node:util'
import { GcsDestination, LocalDestination, type Destination } from './destination.js'
import { exportToParquet, parseWindow } from './export.js'
import type { InfluxFieldType } from './influx.js'
import type { FieldCast, TimestampUnit } from './parquet.js'

const HELP = `influx-to-gcs-parquet — stream InfluxDB 1.x rows to Parquet on Google Cloud Storage

Usage:
  influx-to-gcs-parquet --url http://localhost:8086 --database mydb --bucket my-bucket [options]

InfluxDB:
  --url <url>              InfluxDB base URL (or INFLUX_URL)
  --database <name>        Database to export (or INFLUX_DATABASE)
  --retention-policy <rp>  Retention policy (default: the database default)
  --measurement <name>     Measurement to export; repeat for several (default: all)
  --chunk-size <n>         Points per InfluxDB response chunk (default 10000)
  --on-type-conflict <m>   A field with different types in different shards:
                           split = one column per type, <field>_<type> (default)
                           error = stop before exporting anything
  --cast <field>=<type>    Read a field as float, integer, string or boolean;
                           repeat for several fields
  Credentials come from INFLUX_USERNAME and INFLUX_PASSWORD.

Range:
  --from <time>            Start, e.g. 2024-01-01 or 2024-01-01T00:00:00Z (default: oldest point)
  --to <time>              End, exclusive (default: now, rounded down to a whole window)
  --window <span>          Time covered by each file: 1d, 6h, 30m (default 1d)
  --resume                 Continue after the last window a previous run finished

Output:
  --bucket <name>          GCS bucket (uses Application Default Credentials)
  --key-file <path>        Service account key file for GCS
  --project <id>           GCP project id
  --out-dir <path>         Write to a local folder instead of GCS
  --prefix <path>          Folder inside the bucket or out-dir
  --timestamp-unit <unit>  nanos | micros | millis (default nanos)
  --row-group-size <n>     Rows per row group (default 50000)
  --max-rows-per-file <n>  Rows before a new file part starts (default 5000000)

  --quiet                  Only print the final summary
  --help
`

function fail(message: string): never {
  console.error(`Error: ${message}\n\nRun with --help for usage.`)
  process.exit(2)
}

function wholeNumber(value: string | undefined, flag: string): number | undefined {
  if (value === undefined) return undefined
  const n = Number(value)
  if (!Number.isInteger(n) || n <= 0) fail(`--${flag} must be a positive whole number`)
  return n
}

function time(value: string | undefined, flag: string): Date | undefined {
  if (value === undefined) return undefined
  const date = new Date(/^\d{4}-\d{2}-\d{2}$/.test(value) ? `${value}T00:00:00Z` : value)
  if (Number.isNaN(date.getTime())) fail(`--${flag} is not a valid time: ${value}`)
  return date
}

async function main() {
  const { values } = parseArgs({
    options: {
      url: { type: 'string' },
      database: { type: 'string' },
      'retention-policy': { type: 'string' },
      measurement: { type: 'string', multiple: true },
      'chunk-size': { type: 'string' },
      'on-type-conflict': { type: 'string' },
      cast: { type: 'string', multiple: true },
      from: { type: 'string' },
      to: { type: 'string' },
      window: { type: 'string' },
      resume: { type: 'boolean' },
      bucket: { type: 'string' },
      'key-file': { type: 'string' },
      project: { type: 'string' },
      'out-dir': { type: 'string' },
      prefix: { type: 'string' },
      'timestamp-unit': { type: 'string' },
      'row-group-size': { type: 'string' },
      'max-rows-per-file': { type: 'string' },
      quiet: { type: 'boolean' },
      help: { type: 'boolean', short: 'h' },
    },
  })
  if (values.help) {
    console.log(HELP)
    return
  }

  const url = values.url ?? process.env.INFLUX_URL
  const database = values.database ?? process.env.INFLUX_DATABASE
  if (!url) fail('--url is required')
  if (!database) fail('--database is required')
  if (values.bucket && values['out-dir']) fail('use either --bucket or --out-dir, not both')

  let destination: Destination
  if (values.bucket) {
    destination = new GcsDestination({
      bucket: values.bucket,
      storageOptions: {
        ...(values['key-file'] ? { keyFilename: values['key-file'] } : {}),
        ...(values.project ? { projectId: values.project } : {}),
      },
    })
  } else if (values['out-dir']) {
    destination = new LocalDestination(values['out-dir'])
  } else {
    fail('--bucket (or --out-dir) is required')
  }

  const unit = values['timestamp-unit'] as TimestampUnit | undefined
  if (unit !== undefined && !['nanos', 'micros', 'millis'].includes(unit)) {
    fail('--timestamp-unit must be nanos, micros or millis')
  }
  const mode = values['on-type-conflict']
  if (mode !== undefined && mode !== 'split' && mode !== 'error') fail('--on-type-conflict must be split or error')
  const casts: FieldCast[] = (values.cast ?? []).map((text) => {
    // Field names may contain "=", types never do.
    const at = text.lastIndexOf('=')
    const type = text.slice(at + 1)
    if (at <= 0 || !['float', 'integer', 'string', 'boolean'].includes(type)) {
      fail(`--cast must look like <field>=<float|integer|string|boolean>, got: ${text}`)
    }
    return { field: text.slice(0, at), type: type as InfluxFieldType }
  })
  const log = values.quiet ? () => {} : (line: string) => console.error(line)

  const result = await exportToParquet({
    influx: {
      url,
      database,
      retentionPolicy: values['retention-policy'],
      username: process.env.INFLUX_USERNAME,
      password: process.env.INFLUX_PASSWORD,
      chunkSize: wholeNumber(values['chunk-size'], 'chunk-size'),
    },
    destination,
    measurements: values.measurement,
    from: time(values.from, 'from'),
    to: time(values.to, 'to'),
    windowMs: values.window ? parseWindow(values.window) : undefined,
    prefix: values.prefix,
    timestampUnit: unit,
    rowGroupSize: wholeNumber(values['row-group-size'], 'row-group-size'),
    maxRowsPerFile: wholeNumber(values['max-rows-per-file'], 'max-rows-per-file'),
    resume: values.resume,
    onTypeConflict: mode,
    casts,
    onProgress(event) {
      if (event.type === 'measurement-start') {
        log(`${event.measurement}: ${event.from.toISOString()} → ${event.to.toISOString()}`)
      } else if (event.type === 'file-complete') {
        log(`  ${event.file.location}  ${event.file.rows} rows, ${event.file.bytes} bytes`)
      } else if (event.type === 'type-conflict') {
        const { field, types, columns, castTo } = event.conflict
        // Always shown: the output differs from what a plain SELECT returns.
        console.error(
          `${event.measurement}: field "${field}" is ${types.join(' and ')} in different shards; ` +
            (castTo ? `read as ${castTo} (--cast)` : `written as columns ${columns.join(', ')}`),
        )
      } else if (event.type === 'measurement-skip') {
        log(`${event.measurement}: skipped (${event.reason})`)
      }
    },
  })
  console.log(`Exported ${result.rows} rows in ${result.files.length} files (${result.bytes} bytes).`)
}

main().catch((err: unknown) => {
  console.error(`Error: ${err instanceof Error ? err.message : String(err)}`)
  process.exit(1)
})
