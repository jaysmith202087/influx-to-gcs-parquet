import { createHash } from 'node:crypto'
import type { Destination } from './destination.js'
import { InfluxClient, InfluxError, type InfluxConnection, type MeasurementSchema } from './influx.js'
import { TYPE_PRECEDENCE } from './influx.js'
import { validateRetryOptions, validateTimeout, withRetry, type RetryInfo, type RetryOptions } from './retry.js'
import {
  ParquetFile,
  RowBuffer,
  floorDiv,
  parquetSchema,
  planMeasurement,
  type FieldCast,
  type TimestampUnit,
  type TypeConflict,
  type TypeConflictMode,
} from './parquet.js'

const NS_PER_MS = 1_000_000n
const HOUR_MS = 3_600_000
const DAY_MS = 24 * HOUR_MS

export interface ExportOptions {
  influx: InfluxConnection
  destination: Destination
  /** Measurements to export. Default: every measurement in the database. */
  measurements?: string[]
  /** Start of the range (inclusive). Default: the oldest point of each measurement. */
  from?: Date
  /** End of the range (exclusive). Default: now, rounded down to a whole window. */
  to?: Date
  /** Time span covered by one output file, in milliseconds. Default: one day. */
  windowMs?: number
  /** Prefix (folder) inside the destination. */
  prefix?: string
  /** Rows per Parquet row group. Bounds memory use. Default 50000. */
  rowGroupSize?: number
  /** Start a new file part after this many rows. Default 5,000,000. */
  maxRowsPerFile?: number
  /** Unit of the time column. Default 'nanos' (InfluxDB's native precision). */
  timestampUnit?: TimestampUnit
  /** Continue after the last window finished by an earlier run. Default false. */
  resume?: boolean
  /**
   * What to do with a field that has different types in different shards.
   * `split` (default) writes one column per type, `<field>_<type>`, so every
   * value is kept. `error` stops before anything is exported.
   */
  onTypeConflict?: TypeConflictMode
  /** Read these fields as one given type; see the README for what each cast keeps. */
  casts?: FieldCast[]
  /**
   * Retries with backoff for everything that talks to InfluxDB or to the
   * destination. A window that fails part way is started again from its
   * beginning. Default: 5 retries, waiting 0.5 s, 1 s, 2 s … up to 30 s.
   * `retries: 0` turns retries off. (`influx.retry`, when set, is used for
   * the small InfluxDB queries instead.)
   */
  retry?: Omit<RetryOptions, 'onRetry'>
  /**
   * How long InfluxDB may stay silent before a request is given up and
   * retried, in milliseconds. Short for `influx.timeoutMs`; default 300000.
   * The GCS upload has its own `timeoutMs` on `GcsDestination`.
   */
  timeoutMs?: number
  onProgress?: (event: ProgressEvent) => void
}

export type ProgressEvent =
  | { type: 'measurement-start'; measurement: string; schema: MeasurementSchema; from: Date; to: Date }
  | { type: 'file-complete'; measurement: string; file: ExportedFile }
  | { type: 'window-complete'; measurement: string; windowStart: Date; windowEnd: Date; rows: number }
  | { type: 'measurement-skip'; measurement: string; reason: string }
  | { type: 'type-conflict'; measurement: string; conflict: TypeConflict }
  /** A step failed and will be tried again after `delayMs`. `measurement` is missing for steps before the first measurement. */
  | ({ type: 'retry'; measurement?: string } & RetryInfo)

export interface ExportedFile {
  location: string
  path: string
  rows: number
  bytes: number
  windowStart: Date
}

export interface ExportResult {
  rows: number
  bytes: number
  files: ExportedFile[]
}

interface Checkpoint {
  measurement: string
  /** Every window ending at or before this time (ns since epoch) is exported. */
  completedThroughNs: string
  updatedAt: string
}

const MAX_SEGMENT_LENGTH = 120

/**
 * Turn a database or measurement name into one safe path segment.
 *
 * Names made only of letters, digits and `. _ = -` are used as they are.
 * Anything else has its other characters replaced by `_` and gets a short
 * hash of the original name appended, so that two different names (say
 * `a/b` and `a b`) can never share a folder or a checkpoint. Names that are
 * empty, only dots (`..` would climb out of the folder) or very long are
 * treated the same way.
 */
export function safeSegment(name: string): string {
  const cleaned = name.replace(/[^A-Za-z0-9._=-]/g, '_')
  if (cleaned === name && name.length <= MAX_SEGMENT_LENGTH && !/^\.*$/.test(name)) return name
  const hash = createHash('sha256').update(name).digest('hex').slice(0, 8)
  const stem = cleaned.replace(/^\.+/, '').slice(0, MAX_SEGMENT_LENGTH)
  return `${stem || '_'}-${hash}`
}

function joinPath(...parts: string[]): string {
  return parts
    .map((p) => p.replace(/^\/+|\/+$/g, ''))
    .filter(Boolean)
    .join('/')
}

function toNs(date: Date): bigint {
  return BigInt(date.getTime()) * NS_PER_MS
}

function toDate(ns: bigint): Date {
  return new Date(Number(floorDiv(ns, NS_PER_MS)))
}

/** Round down to a multiple of `windowNs` since the epoch (works for negatives). */
function floorTo(ns: bigint, windowNs: bigint): bigint {
  const rem = ((ns % windowNs) + windowNs) % windowNs
  return ns - rem
}

/**
 * Export InfluxDB 1.x measurements to Parquet files, one file per measurement
 * per time window, streaming so memory stays bounded by one row group.
 */
export async function exportToParquet(options: ExportOptions): Promise<ExportResult> {
  validateRetryOptions(options.retry)
  validateRetryOptions(options.influx.retry)
  validateTimeout(options.timeoutMs)
  validateTimeout(options.influx.timeoutMs)
  const { signal } = options.influx
  /** The measurement being worked on, for retry events. */
  let current: string | undefined
  const retry: RetryOptions = {
    ...options.retry,
    onRetry: (info) => options.onProgress?.({ type: 'retry', ...(current === undefined ? {} : { measurement: current }), ...info }),
  }
  const client = new InfluxClient({
    ...options.influx,
    timeoutMs: options.influx.timeoutMs ?? options.timeoutMs,
    retry: options.influx.retry ? { ...options.influx.retry, onRetry: options.influx.retry.onRetry ?? retry.onRetry } : retry,
  })
  const windowMs = options.windowMs ?? DAY_MS
  if (!Number.isInteger(windowMs) || windowMs <= 0) throw new Error('windowMs must be a positive whole number')
  const windowNs = BigInt(windowMs) * NS_PER_MS
  const rowGroupSize = options.rowGroupSize ?? 50_000
  const maxRowsPerFile = options.maxRowsPerFile ?? 5_000_000
  const unit = options.timestampUnit ?? 'nanos'
  const { destination } = options
  const base = joinPath(options.prefix ?? '', safeSegment(options.influx.database))
  if ((await client.databaseExists()) === false) {
    throw new InfluxError(`database not found: ${options.influx.database}`)
  }
  const rp = options.influx.retentionPolicy
  if (rp && (await client.retentionPolicyExists(rp)) === false) {
    throw new InfluxError(`retention policy not found: ${rp} (database ${options.influx.database})`)
  }
  const planOptions = { onTypeConflict: options.onTypeConflict ?? 'split', casts: options.casts ?? [] }
  if (planOptions.onTypeConflict !== 'split' && planOptions.onTypeConflict !== 'error') {
    throw new Error('onTypeConflict must be "split" or "error"')
  }
  for (const cast of planOptions.casts) {
    if (!cast.field || !TYPE_PRECEDENCE.includes(cast.type)) {
      throw new Error(`invalid cast for field ${JSON.stringify(cast.field)}: type must be float, integer, string or boolean`)
    }
  }
  const measurements = options.measurements?.length ? options.measurements : await client.listMeasurements()
  const result: ExportResult = { rows: 0, bytes: 0, files: [] }

  // In `error` mode every measurement is checked before the first file is
  // written, so a conflict cannot stop the export half way.
  const described = new Map<string, MeasurementSchema>()
  if (planOptions.onTypeConflict === 'error') {
    for (const measurement of measurements) {
      const schema = await client.describeMeasurement(measurement)
      planMeasurement(schema, planOptions)
      described.set(measurement, schema)
    }
  }

  for (const measurement of measurements) {
    current = measurement
    const folder = joinPath(base, safeSegment(measurement))
    const checkpointPath = joinPath(base, '_checkpoints', `${safeSegment(measurement)}.json`)

    const schema = described.get(measurement) ?? (await client.describeMeasurement(measurement))
    if (schema.fields.length === 0) {
      options.onProgress?.({ type: 'measurement-skip', measurement, reason: 'no fields found' })
      continue
    }
    const plan = planMeasurement(schema, planOptions)
    const { columns } = plan
    const fileSchema = parquetSchema(columns, unit)
    for (const conflict of plan.conflicts) options.onProgress?.({ type: 'type-conflict', measurement, conflict })

    let start: bigint
    if (options.from) {
      start = toNs(options.from)
    } else {
      const first = await client.edgeTime(measurement, 'first', plan.select)
      if (first === null) {
        options.onProgress?.({ type: 'measurement-skip', measurement, reason: 'no points found' })
        continue
      }
      start = first
    }
    start = floorTo(start, windowNs)
    // By default only export windows that are already over, so a file is
    // never written for a window that is still receiving points.
    const end = options.to ? toNs(options.to) : floorTo(toNs(new Date()), windowNs)

    if (options.resume) {
      const saved = await withRetry(`reading checkpoint ${destination.describe(checkpointPath)}`, () => destination.readText(checkpointPath), retry, signal)
      if (saved) {
        const done = BigInt((JSON.parse(saved) as Checkpoint).completedThroughNs)
        if (done > start) start = done
      }
    }
    if (start >= end) {
      options.onProgress?.({ type: 'measurement-skip', measurement, reason: 'nothing new to export' })
      continue
    }
    options.onProgress?.({ type: 'measurement-start', measurement, schema, from: toDate(start), to: toDate(end) })

    for (let windowStart = start; windowStart < end; windowStart += windowNs) {
      const windowEnd = windowStart + windowNs < end ? windowStart + windowNs : end
      const startDate = toDate(windowStart)
      const iso = startDate.toISOString()
      const stamp = iso.replace(/[-:]/g, '').replace(/\.\d+Z$/, 'Z')
      const dir = joinPath(folder, `dt=${iso.slice(0, 10)}`)
      const describeWindow = `${measurement} ${iso}`
      /** Parts published by tries of this window that later failed. */
      const leftovers = new Set<string>()

      // One try at the whole window. Nothing is added to the result and no
      // event is sent until the window is complete, so a try that fails part
      // way leaves no trace in either.
      const attempt = async (): Promise<{ files: ExportedFile[]; rows: number }> => {
        const buffer = new RowBuffer(columns, unit, plan.width)
        const files: ExportedFile[] = []
        let file: ParquetFile | undefined
        let filePath = ''
        let windowRows = 0

        const finishFile = async () => {
          if (!file) return
          await file.close()
          leftovers.add(filePath)
          files.push({
            location: destination.describe(filePath),
            path: filePath,
            rows: file.rows,
            bytes: file.bytesWritten,
            windowStart: startDate,
          })
          file = undefined
        }

        const flush = async () => {
          if (buffer.length === 0) return
          if (!file) {
            filePath = joinPath(dir, `${safeSegment(measurement)}-${stamp}-${String(files.length).padStart(4, '0')}.parquet`)
            const sink = await destination.openWrite(filePath, 'application/vnd.apache.parquet')
            file = new ParquetFile(sink, fileSchema, {
              'influx.database': options.influx.database,
              'influx.measurement': measurement,
              'influx.window_start': iso,
              'influx.window_end': toDate(windowEnd).toISOString(),
              'influx.tags': JSON.stringify(schema.tags),
              ...(plan.conflicts.length ? { 'influx.type_conflicts': JSON.stringify(plan.conflicts) } : {}),
            })
          }
          await file.writeRowGroup(buffer.take())
          if (file.rows >= maxRowsPerFile) await finishFile()
        }

        try {
          for await (const series of client.selectWindow(measurement, windowStart, windowEnd, plan.select)) {
            windowRows += buffer.addSeries(series)
            if (buffer.length >= rowGroupSize) await flush()
          }
          await flush()
          await finishFile()
        } catch (err) {
          await (file as ParquetFile | undefined)?.abort().catch(() => {})
          throw err
        }
        return { files, rows: windowRows }
      }

      const done = await withRetry(`window ${describeWindow}`, attempt, retry, signal)
      const windowRows = done.rows

      // A failed try may have published more parts than the try that
      // worked wrote again (only if the data changed in between). Such a
      // part would double its rows, so it has to go before the checkpoint
      // moves on.
      for (const file of done.files) leftovers.delete(file.path)
      for (const path of leftovers) {
        if (!destination.remove) {
          throw new Error(
            `${destination.describe(path)} was written by a failed try of window ${describeWindow} and is not part of the finished export; ` +
              'delete it by hand (this destination has no remove()) and run again with resume.',
          )
        }
        await withRetry(`deleting ${destination.describe(path)}`, () => destination.remove!(path), retry, signal)
      }
      for (const exported of done.files) {
        result.files.push(exported)
        result.rows += exported.rows
        result.bytes += exported.bytes
        options.onProgress?.({ type: 'file-complete', measurement, file: exported })
      }

      const checkpoint: Checkpoint = {
        measurement,
        completedThroughNs: windowEnd.toString(),
        updatedAt: new Date().toISOString(),
      }
      const checkpointText = JSON.stringify(checkpoint, null, 2)
      await withRetry(
        `writing checkpoint ${destination.describe(checkpointPath)}`,
        () => destination.writeText(checkpointPath, checkpointText),
        retry,
        signal,
      )
      options.onProgress?.({
        type: 'window-complete',
        measurement,
        windowStart: startDate,
        windowEnd: toDate(windowEnd),
        rows: windowRows,
      })
    }
  }
  return result
}

/** Parse "1d", "6h", "30m" into milliseconds. */
export function parseWindow(text: string): number {
  const match = /^(\d+)\s*([dhm])$/.exec(text.trim())
  if (!match) throw new Error(`Invalid window "${text}". Use forms like 1d, 6h or 30m.`)
  const unitMs = { d: DAY_MS, h: HOUR_MS, m: 60_000 }[match[2] as 'd' | 'h' | 'm']
  const ms = Number(match[1]) * unitMs
  if (ms <= 0) throw new Error('Window must be greater than zero')
  return ms
}
