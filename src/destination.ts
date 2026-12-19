import { createWriteStream, type WriteStream } from 'node:fs'
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import type { Writable } from 'node:stream'
import { DEFAULT_TIMEOUT_MS, describeNetworkError, httpStatus, isAbort, isRetryable, isRetryableStatus, validateTimeout } from './retry.js'

/** An open object being written. Nothing is visible until close() resolves. */
export interface ObjectSink {
  write(bytes: Uint8Array): Promise<void>
  close(): Promise<void>
  /** Discard the partial object. */
  abort(): Promise<void>
}

/** Where Parquet files and the small checkpoint files go. */
export interface Destination {
  /** Human-readable location of a path, used in results and logs. */
  describe(path: string): string
  openWrite(path: string, contentType: string): Promise<ObjectSink>
  readText(path: string): Promise<string | null>
  writeText(path: string, text: string): Promise<void>
  /**
   * Delete an object; a missing one is not an error. Only used to clear away
   * file parts left by a failed try of a window that the successful try did
   * not write again. Optional for custom destinations.
   */
  remove?(path: string): Promise<void>
}

/** A failed read or write at the destination, with a message that says what to do about it. */
export class DestinationError extends Error {
  /** Whether the same step may work a moment later. */
  readonly retryable: boolean
  /** HTTP status from the storage service, when there was one. */
  readonly status?: number

  constructor(message: string, details: { retryable?: boolean; status?: number; cause?: unknown } = {}) {
    super(message, details.cause === undefined ? undefined : { cause: details.cause })
    this.name = 'DestinationError'
    this.retryable = details.retryable ?? false
    if (details.status !== undefined) this.status = details.status
  }
}

/**
 * Wrap a Node writable with backpressure and error propagation.
 * `explain` turns a raw stream error into the error callers see. With
 * `stallMs`, a stream that accepts nothing (or does not finish) for that
 * long is destroyed and reported, instead of hanging the export for ever.
 */
function writableSink(
  stream: Writable,
  onAbort: () => Promise<void>,
  onClose?: () => Promise<void>,
  explain: (err: unknown) => Error = (err) => err as Error,
  stallMs?: number,
  stalled?: (what: string) => Error,
): ObjectSink {
  let failure: Error | undefined
  stream.on('error', (err) => {
    failure ??= explain(err)
  })
  const finished = new Promise<void>((resolve, reject) => {
    stream.once('finish', resolve)
    stream.once('error', (err) => reject(failure ?? explain(err)))
  })
  finished.catch(() => {})
  /** Wait for `promise`, but not longer than the stall limit. */
  const guarded = async (promise: Promise<void>, what: string) => {
    if (!stallMs || !stalled) return promise
    let timer: ReturnType<typeof setTimeout> | undefined
    try {
      await Promise.race([
        promise,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            failure ??= stalled(what)
            stream.destroy()
            reject(failure)
          }, stallMs)
        }),
      ])
    } finally {
      clearTimeout(timer)
    }
  }
  return {
    async write(bytes) {
      if (failure) throw failure
      if (!stream.write(bytes)) {
        await guarded(
          new Promise<void>((resolve, reject) => {
            const onDrain = () => {
              stream.off('error', onError)
              resolve()
            }
            const onError = (err: Error) => {
              stream.off('drain', onDrain)
              reject(failure ?? explain(err))
            }
            stream.once('drain', onDrain)
            stream.once('error', onError)
          }),
          'accepted no data',
        )
      }
    },
    async close() {
      if (failure) throw failure
      stream.end()
      await guarded(finished, 'did not finish')
      await onClose?.()
    },
    async abort() {
      stream.destroy()
      await onAbort()
    },
  }
}

export interface GcsDestinationOptions {
  bucket: string
  /** Options passed to `new Storage()` (projectId, keyFilename, credentials…). */
  storageOptions?: Record<string, unknown>
  /** Bring your own Storage instance instead. */
  storage?: unknown
  /**
   * How long an upload may make no progress, in milliseconds, before it is
   * given up (and, inside `exportToParquet`, started again). Default 300000
   * (5 minutes).
   */
  timeoutMs?: number
  /**
   * Base URL of a server that speaks the Cloud Storage JSON API instead of
   * Google's, such as an emulator (`http://localhost:4443` for
   * fake-gcs-server). Defaults to the STORAGE_EMULATOR_HOST environment
   * variable. With an endpoint set, no Google credentials are looked up or
   * sent unless `storageOptions` names some.
   */
  endpoint?: string
}

/** Downloads fail with Google's whole JSON error document as the message; take its sentence. */
function googleMessage(raw: string): string {
  if (!raw.startsWith('{')) return raw
  try {
    const message = (JSON.parse(raw) as { error?: { message?: unknown } }).error?.message
    return typeof message === 'string' && message ? message : raw
  } catch {
    return raw
  }
}

/** storageOptions keys that mean "sign in with this". */
const CREDENTIAL_OPTIONS = ['keyFilename', 'keyFile', 'credentials', 'authClient', 'apiKey', 'useAuthWithCustomEndpoint']

/**
 * What @google-cloud/storage says when an upload breaks after it has
 * started. It comes as a plain Error with the HTTP status or the network
 * error code only in the text:
 *   "Retry limit exceeded - status: 503 - …"
 *   "Retry limit exceeded - request to … failed, reason: read ECONNRESET - code: ECONNRESET"
 */
function brokenUpload(message: string): { status?: number; code?: string } | undefined {
  if (!/^Retry (?:total time )?limit exceeded\b/.test(message)) return undefined
  const status = /(?:^| - )status: (\d{3})\b/.exec(message)
  const code = /(?:^| - )code: ([A-Z][A-Z0-9_]+)\b/.exec(message) ?? /\b(E[A-Z]{3,}|UND_ERR_[A-Z_]+)\b/.exec(message)
  return { ...(status ? { status: Number(status[1]) } : {}), ...(code ? { code: code[1]! } : {}) }
}

/**
 * Google Cloud Storage. Uploads are resumable and streamed; an object only
 * appears in the bucket once its upload completes, so readers never see a
 * partial Parquet file. The storage client checks each finished upload
 * against a CRC32C checksum of what was sent.
 *
 * The storage client's own retries are turned off (unless you pass your own
 * `storage` or `storageOptions.retryOptions`): `exportToParquet` retries
 * every step itself, reports each try and honours its `retry` settings,
 * and two layers of retries would multiply.
 *
 * Failures come out as DestinationError: a missing bucket, missing
 * permissions and missing credentials say so in plain words; dropped
 * connections and 408/429/5xx answers are marked `retryable`.
 */
export class GcsDestination implements Destination {
  private bucketHandle: Promise<import('@google-cloud/storage').Bucket> | undefined

  constructor(private readonly options: GcsDestinationOptions) {
    validateTimeout(options.timeoutMs)
  }

  private bucket() {
    this.bucketHandle ??= (async () => {
      const { Storage } = await import('@google-cloud/storage')
      let storage = this.options.storage as import('@google-cloud/storage').Storage | undefined
      if (!storage) {
        const given = this.options.storageOptions ?? {}
        const endpoint = this.options.endpoint ?? (given.apiEndpoint === undefined ? process.env.STORAGE_EMULATOR_HOST : undefined)
        const anonymous = endpoint && !CREDENTIAL_OPTIONS.some((key) => given[key] !== undefined)
        storage = new Storage({
          retryOptions: { autoRetry: false },
          ...(endpoint ? { apiEndpoint: endpoint, projectId: 'none' } : {}),
          // The client signs every request but resumable uploads even for a
          // custom endpoint. An API key is the one way to sign in that
          // looks nothing up; emulators ignore the header it adds.
          ...(anonymous ? { apiKey: 'none' } : {}),
          ...given,
        } as ConstructorParameters<typeof Storage>[0])
      }
      return storage.bucket(this.options.bucket)
    })()
    return this.bucketHandle
  }

  describe(path: string) {
    return `gs://${this.options.bucket}/${path}`
  }

  /** Say what a failed GCS call means. `action` is "write", "read" or "delete". */
  private explain(err: unknown, action: string, path: string): Error {
    if (err instanceof DestinationError || isAbort(err)) return err as Error
    const { bucket } = this.options
    const target = this.describe(path)
    // Not everything the client throws is an Error: a refusal in the middle
    // of an upload arrives as Google's bare { code, message } object.
    const raw =
      err instanceof Error
        ? err.message
        : typeof (err as { message?: unknown } | null)?.message === 'string'
          ? (err as { message: string }).message
          : String(err)
    const broken = brokenUpload(raw)
    const status = httpStatus(err) ?? broken?.status
    const said = googleMessage(raw).replace(/\s+/g, ' ').trim().slice(0, 300)
    if (/could not load the default credentials|could not refresh access token|invalid_grant|no such file.*key|ENOENT.*\.json/i.test(raw)) {
      return new DestinationError(
        `no usable Google credentials for ${target}: ${said}. ` +
          'Run "gcloud auth application-default login", set GOOGLE_APPLICATION_CREDENTIALS, or pass --key-file.',
        { status, cause: err },
      )
    }
    if (/unable to detect a project id/i.test(raw)) {
      return new DestinationError(`Google Cloud project unknown for ${target}: ${said}. Pass --project (projectId) or set GOOGLE_CLOUD_PROJECT.`, {
        status,
        cause: err,
      })
    }
    if (status === 401) {
      return new DestinationError(
        `Google Cloud Storage rejected the credentials (HTTP 401) for ${target}: ${said}. ` +
          'Check which account is in use (gcloud auth application-default login, GOOGLE_APPLICATION_CREDENTIALS or --key-file).',
        { status, cause: err },
      )
    }
    if (status === 403) {
      return new DestinationError(
        `not allowed to ${action} ${target} (HTTP 403): ${said}. ` +
          `The account needs storage.objects.create, storage.objects.get and storage.objects.delete on bucket ${bucket} ` +
          '(for example the Storage Object User role).',
        { status, cause: err },
      )
    }
    if (status === 404) {
      return new DestinationError(`cannot ${action} ${target} (HTTP 404): bucket ${bucket} was not found. Check the bucket name and project.`, {
        status,
        cause: err,
      })
    }
    if (status !== undefined) {
      return new DestinationError(`Google Cloud Storage HTTP ${status} on ${action} of ${target}: ${said}`, {
        status,
        retryable: isRetryableStatus(status),
        cause: err,
      })
    }
    // An upload that broke after it started: nothing of it is visible in the
    // bucket, and the whole window is written again.
    if (broken) {
      const code = broken.code ? { code: broken.code } : err
      return new DestinationError(`lost the connection to Google Cloud Storage on ${action} of ${target}: ${describeNetworkError(code)}`, {
        retryable: true,
        cause: err,
      })
    }
    // The client found that what arrived is not what was sent, and deleted it.
    if ((err as { code?: unknown } | null)?.code === 'FILE_NO_UPLOAD') {
      return new DestinationError(`upload of ${target} arrived damaged (checksum mismatch) and was deleted: ${said}`, { retryable: true, cause: err })
    }
    const retryable = isRetryable(err)
    return new DestinationError(
      retryable ? `lost the connection to Google Cloud Storage on ${action} of ${target}: ${describeNetworkError(err)}` : `could not ${action} ${target}: ${said}`,
      { retryable, cause: err },
    )
  }

  async openWrite(path: string, contentType: string) {
    const timeoutMs = this.options.timeoutMs ?? DEFAULT_TIMEOUT_MS
    let stream: Writable
    try {
      const file = (await this.bucket()).file(path)
      stream = file.createWriteStream({ resumable: true, contentType })
    } catch (err) {
      throw this.explain(err, 'write', path)
    }
    return writableSink(
      stream,
      async () => {},
      undefined,
      (err) => this.explain(err, 'write', path),
      timeoutMs,
      (what) =>
        new DestinationError(`upload of ${this.describe(path)} ${what} for ${Math.round(timeoutMs / 100) / 10} s; gave it up`, {
          retryable: true,
        }),
    )
  }

  async readText(path: string) {
    try {
      const file = (await this.bucket()).file(path)
      const [contents] = await file.download()
      return contents.toString('utf8')
    } catch (err) {
      // A missing object is the normal "no checkpoint yet". A missing bucket
      // is also a 404, but says so in its message.
      if (httpStatus(err) === 404 && !/bucket does not exist/i.test(err instanceof Error ? err.message : '')) return null
      throw this.explain(err, 'read', path)
    }
  }

  async writeText(path: string, text: string) {
    try {
      const file = (await this.bucket()).file(path)
      await file.save(text, { contentType: 'application/json', resumable: false })
    } catch (err) {
      throw this.explain(err, 'write', path)
    }
  }

  async remove(path: string) {
    try {
      const file = (await this.bucket()).file(path)
      await file.delete({ ignoreNotFound: true })
    } catch (err) {
      if (httpStatus(err) === 404) return
      throw this.explain(err, 'delete', path)
    }
  }
}

/** Local directory. Handy for testing and for uploading with another tool. */
export class LocalDestination implements Destination {
  constructor(private readonly root: string) {}

  describe(path: string) {
    return join(this.root, path)
  }

  async openWrite(path: string) {
    const target = join(this.root, path)
    const partial = `${target}.partial`
    await mkdir(dirname(target), { recursive: true })
    const stream: WriteStream = createWriteStream(partial)
    return writableSink(
      stream,
      () => rm(partial, { force: true }),
      () => rename(partial, target),
    )
  }

  async readText(path: string) {
    try {
      return await readFile(join(this.root, path), 'utf8')
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null
      throw err
    }
  }

  async writeText(path: string, text: string) {
    const target = join(this.root, path)
    await mkdir(dirname(target), { recursive: true })
    await writeFile(target, text)
  }

  async remove(path: string) {
    await rm(join(this.root, path), { force: true })
  }
}
