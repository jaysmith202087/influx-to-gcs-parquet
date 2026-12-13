import { createWriteStream, type WriteStream } from 'node:fs'
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import type { Writable } from 'node:stream'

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
}

/** Wrap a Node writable with backpressure and error propagation. */
function writableSink(stream: Writable, onAbort: () => Promise<void>, onClose?: () => Promise<void>): ObjectSink {
  let failure: Error | undefined
  stream.on('error', (err) => {
    failure = err
  })
  const finished = new Promise<void>((resolve, reject) => {
    stream.once('finish', resolve)
    stream.once('error', reject)
  })
  finished.catch(() => {})
  return {
    async write(bytes) {
      if (failure) throw failure
      if (!stream.write(bytes)) {
        await new Promise<void>((resolve, reject) => {
          const onDrain = () => {
            stream.off('error', onError)
            resolve()
          }
          const onError = (err: Error) => {
            stream.off('drain', onDrain)
            reject(err)
          }
          stream.once('drain', onDrain)
          stream.once('error', onError)
        })
      }
    },
    async close() {
      if (failure) throw failure
      stream.end()
      await finished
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
}

/**
 * Google Cloud Storage. Uploads are resumable and streamed; an object only
 * appears in the bucket once its upload completes, so readers never see a
 * partial Parquet file.
 */
export class GcsDestination implements Destination {
  private bucketHandle: Promise<import('@google-cloud/storage').Bucket> | undefined

  constructor(private readonly options: GcsDestinationOptions) {}

  private bucket() {
    this.bucketHandle ??= (async () => {
      const { Storage } = await import('@google-cloud/storage')
      const storage =
        (this.options.storage as import('@google-cloud/storage').Storage | undefined) ??
        new Storage(this.options.storageOptions)
      return storage.bucket(this.options.bucket)
    })()
    return this.bucketHandle
  }

  describe(path: string) {
    return `gs://${this.options.bucket}/${path}`
  }

  async openWrite(path: string, contentType: string) {
    const file = (await this.bucket()).file(path)
    const stream = file.createWriteStream({ resumable: true, contentType })
    return writableSink(stream, async () => {})
  }

  async readText(path: string) {
    const file = (await this.bucket()).file(path)
    try {
      const [contents] = await file.download()
      return contents.toString('utf8')
    } catch (err) {
      if ((err as { code?: number }).code === 404) return null
      throw err
    }
  }

  async writeText(path: string, text: string) {
    const file = (await this.bucket()).file(path)
    await file.save(text, { contentType: 'application/json', resumable: false })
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
}
