import { connect, createServer, type Socket } from 'node:net'
import type { AddressInfo } from 'node:net'

/**
 * A TCP proxy that sits between the exporter and a server (InfluxDB or
 * Cloud Storage, real or simulated) and cuts the connection in the middle of
 * an exchange. The first `times` requests whose text contains `match` get
 * `afterBytes` bytes of answer, then both sides are closed. With
 * `afterRequestBytes` the cut comes earlier, while the request is still
 * being sent: that many bytes after the matching text are passed on, the
 * rest never arrives.
 *
 * Cloud Storage answers the start of an upload with the address to send the
 * data to. That address is rewritten to the proxy's own, so the upload
 * itself comes through here as well.
 */
export async function startFaultProxy(
  upstreamUrl: string,
  fault: { match: string; afterBytes?: number; afterRequestBytes?: number; times?: number },
) {
  const upstream = new URL(upstreamUrl)
  let remaining = fault.times ?? 1
  let cuts = 0
  let matched = 0
  const sockets = new Set<Socket>()
  const upstreamHosts = [upstream.host, `localhost:${upstream.port}`, `0.0.0.0:${upstream.port}`]
  let ownHost = ''
  /** Point upload addresses in response headers at the proxy. */
  const rewrite = (data: Buffer): Buffer => {
    if (!data.subarray(0, 5).equals(Buffer.from('HTTP/'))) return data
    const headEnd = data.indexOf('\r\n\r\n')
    const head = data.subarray(0, headEnd === -1 ? data.length : headEnd).toString('latin1')
    let changed = head
    for (const host of upstreamHosts) changed = changed.replace(new RegExp(`^(location: https?://)${host.replace(/\./g, '\\.')}`, 'im'), `$1${ownHost}`)
    return changed === head ? data : Buffer.concat([Buffer.from(changed, 'latin1'), data.subarray(head.length)])
  }
  const server = createServer((client) => {
    const server = connect(Number(upstream.port || 80), upstream.hostname)
    sockets.add(client).add(server)
    let budget: number | undefined
    const drop = () => {
      client.destroy()
      server.destroy()
      sockets.delete(client)
      sockets.delete(server)
    }
    let requestBudget: number | undefined
    client.on('data', (data: Buffer) => {
      if (requestBudget !== undefined) {
        if (data.length < requestBudget) {
          requestBudget -= data.length
          return void server.write(data)
        }
        cuts++
        return void server.write(data.subarray(0, requestBudget), drop)
      }
      const at = data.indexOf(fault.match)
      if (at !== -1) {
        matched++
        if (remaining > 0) {
          remaining--
          if (fault.afterRequestBytes !== undefined) {
            const keep = at + fault.match.length + fault.afterRequestBytes
            if (data.length >= keep) {
              cuts++
              return void server.write(data.subarray(0, keep), drop)
            }
            requestBudget = keep - data.length
          } else {
            budget = fault.afterBytes ?? 0
          }
        }
      }
      server.write(data)
    })
    server.on('data', (data: Buffer) => {
      if (budget === undefined) return void client.write(rewrite(data))
      if (data.length < budget) {
        budget -= data.length
        return void client.write(data)
      }
      cuts++
      client.write(data.subarray(0, budget), drop)
    })
    client.on('end', () => server.end())
    server.on('end', () => client.end())
    client.on('error', drop)
    server.on('error', drop)
    client.on('close', drop)
    server.on('close', drop)
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const { port } = server.address() as AddressInfo
  ownHost = `127.0.0.1:${port}`
  return {
    url: `http://127.0.0.1:${port}`,
    /** How many answers were cut. */
    get cuts() {
      return cuts
    },
    /** How many requests contained the text, cut or not. */
    get matched() {
      return matched
    },
    close: () =>
      new Promise<void>((resolve) => {
        for (const socket of sockets) socket.destroy()
        server.close(() => resolve())
      }),
  }
}
