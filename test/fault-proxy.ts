import { connect, createServer, type Socket } from 'node:net'
import type { AddressInfo } from 'node:net'

/**
 * A TCP proxy that sits between the exporter and an InfluxDB (real or
 * simulated) and cuts the connection in the middle of an answer: the first
 * `times` requests whose text contains `match` get `afterBytes` bytes of
 * answer, then both sides are closed.
 */
export async function startFaultProxy(upstreamUrl: string, fault: { match: string; afterBytes: number; times?: number }) {
  const upstream = new URL(upstreamUrl)
  let remaining = fault.times ?? 1
  let cuts = 0
  let matched = 0
  const sockets = new Set<Socket>()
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
    client.on('data', (data: Buffer) => {
      if (data.includes(fault.match)) {
        matched++
        if (remaining > 0) {
          remaining--
          budget = fault.afterBytes
        }
      }
      server.write(data)
    })
    server.on('data', (data: Buffer) => {
      if (budget === undefined) return void client.write(data)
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
