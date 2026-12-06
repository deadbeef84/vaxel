import { once } from 'node:events'
import { WebSocket } from 'ws'
import type { RecordServer } from '../src/server.ts'

export async function start(server: RecordServer): Promise<string> {
  const { port } = await server.listen(0, '127.0.0.1')
  return `127.0.0.1:${port}`
}

export interface Update {
  type: 'update'
  path: string
  value: unknown
  rev: string | null
}

/** Minimal test client: correlates replies by id and queues pushed updates. */
export class Client {
  readonly ws: WebSocket
  readonly updates: Update[] = []
  #nextId = 1
  #pending = new Map<number, (msg: any) => void>()
  #waiters: Array<() => void> = []

  constructor(url: string, headers?: Record<string, string>) {
    this.ws = new WebSocket(url, { headers })
    this.ws.on('message', (data) => {
      const msg = JSON.parse(data.toString())
      if (msg.type === 'update') {
        this.updates.push(msg)
        for (const wake of this.#waiters.splice(0)) wake()
      } else {
        this.#pending.get(msg.id)?.(msg)
        this.#pending.delete(msg.id)
      }
    })
  }

  static async connect(url: string, headers?: Record<string, string>): Promise<Client> {
    const client = new Client(url, headers)
    await once(client.ws, 'open')
    return client
  }

  request(msg: Record<string, unknown>): Promise<any> {
    const id = this.#nextId++
    return new Promise((resolve) => {
      this.#pending.set(id, resolve)
      this.ws.send(JSON.stringify({ id, ...msg }))
    })
  }

  /** Wait until at least `count` updates have been received. */
  async waitForUpdates(count: number, timeout = 1000): Promise<Update[]> {
    const deadline = Date.now() + timeout
    while (this.updates.length < count) {
      const remaining = deadline - Date.now()
      if (remaining <= 0) throw new Error(`Timed out waiting for ${count} updates, got ${this.updates.length}`)
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, remaining)
        this.#waiters.push(() => {
          clearTimeout(timer)
          resolve()
        })
      })
    }
    return this.updates
  }

  close(): void {
    this.ws.close()
  }
}

export const tick = (ms = 20) => new Promise((resolve) => setTimeout(resolve, ms))
