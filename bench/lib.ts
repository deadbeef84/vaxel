import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'

export interface ServerProcess {
  /** HTTP and WebSocket address, `127.0.0.1:<port>`. */
  host: string
  /** Port of the binary TCP protocol. */
  tcpPort: number
  close(): Promise<void>
}

/** Start `bench/server.ts` in a child process and wait until it listens. */
export async function startServer(args: string[] = []): Promise<ServerProcess> {
  const child = spawn(process.execPath, [new URL('./server.ts', import.meta.url).pathname, ...args], {
    stdio: ['ignore', 'pipe', 'inherit'],
  })
  const lines = createInterface({ input: child.stdout })
  const [line] = (await Promise.race([
    once(lines, 'line'),
    once(child, 'exit').then(([code]) => {
      throw new Error(`Benchmark server exited with code ${code}`)
    }),
  ])) as [string]
  const { port, tcpPort } = JSON.parse(line) as { port: number; tcpPort: number }

  return {
    host: `127.0.0.1:${port}`,
    tcpPort,
    async close() {
      if (child.exitCode !== null) return
      child.kill('SIGTERM')
      await once(child, 'exit')
    },
  }
}

/** Percentile of an ascending sorted array (nearest rank). */
export function percentile(sorted: ArrayLike<number>, p: number): number {
  if (sorted.length === 0) return NaN
  const index = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))
  return sorted[index]!
}

export interface LatencySummary {
  p50: number
  p90: number
  p99: number
  max: number
}

export function summarize(samples: number[]): LatencySummary {
  const sorted = Float64Array.from(samples).sort()
  return {
    p50: percentile(sorted, 50),
    p90: percentile(sorted, 90),
    p99: percentile(sorted, 99),
    max: sorted.length ? sorted[sorted.length - 1]! : NaN,
  }
}

const ms = (value: number) => (Number.isFinite(value) ? value.toFixed(2) : '-')
const int = (value: number) => (Number.isFinite(value) ? Math.round(value).toLocaleString('en-US') : '-')

export const format = { ms, int }

/** Print rows as an aligned plain-text table. */
export function printTable(title: string, rows: Array<Record<string, string>>): void {
  console.log(`\n${title}`)
  if (rows.length === 0) return
  const columns = Object.keys(rows[0]!)
  const widths = columns.map((c) => Math.max(c.length, ...rows.map((r) => (r[c] ?? '').length)))
  const line = (cells: string[]) =>
    cells.map((cell, i) => (i === 0 ? cell.padEnd(widths[i]!) : cell.padStart(widths[i]!))).join('  ')
  console.log(line(columns))
  console.log(line(widths.map((w) => '-'.repeat(w))))
  for (const row of rows) console.log(line(columns.map((c) => row[c] ?? '')))
}
