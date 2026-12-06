import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { readFileSync } from 'node:fs'
import { createInterface } from 'node:readline'
import type { Duplex } from 'node:stream'

export interface ServerProcess {
  /** HTTP and WebSocket address, `127.0.0.1:<port>`. */
  host: string
  /** Port of the binary TCP protocol. */
  tcpPort: number
  /** CPU time the server process has used so far, in ms (Linux only, NaN elsewhere). */
  cpuTime(): number
  close(): Promise<void>
}

// /proc/<pid>/stat reports CPU time in clock ticks; Linux uses 100 per second.
const CLOCK_TICKS_PER_SECOND = 100

function processCpuTime(pid: number | undefined): number {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, 'utf8')
    // Fields after the parenthesized command name; utime and stime are fields 14 and 15.
    const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ')
    return ((Number(fields[11]) + Number(fields[12])) * 1000) / CLOCK_TICKS_PER_SECOND
  } catch {
    return NaN
  }
}

/** CPU time this (client) process has used so far, in ms. */
export function ownCpuTime(): number {
  const { user, system } = process.cpuUsage()
  return (user + system) / 1000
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
    cpuTime: () => processCpuTime(child.pid),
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
const percent = (value: number) => (Number.isFinite(value) ? `${Math.round(value)}%` : '-')
const int = (value: number) => (Number.isFinite(value) ? Math.round(value).toLocaleString('en-US') : '-')

export const format = { ms, int, percent }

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

/** Cork `stream` on the first call in a tick and uncork at the end of it, so the tick's writes go out together. */
export function corkPerTick(stream: Duplex): () => void {
  let corked = false
  const uncork = () => {
    corked = false
    stream.uncork()
  }
  return () => {
    if (corked) return
    corked = true
    stream.cork()
    process.nextTick(uncork)
  }
}
