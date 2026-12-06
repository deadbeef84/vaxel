import type { Duplex } from 'node:stream'

/**
 * Returns a function to call before each write: the first call in a tick
 * corks the stream and schedules an uncork, so everything written in the same
 * tick leaves in one syscall.
 */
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
