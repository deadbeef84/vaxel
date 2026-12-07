/**
 * Collect calls made in the same event loop turn and run them together, at
 * most `max` items per run. `run` answers each item in order, with a result or
 * an Error for that item alone; if it throws, every item in the run fails.
 */
export function batched<I, O>(max: number, run: (items: I[]) => Promise<Array<O | Error>>): (item: I) => Promise<O> {
  let queue: Array<{ item: I; resolve: (result: O) => void; reject: (err: unknown) => void }> = []
  const flush = () => {
    const calls = queue
    queue = []
    for (let i = 0; i < calls.length; i += max) {
      const chunk = calls.slice(i, i + max)
      run(chunk.map((call) => call.item)).then(
        (results) => {
          for (const [j, call] of chunk.entries()) {
            const result = results[j]
            if (result instanceof Error) call.reject(result)
            else call.resolve(result as O)
          }
        },
        (err: unknown) => {
          for (const call of chunk) call.reject(err)
        },
      )
    }
  }
  return (item) =>
    new Promise((resolve, reject) => {
      if (queue.length === 0) setImmediate(flush)
      queue.push({ item, resolve, reject })
    })
}
