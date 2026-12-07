// Route patterns, as find-my-way writes them: static text, `:name` params
// (optionally `:name(regex)`), `*` for the rest of the path, and `::` for a
// literal colon. Listing needs to know which paths a pattern covers.

/** A compiled route pattern. */
export interface Pattern {
  readonly pattern: string
  /** The params of `path` if the pattern matches it (values decoded), else null. */
  match(path: string): Record<string, string> | null
  /** The static text before the first param: every matching path starts with it. */
  readonly prefix: string
}

const cache = new Map<string, Pattern>()

export function compilePattern(pattern: string): Pattern {
  let compiled = cache.get(pattern)
  if (!compiled) {
    compiled = compile(pattern)
    if (cache.size > 1000) cache.clear()
    cache.set(pattern, compiled)
  }
  return compiled
}

function compile(pattern: string): Pattern {
  const names: string[] = []
  let source = ''
  let prefix = ''
  let staticSoFar = true
  for (let i = 0; i < pattern.length; ) {
    const char = pattern[i]!
    if (char === ':' && pattern[i + 1] === ':') {
      source += ':'
      if (staticSoFar) prefix += ':'
      i += 2
    } else if (char === ':') {
      const name = /^[\w$]*/.exec(pattern.slice(i + 1))![0]
      i += 1 + name.length
      let regex = '[^/]+?'
      if (pattern[i] === '(') {
        const end = closingParen(pattern, i)
        regex = pattern.slice(i + 1, end).replace(/^\^/, '').replace(/\$$/, '')
        i = end + 1
      }
      names.push(name)
      source += `(${regex})`
      staticSoFar = false
    } else if (char === '*') {
      names.push('*')
      source += '(.*)'
      staticSoFar = false
      i += 1
    } else {
      source += char.replace(/[.+?^${}()|[\]\\]/g, '\\$&')
      if (staticSoFar) prefix += char
      i += 1
    }
  }
  const regex = new RegExp(`^${source}/?$`)

  return {
    pattern,
    prefix,
    match(path) {
      const found = regex.exec(path)
      if (!found) return null
      const params: Record<string, string> = {}
      names.forEach((name, index) => {
        params[name] = safeDecode(found[index + 1] ?? '')
      })
      return params
    },
  }
}

function closingParen(pattern: string, open: number): number {
  let depth = 0
  for (let i = open; i < pattern.length; i++) {
    if (pattern[i] === '\\') i++
    else if (pattern[i] === '(') depth++
    else if (pattern[i] === ')' && --depth === 0) return i
  }
  throw new Error(`Unbalanced parenthesis in ${pattern}`)
}

function safeDecode(value: string): string {
  try {
    return decodeURIComponent(value)
  } catch {
    return value
  }
}
