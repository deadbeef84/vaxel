/** `normalizeQuery` that tells all queries apart, for stores whose custom key may depend on the query. */
export const keepQuery = (query: Record<string, string>): Record<string, string> => query
