/** `normalizeQuery` for stores that hold one record per path, whatever the query. */
export const ignoreQuery = (): Record<string, string> => ({})
