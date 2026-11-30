// The watches of the UI: instead of reading the lists again and again, the
// UI subscribes to the API server's watch stream, which the manager's proxy
// passes through (ADR 0021). One watch per list runs, however many
// components read it; a stream that ends is read again and watched on. A
// user whom RBAC lets list but not watch falls back to reading on an
// interval, like the UI did before.
import { computed, toValue, watch, type MaybeRefOrGetter } from 'vue'
import { type QueryClient } from '@tanstack/vue-query'
import { withoutManagedFields, type List, type ObjectMeta } from './k8s'

// A watch event of the Kubernetes API.
interface WatchEvent<T> {
  type: 'ADDED' | 'MODIFIED' | 'DELETED' | 'BOOKMARK'
  object: T
}

// Watched is the type of a list the watch module serves.
export interface Watched {
  metadata: ObjectMeta
}

// The watch of one list: aborted to make room for a newer one.
const watches = new Map<string, AbortController>()
// The resourceVersion of every list read, to watch from where it ended.
const versions = new Map<string, string>()
// watchless are the lists the API server refuses to watch: their users get
// the interval fallback.
const watchless = new Set<string>()

// listKey is the string under which the watch module knows a list.
export const listKey = (list: 'engines' | 'streams', ns: string) => JSON.stringify([list, ns])

// rememberVersion notes the version a list was read at, so its watch starts
// where the read ended and misses nothing.
export function rememberVersion(key: string, list: List<unknown>) {
  const version = (list as { metadata?: { resourceVersion?: string } }).metadata?.resourceVersion
  if (version) versions.set(key, version)
}

// pollInterval is the fallback of a list its user may not watch.
export function pollInterval(query: { queryKey: unknown[] }): number | false {
  return watchless.has(JSON.stringify(query.queryKey)) ? 10_000 : false
}

// id is what tells the objects of a list apart.
const id = (o: Watched) => o.metadata.uid ?? o.metadata.name

async function startListWatch<T extends Watched>(
  client: QueryClient, skey: string, queryKey: unknown[], path: string,
) {
  watches.get(skey)?.abort()
  const controller = new AbortController()
  watches.set(skey, controller)
  const version = versions.get(skey)
  try {
    const resp = await fetch(`${path}?watch=true${version ? `&resourceVersion=${version}` : ''}`,
      { signal: controller.signal, credentials: 'same-origin' })
    if (resp.status === 403) {
      // RBAC lets this user list but not watch; read on an interval.
      watchless.add(skey)
      await client.invalidateQueries({ queryKey })
      return
    }
    if (!resp.ok || !resp.body) throw new Error(`watch answered ${resp.status}`)
    const reader = resp.body.getReader()
    const decoder = new TextDecoder()
    let buffer = ''
    for (;;) {
      const { done, value } = await reader.read()
      if (done) break
      buffer += decoder.decode(value, { stream: true })
      let end: number
      while ((end = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, end).trim()
        buffer = buffer.slice(end + 1)
        if (line) applyEvent<T>(client, queryKey, JSON.parse(line) as WatchEvent<T>)
      }
    }
    // The API server ends watches after a while; read the list again, which
    // watches on from where that read ends.
    await client.invalidateQueries({ queryKey })
  } catch (e) {
    if ((e as { name?: string }).name === 'AbortError') return
    // A failed watch, e.g. the connection dropped: read again later, which
    // watches on again.
    setTimeout(() => void client.invalidateQueries({ queryKey }), 5_000)
  }
}

function applyEvent<T extends Watched>(client: QueryClient, queryKey: unknown[], event: WatchEvent<T>) {
  const object = withoutManagedFields(event.object)
  const seen = id(object)
  client.setQueryData<T[]>(queryKey, (items) => {
    if (!items) return items
    const known = items.some((i) => id(i) === seen)
    switch (event.type) {
      case 'ADDED':
      case 'MODIFIED':
        return known ? items.map((i) => (id(i) === seen ? object : i)) : [...items, object]
      case 'DELETED':
        return items.filter((i) => id(i) !== seen)
      default:
        return items
    }
  })
}

// useListWatch watches the list at path once it is read, for every component
// that reads it; the query stays current without polling.
export function useListWatch<T extends Watched>(
  client: QueryClient, ns: MaybeRefOrGetter<string>, list: 'engines' | 'streams', path: () => string,
) {
  const skey = computed(() => listKey(list, toValue(ns)))
  watch(
    () => versions.get(skey.value),
    (version, before) => {
      if (!version || version === before) return
      if (watchless.has(skey.value)) return
      void startListWatch<T>(client, skey.value, JSON.parse(skey.value), path())
    },
  )
}
