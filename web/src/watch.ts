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

// Events wait for the next frame and are applied to their list together:
// one pass over the list for all of them instead of a copy of the list per
// event, which made a burst of events, e.g. every Stream of a restarted
// Engine changing its status, cost the square of the list's length. Of
// several events of one object, the last counts.
interface Batch {
  client: QueryClient
  queryKey: unknown[]
  events: Map<string, WatchEvent<Watched>>
}
const batches = new Map<string, Batch>()
let frame = 0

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
    const query = version ? `watch=true&resourceVersion=${version}` : 'watch=true'
    const resp = await fetch(`${path}?${query}`,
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
        if (line) queueEvent(client, skey, queryKey, JSON.parse(line) as WatchEvent<T>)
      }
    }
    // The API server ends watches after a while; read the list again, which
    // watches on from where that read ends. Waiting events go first, so none
    // lands on the newer list.
    applyBatch(skey)
    await client.invalidateQueries({ queryKey })
  } catch (e) {
    if ((e as { name?: string }).name === 'AbortError') return
    // A failed watch, e.g. the connection dropped: read again later, which
    // watches on again.
    setTimeout(() => void client.invalidateQueries({ queryKey }), 5_000)
  }
}

function queueEvent<T extends Watched>(client: QueryClient, skey: string, queryKey: unknown[], event: WatchEvent<T>) {
  if (event.type !== 'ADDED' && event.type !== 'MODIFIED' && event.type !== 'DELETED') return
  const object = withoutManagedFields(event.object)
  let batch = batches.get(skey)
  if (!batch) {
    batch = { client, queryKey, events: new Map() }
    batches.set(skey, batch)
  }
  batch.events.set(id(object), { type: event.type, object })
  // A hidden tab draws no frames; its events wait, at most one per object,
  // until it shows again.
  if (!frame) frame = requestAnimationFrame(applyBatches)
}

function applyBatches() {
  frame = 0
  for (const skey of [...batches.keys()]) applyBatch(skey)
}

// applyBatch applies the waiting events of a list in one pass: changed
// objects in their place, deleted ones left out, new ones at the end.
function applyBatch(skey: string) {
  const batch = batches.get(skey)
  if (!batch) return
  batches.delete(skey)
  batch.client.setQueryData<Watched[]>(batch.queryKey, (items) => {
    if (!items) return items
    const events = new Map(batch.events)
    const next: Watched[] = []
    for (const item of items) {
      const event = events.get(id(item))
      if (!event) {
        next.push(item)
        continue
      }
      events.delete(id(item))
      if (event.type !== 'DELETED') next.push(event.object)
    }
    for (const event of events.values()) {
      if (event.type !== 'DELETED') next.push(event.object)
    }
    return next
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
