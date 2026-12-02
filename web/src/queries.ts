// The reads of the UI as TanStack Query queries: caching, polling and
// refetching after a change live here instead of in every view. Engines and
// Streams, and what became of them, come straight from the Kubernetes API
// through the manager's proxy (ADR 0021): the queries read raw objects, and
// the detail views compose what the old API aggregated on the server.
import { computed, toValue, type MaybeRefOrGetter } from 'vue'
import { QueryClient, keepPreviousData, useQuery, useQueryClient } from '@tanstack/vue-query'
import { api, ApiError, errorText, resourcePath, type Kind } from './api'
import {
  about, byEngine, drainsOf, eventRows, fetched, jobRow, ofAnEngine, type Job, type K8sEvent, type List, type Namespace,
  type PersistentVolumeClaim, type Pod, podRow, type StorageClass, streamsOf, volumeRow, withoutManagedFields,
} from './k8s'
import { listKey, pollInterval, rememberVersion, useListWatch } from './watch'
import type {
  CatalogEntry, Engine, EngineDetail, EventInfo, Part, Session, Stream, StreamDetail, StreamMetrics,
} from './types'

// How often the detail views read again while they are shown; their lists
// are kept current by watches instead of reads.
export const DETAIL_POLL = 5_000

export const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      // A failed read shows its error; the next poll tries again.
      retry: 1,
      refetchOnWindowFocus: true,
    },
  },
})

// listPath is the list of a kind, in one namespace or in all: the empty
// namespace is the API server's whole collection.
const listPath = (kind: Kind, ns: string) =>
  ns ? `/api/namespaces/${encodeURIComponent(ns)}/${kind}` : `/api/${kind}`

export function useSession() {
  return useQuery({ queryKey: ['session'], queryFn: () => api.get<Session>('/api/session'), staleTime: Infinity })
}

// useNamespaces offers the cluster's namespaces; a user who may not list
// them gets the namespaces of the Engines and Streams they see in all of
// them, as the old API offered.
export function useNamespaces() {
  return useQuery({
    queryKey: ['namespaces'],
    queryFn: async (): Promise<{ namespaces: string[]; all: boolean }> => {
      try {
        const list = await api.get<List<Namespace>>('/api/namespaces')
        return { namespaces: list.items.map((n) => n.metadata.name).sort(), all: true }
      } catch (e) {
        if (!(e instanceof ApiError) || !e.forbidden) throw e
      }
      const [engines, streams] = await Promise.allSettled([
        api.get<List<Engine>>('/api/engines'),
        api.get<List<Stream>>('/api/streams'),
      ])
      const seen = new Set<string>()
      const namespacesOf = (r: PromiseSettledResult<List<{ metadata: { namespace?: string } }>>) => {
        if (r.status === 'fulfilled') for (const i of r.value.items) if (i.metadata.namespace) seen.add(i.metadata.namespace)
      }
      namespacesOf(engines)
      namespacesOf(streams)
      return {
        namespaces: [...seen].sort(),
        all: engines.status === 'fulfilled' && streams.status === 'fulfilled',
      }
    },
    staleTime: 60_000,
  })
}

const catalogQuery = {
  queryKey: ['catalog'],
  queryFn: () => api.get<CatalogEntry[]>('/api/components'),
  staleTime: Infinity,
}

export function useCatalog() {
  return useQuery(catalogQuery)
}

// loadCatalog reads the catalog once and caches it, for code outside a
// component's setup.
export function loadCatalog(): Promise<CatalogEntry[]> {
  return queryClient.fetchQuery(catalogQuery)
}

export function useEngines(ns: MaybeRefOrGetter<string>) {
  // The watch keeps the list current between reads; a user whom RBAC lets
  // list but not watch falls back to reading on an interval.
  useListWatch<Engine>(useQueryClient(), ns, 'engines', () => listPath('engines', toValue(ns)))
  return useQuery({
    queryKey: computed(() => ['engines', toValue(ns)]),
    queryFn: async () => {
      const list = await api.get<List<Engine>>(listPath('engines', toValue(ns)))
      rememberVersion(listKey('engines', toValue(ns)), list)
      return list.items.map(withoutManagedFields)
    },
    refetchInterval: pollInterval,
    placeholderData: keepPreviousData,
  })
}

// useEnginePods reads the pods of the Engines of the list, for the version of
// the instances each Engine runs. A user who may not read pods — only their
// Engines, say — sees no version.
export function useEnginePods(ns: MaybeRefOrGetter<string>) {
  return useQuery({
    queryKey: computed(() => ['engine-pods', toValue(ns)]),
    queryFn: async (): Promise<List<Pod>> => {
      const path = toValue(ns)
        ? `/api/namespaces/${encodeURIComponent(toValue(ns))}/pods?labelSelector=${ofAnEngine}`
        : `/api/pods?labelSelector=${ofAnEngine}`
      try {
        return await api.get<List<Pod>>(path)
      } catch (e) {
        if (e instanceof ApiError && e.forbidden) return { items: [] }
        throw e
      }
    },
    refetchInterval: pollInterval,
  })
}

export function useStreams(ns: MaybeRefOrGetter<string>) {
  useListWatch<Stream>(useQueryClient(), ns, 'streams', () => listPath('streams', toValue(ns)))
  return useQuery({
    queryKey: computed(() => ['streams', toValue(ns)]),
    queryFn: async () => {
      const list = await api.get<List<Stream>>(listPath('streams', toValue(ns)))
      rememberVersion(listKey('streams', toValue(ns)), list)
      return list.items.map(withoutManagedFields)
    },
    refetchInterval: pollInterval,
    placeholderData: keepPreviousData,
  })
}

// useResource reads one resource as the API server returns it, without the
// managed fields nobody wants to read or edit.
function useResource<T extends { metadata: import('./k8s').ObjectMeta }>(kind: Kind, ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>) {
  return useQuery({
    queryKey: computed(() => [kind === 'engines' ? 'engine' : 'stream', toValue(ns), toValue(name)]),
    queryFn: async () => {
      const obj = await api.get<T>(resourcePath(kind, toValue(ns), toValue(name)))
      return withoutManagedFields(obj)
    },
    refetchInterval: DETAIL_POLL,
  })
}

// section is a part of a detail view that is loaded on its own: a user may
// see the Engine, but not its pods. A read the API server refuses shows its
// error in the section's place.
function section<T, R>(
  key: string, ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>,
  path: () => string, rows: (list: List<T>) => R[],
) {
  return useQuery({
    queryKey: computed(() => [key, toValue(ns), toValue(name)]),
    queryFn: () => fetched(() => api.get<List<T>>(path()), rows),
    refetchInterval: DETAIL_POLL,
  })
}

// The sections of an Engine: what the manager generated for it, and the
// Streams that name it.
export function useEngineDetail(ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>) {
  const engine = useResource<Engine>('engines', ns, name)
  const podSection = section<Pod, ReturnType<typeof podRow>>('engine-pods', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/pods?labelSelector=${byEngine(toValue(name))}`,
    (list) => list.items.map(podRow))
  const volumeSection = section<PersistentVolumeClaim, ReturnType<typeof volumeRow>>('engine-volumes', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/persistentvolumeclaims?labelSelector=${byEngine(toValue(name))}`,
    (list) => list.items.map(volumeRow))
  const jobSection = section<Job, ReturnType<typeof jobRow>>('engine-jobs', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/jobs?labelSelector=${drainsOf(toValue(name))}`,
    (list) => list.items.map(jobRow))
  const streamSection = section<Stream, Stream>('engine-streams', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/streams?labelSelector=${streamsOf(toValue(name))}`,
    (list) => list.items.map(withoutManagedFields))
  const eventSection = section<K8sEvent, EventInfo>('engine-events', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/events?fieldSelector=${about('Engine', toValue(name))}`,
    eventRows)

  const data = computed<EngineDetail | undefined>(() => {
    const e = engine.data.value
    if (!e) return undefined
    const orEmpty = <T>(p: Part<T> | undefined): Part<T> => p ?? { items: [] }
    return {
      engine: e,
      pods: orEmpty(podSection.data.value),
      volumes: orEmpty(volumeSection.data.value),
      jobs: orEmpty(jobSection.data.value),
      streams: orEmpty(streamSection.data.value),
      events: orEmpty(eventSection.data.value),
    }
  })
  const error = computed(() => (engine.error.value ? errorText(engine.error.value) : ''))
  const refetch = () => {
    void engine.refetch()
    void podSection.refetch()
    void volumeSection.refetch()
    void jobSection.refetch()
    void streamSection.refetch()
    void eventSection.refetch()
  }
  return { data, error, refetch }
}

export function useStreamDetail(ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>) {
  const stream = useResource<Stream>('streams', ns, name)
  const eventSection = section<K8sEvent, EventInfo>('stream-events', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/events?fieldSelector=${about('Stream', toValue(name))}`,
    eventRows)

  const data = computed<StreamDetail | undefined>(() => {
    const s = stream.data.value
    if (!s) return undefined
    return { stream: s, events: eventSection.data.value ?? { items: [] } }
  })
  const error = computed(() => (stream.error.value ? errorText(stream.error.value) : ''))
  const refetch = () => {
    void stream.refetch()
    void eventSection.refetch()
  }
  return { data, error, refetch }
}

export function useStreamMetrics(ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>, interval: number) {
  return useQuery({
    queryKey: computed(() => ['metrics', toValue(ns), toValue(name)]),
    queryFn: () => api.get<StreamMetrics>(resourcePath('streams', toValue(ns), toValue(name)) + '/metrics'),
    refetchInterval: interval,
    // Rates need every reading; a cached one would give a wrong interval.
    gcTime: 0,
  })
}

// The classes of an Engine's storage, as the picker shows them.
export function useStorageClasses() {
  return useQuery({
    queryKey: ['storageclasses'],
    queryFn: async () => {
      const list = await api.get<List<StorageClass>>('/api/storageclasses')
      const items = list.items.map((sc) => ({
        name: sc.metadata.name,
        default: sc.metadata.annotations?.['storageclass.kubernetes.io/is-default-class'] === 'true',
      }))
      items.sort((a, b) => a.name.localeCompare(b.name))
      return items
    },
    staleTime: 60_000,
  })
}

// useRefresh refetches what a change affects: the lists and details of
// Engines and Streams, whose status the change may move.
export function useRefresh() {
  const client = useQueryClient()
  return () => Promise.all(['engines', 'streams', 'engine', 'stream'].map((key) =>
    client.invalidateQueries({ queryKey: [key] })))
}

// useStreamWritten puts a Stream the API server answered a write with into
// every list and detail that holds it, so the views show the change at once:
// refetching would read every Stream of the namespace again, and the Streams
// of an Engine only come with its next poll. The Engines are read again, as
// the change may move their status; the watch and the polls bring the
// Stream's own status. A read still running, e.g. the poll of an Engine's
// Streams, is cancelled first: it began before the write and would put the
// old Stream back.
export function useStreamWritten() {
  const client = useQueryClient()
  return async (written: Stream) => {
    await Promise.all(['streams', 'engine-streams', 'stream'].map((key) => client.cancelQueries({ queryKey: [key] })))
    const stream = withoutManagedFields(written)
    const swap = (items: Stream[]) => items.map((s) => (s.metadata.uid === stream.metadata.uid ? stream : s))
    client.setQueriesData<Stream[]>({ queryKey: ['streams'] }, (items) => items && swap(items))
    client.setQueriesData<Part<Stream>>({ queryKey: ['engine-streams'] }, (part) => part && { ...part, items: swap(part.items) })
    client.setQueryData<Stream>(['stream', stream.metadata.namespace, stream.metadata.name], (s) => s && stream)
    void client.invalidateQueries({ queryKey: ['engines'] })
    void client.invalidateQueries({ queryKey: ['engine'] })
  }
}
