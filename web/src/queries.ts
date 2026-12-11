// The reads of the UI as TanStack Query queries: caching, polling and
// refetching after a change live here instead of in every view. Depots and
// Lines, and what became of them, come straight from the Kubernetes API
// through the dispatcher's proxy (ADR 0021): the queries read raw objects, and
// the detail views compose what the old API aggregated on the server.
import { computed, toValue, type MaybeRefOrGetter } from 'vue'
import { QueryClient, keepPreviousData, useQuery, useQueryClient } from '@tanstack/vue-query'
import { api, ApiError, errorText, resourcePath, type Kind } from './api'
import {
  about, byDepot, drainsOf, eventRows, fetched, jobRow, ofAnDepot, type Job, type K8sEvent, type List, type Namespace,
  type PersistentVolumeClaim, type Pod, podRow, type StorageClass, linesOf, volumeRow, withoutManagedFields,
} from './k8s'
import { listKey, pollInterval, rememberVersion, useListWatch } from './watch'
import type {
  CatalogEntry, Depot, DepotDetail, EventInfo, Part, Session, Line, LineDetail, LineMetrics,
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
// them gets the namespaces of the Depots and Lines they see in all of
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
      const [depots, lines] = await Promise.allSettled([
        api.get<List<Depot>>('/api/depots'),
        api.get<List<Line>>('/api/lines'),
      ])
      const seen = new Set<string>()
      const namespacesOf = (r: PromiseSettledResult<List<{ metadata: { namespace?: string } }>>) => {
        if (r.status === 'fulfilled') for (const i of r.value.items) if (i.metadata.namespace) seen.add(i.metadata.namespace)
      }
      namespacesOf(depots)
      namespacesOf(lines)
      return {
        namespaces: [...seen].sort(),
        all: depots.status === 'fulfilled' && lines.status === 'fulfilled',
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

export function useDepots(ns: MaybeRefOrGetter<string>) {
  // The watch keeps the list current between reads; a user whom RBAC lets
  // list but not watch falls back to reading on an interval.
  useListWatch<Depot>(useQueryClient(), ns, 'depots', () => listPath('depots', toValue(ns)))
  return useQuery({
    queryKey: computed(() => ['depots', toValue(ns)]),
    queryFn: async () => {
      const list = await api.get<List<Depot>>(listPath('depots', toValue(ns)))
      rememberVersion(listKey('depots', toValue(ns)), list)
      return list.items.map(withoutManagedFields)
    },
    refetchInterval: pollInterval,
    placeholderData: keepPreviousData,
  })
}

// useDepotPods reads the pods of the Depots of the list, for the version of
// the instances each Depot runs. A user who may not read pods — only their
// Depots, say — sees no version.
export function useDepotPods(ns: MaybeRefOrGetter<string>) {
  return useQuery({
    queryKey: computed(() => ['depot-pods', toValue(ns)]),
    queryFn: async (): Promise<List<Pod>> => {
      const path = toValue(ns)
        ? `/api/namespaces/${encodeURIComponent(toValue(ns))}/pods?labelSelector=${ofAnDepot}`
        : `/api/pods?labelSelector=${ofAnDepot}`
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

export function useLines(ns: MaybeRefOrGetter<string>) {
  useListWatch<Line>(useQueryClient(), ns, 'lines', () => listPath('lines', toValue(ns)))
  return useQuery({
    queryKey: computed(() => ['lines', toValue(ns)]),
    queryFn: async () => {
      const list = await api.get<List<Line>>(listPath('lines', toValue(ns)))
      rememberVersion(listKey('lines', toValue(ns)), list)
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
    queryKey: computed(() => [kind === 'depots' ? 'depot' : 'line', toValue(ns), toValue(name)]),
    queryFn: async () => {
      const obj = await api.get<T>(resourcePath(kind, toValue(ns), toValue(name)))
      return withoutManagedFields(obj)
    },
    refetchInterval: DETAIL_POLL,
  })
}

// section is a part of a detail view that is loaded on its own: a user may
// see the Depot, but not its pods. A read the API server refuses shows its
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

// The sections of a Depot: what the dispatcher generated for it, and the
// Lines that name it.
export function useDepotDetail(ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>) {
  const depot = useResource<Depot>('depots', ns, name)
  const podSection = section<Pod, ReturnType<typeof podRow>>('depot-pods', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/pods?labelSelector=${byDepot(toValue(name))}`,
    (list) => list.items.map(podRow))
  const volumeSection = section<PersistentVolumeClaim, ReturnType<typeof volumeRow>>('depot-volumes', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/persistentvolumeclaims?labelSelector=${byDepot(toValue(name))}`,
    (list) => list.items.map(volumeRow))
  const jobSection = section<Job, ReturnType<typeof jobRow>>('depot-jobs', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/jobs?labelSelector=${drainsOf(toValue(name))}`,
    (list) => list.items.map(jobRow))
  const lineSection = section<Line, Line>('depot-lines', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/lines?labelSelector=${linesOf(toValue(name))}`,
    (list) => list.items.map(withoutManagedFields))
  const eventSection = section<K8sEvent, EventInfo>('depot-events', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/events?fieldSelector=${about('Depot', toValue(name))}`,
    eventRows)

  const data = computed<DepotDetail | undefined>(() => {
    const e = depot.data.value
    if (!e) return undefined
    const orEmpty = <T>(p: Part<T> | undefined): Part<T> => p ?? { items: [] }
    return {
      depot: e,
      pods: orEmpty(podSection.data.value),
      volumes: orEmpty(volumeSection.data.value),
      jobs: orEmpty(jobSection.data.value),
      lines: orEmpty(lineSection.data.value),
      events: orEmpty(eventSection.data.value),
    }
  })
  const error = computed(() => (depot.error.value ? errorText(depot.error.value) : ''))
  const refetch = () => {
    void depot.refetch()
    void podSection.refetch()
    void volumeSection.refetch()
    void jobSection.refetch()
    void lineSection.refetch()
    void eventSection.refetch()
  }
  return { data, error, refetch }
}

export function useLineDetail(ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>) {
  const line = useResource<Line>('lines', ns, name)
  const eventSection = section<K8sEvent, EventInfo>('line-events', ns, name,
    () => `/api/namespaces/${encodeURIComponent(toValue(ns))}/events?fieldSelector=${about('Line', toValue(name))}`,
    eventRows)

  const data = computed<LineDetail | undefined>(() => {
    const s = line.data.value
    if (!s) return undefined
    return { line: s, events: eventSection.data.value ?? { items: [] } }
  })
  const error = computed(() => (line.error.value ? errorText(line.error.value) : ''))
  const refetch = () => {
    void line.refetch()
    void eventSection.refetch()
  }
  return { data, error, refetch }
}

export function useLineMetrics(ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>, interval: number) {
  return useQuery({
    queryKey: computed(() => ['metrics', toValue(ns), toValue(name)]),
    queryFn: () => api.get<LineMetrics>(resourcePath('lines', toValue(ns), toValue(name)) + '/metrics'),
    refetchInterval: interval,
    // Rates need every reading; a cached one would give a wrong interval.
    gcTime: 0,
  })
}

// The classes of a Depot's storage, as the picker shows them.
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
// Depots and Lines, whose status the change may move.
export function useRefresh() {
  const client = useQueryClient()
  return () => Promise.all(['depots', 'lines', 'depot', 'line'].map((key) =>
    client.invalidateQueries({ queryKey: [key] })))
}

// useLineWritten puts a Line the API server answered a write with into
// every list and detail that holds it, so the views show the change at once:
// refetching would read every Line of the namespace again, and the Lines
// of a Depot only come with its next poll. The Depots are read again, as
// the change may move their status; the watch and the polls bring the
// Line's own status. A read still running, e.g. the poll of a Depot's
// Lines, is cancelled first: it began before the write and would put the
// old Line back.
export function useLineWritten() {
  const client = useQueryClient()
  return async (written: Line) => {
    await Promise.all(['lines', 'depot-lines', 'line'].map((key) => client.cancelQueries({ queryKey: [key] })))
    const line = withoutManagedFields(written)
    const swap = (items: Line[]) => items.map((s) => (s.metadata.uid === line.metadata.uid ? line : s))
    client.setQueriesData<Line[]>({ queryKey: ['lines'] }, (items) => items && swap(items))
    client.setQueriesData<Part<Line>>({ queryKey: ['depot-lines'] }, (part) => part && { ...part, items: swap(part.items) })
    client.setQueryData<Line>(['line', line.metadata.namespace, line.metadata.name], (s) => s && line)
    void client.invalidateQueries({ queryKey: ['depots'] })
    void client.invalidateQueries({ queryKey: ['depot'] })
  }
}
