// The reads of the UI as TanStack Query queries: caching, polling and
// refetching after a change live here instead of in every view.
import { computed, toValue, type MaybeRefOrGetter } from 'vue'
import { QueryClient, keepPreviousData, useQuery, useQueryClient } from '@tanstack/vue-query'
import { api, resourcePath } from './api'
import type { CatalogEntry, Engine, EngineDetail, Session, Stream, StreamDetail, StreamMetrics } from './types'

// How often lists and details are read again while they are shown.
export const LIST_POLL = 10_000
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

const listPath = (kind: 'engines' | 'streams', ns: string) => `/api/${kind}?namespace=${encodeURIComponent(ns)}`

export function useSession() {
  return useQuery({ queryKey: ['session'], queryFn: () => api.get<Session>('/api/session'), staleTime: Infinity })
}

export function useNamespaces() {
  return useQuery({
    queryKey: ['namespaces'],
    queryFn: () => api.get<{ namespaces: string[] | null; all: boolean }>('/api/namespaces'),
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
  return useQuery({
    queryKey: computed(() => ['engines', toValue(ns)]),
    queryFn: async () => (await api.get<{ items: Engine[] }>(listPath('engines', toValue(ns)))).items,
    refetchInterval: LIST_POLL,
    placeholderData: keepPreviousData,
  })
}

export function useStreams(ns: MaybeRefOrGetter<string>) {
  return useQuery({
    queryKey: computed(() => ['streams', toValue(ns)]),
    queryFn: async () => (await api.get<{ items: Stream[] }>(listPath('streams', toValue(ns)))).items,
    refetchInterval: LIST_POLL,
    placeholderData: keepPreviousData,
  })
}

export function useEngineDetail(ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>) {
  return useQuery({
    queryKey: computed(() => ['engine', toValue(ns), toValue(name)]),
    queryFn: () => api.get<EngineDetail>(resourcePath('engines', toValue(ns), toValue(name))),
    refetchInterval: DETAIL_POLL,
  })
}

export function useStreamDetail(ns: MaybeRefOrGetter<string>, name: MaybeRefOrGetter<string>) {
  return useQuery({
    queryKey: computed(() => ['stream', toValue(ns), toValue(name)]),
    queryFn: () => api.get<StreamDetail>(resourcePath('streams', toValue(ns), toValue(name))),
    refetchInterval: DETAIL_POLL,
  })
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

export function useStorageClasses() {
  return useQuery({
    queryKey: ['storageclasses'],
    queryFn: async () => (await api.get<{ items: { name: string; default: boolean }[] }>('/api/storageclasses')).items,
    staleTime: 60_000,
  })
}

// useRefresh refetches what a change affects: the lists and details of
// Engines and Streams, whose status the change may move.
export function useRefresh() {
  const client = useQueryClient()
  return () => Promise.all(['engines', 'streams', 'engine', 'stream'].map((key) => client.invalidateQueries({ queryKey: [key] })))
}
