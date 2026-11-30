import { reactive, watch } from 'vue'
import type { Session } from './types'

// The namespace the views show; empty for all namespaces. It is kept in the
// browser so a reload keeps it.
export const state = reactive({
  namespace: localStorage.getItem('tram.namespace') ?? '',
  session: undefined as Session | undefined,
  // Whether YAML editors show the fields of the component next to them.
  schema: localStorage.getItem('tram.schema') !== 'false',
  dark: localStorage.getItem('tram.dark') === 'true' ||
    (localStorage.getItem('tram.dark') === null && matchMedia('(prefers-color-scheme: dark)').matches),
})

watch(() => state.namespace, (ns) => localStorage.setItem('tram.namespace', ns))
watch(() => state.dark, (dark) => localStorage.setItem('tram.dark', String(dark)))
watch(() => state.schema, (schema) => localStorage.setItem('tram.schema', String(schema)))
