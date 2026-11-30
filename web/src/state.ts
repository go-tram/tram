import { reactive, watch } from 'vue'
import type { Session } from './types'

// The namespace the views show; empty for all namespaces. It is kept in the
// browser so a reload keeps it.
export const state = reactive({
  namespace: localStorage.getItem('tram.namespace') ?? '',
  session: undefined as Session | undefined,
  dark: localStorage.getItem('tram.dark') === 'true' ||
    (localStorage.getItem('tram.dark') === null && matchMedia('(prefers-color-scheme: dark)').matches),
  // collapsed: the sidebar shows only the icons of the menu.
  collapsed: localStorage.getItem('tram.collapsed') === 'true',
})

watch(() => state.namespace, (ns) => localStorage.setItem('tram.namespace', ns))
watch(() => state.dark, (dark) => localStorage.setItem('tram.dark', String(dark)))
watch(() => state.collapsed, (collapsed) => localStorage.setItem('tram.collapsed', String(collapsed)))
