import { reactive } from 'vue'
import { useLocalStorage, usePreferredDark } from '@vueuse/core'
import type { Session } from './types'

// What the UI keeps across reloads, in the browser: the namespace the views
// show (empty for all), whether YAML editors show the fields of components,
// the sidebar's collapsed state, and dark mode, which starts as the system's.
export const state = reactive({
  namespace: useLocalStorage('tram.namespace', ''),
  schema: useLocalStorage('tram.schema', true),
  dark: useLocalStorage('tram.dark', usePreferredDark().value),
  // collapsed: the sidebar shows only the icons of the menu.
  collapsed: useLocalStorage('tram.collapsed', false),
  session: undefined as Session | undefined,
})
