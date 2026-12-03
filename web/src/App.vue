<script setup lang="ts">
import { computed, h, watch, type Component } from 'vue'
import { RouterLink, RouterView, useRoute } from 'vue-router'
import {
  NConfigProvider, NMessageProvider, NDialogProvider, NLayout, NLayoutSider, NLayoutHeader, NLayoutContent,
  NMenu, NSelect, NSpace, NButton, NIcon, NText, NTooltip, NGlobalStyle, darkTheme, type MenuOption,
} from 'naive-ui'
import { themeOverrides } from './theme'
import hljs from 'highlight.js/lib/core'
import json from 'highlight.js/lib/languages/json'
import { managerVersion } from './version'
import { GridOutline, ServerOutline, GitNetworkOutline, ExtensionPuzzleOutline, MoonOutline, SunnyOutline, LogOutOutline } from '@vicons/ionicons5'
import { useNamespaces, useSession } from './queries'
import { state } from './state'

// NCode highlights only languages registered here.
hljs.registerLanguage('json', json)

const route = useRoute()
const sessionQuery = useSession()
const namespaceQuery = useNamespaces()
const namespaces = computed(() => namespaceQuery.data.value?.namespaces ?? [])
// all: the user may look at all namespaces at once.
const all = computed(() => namespaceQuery.data.value?.all ?? true)

function icon(c: Component) {
  return () => h(NIcon, null, { default: () => h(c) })
}
function link(to: string, label: string) {
  return () => h(RouterLink, { to }, { default: () => label })
}

const menu: MenuOption[] = [
  { key: 'overview', label: link('/', 'Overview'), icon: icon(GridOutline) },
  { key: 'engines', label: link('/engines', 'Engines'), icon: icon(ServerOutline) },
  { key: 'streams', label: link('/streams', 'Streams'), icon: icon(GitNetworkOutline) },
  { type: 'divider', key: 'd1' },
  { key: 'components', label: link('/components', 'Components'), icon: icon(ExtensionPuzzleOutline) },
]
const active = computed(() => {
  const name = String(route.name ?? '')
  if (name === 'engine') return 'engines'
  if (name === 'stream' || name === 'new-stream') return 'streams'
  if (name === 'new') return String(route.params.kind)
  return name
})

const namespaceOptions = computed(() => [
  ...(all.value ? [{ label: 'All namespaces', value: '' }] : []),
  ...namespaces.value.map((ns) => ({ label: ns, value: ns })),
])

watch(() => sessionQuery.data.value, (s) => (state.session = s), { immediate: true })
// A user who may not see all namespaces at once starts in the first one.
watch(() => namespaceQuery.data.value, (resp) => {
  if (resp && !resp.all && state.namespace === '' && resp.namespaces?.length) state.namespace = resp.namespaces[0]
}, { immediate: true })

// oauth2-proxy ends the session; afterwards its sign-in starts again.
function logout() {
  location.href = '/oauth2/sign_out?rd=' + encodeURIComponent('/')
}

// The trigger that folds the sidebar sits at its bottom, not in the middle.
const triggerStyle = { top: 'auto', bottom: '24px', transform: 'translateX(50%)' }

const theme = computed(() => (state.dark ? darkTheme : null))
const overrides = computed(() => themeOverrides(state.dark))
</script>

<template>
  <NConfigProvider :theme="theme" :theme-overrides="overrides" :hljs="hljs">
    <NGlobalStyle />
    <NMessageProvider>
      <NDialogProvider>
        <NLayout has-sider position="absolute">
          <NLayoutSider
            inverted
            :width="220"
            :collapsed-width="64"
            collapse-mode="width"
            show-trigger="arrow-circle"
            :trigger-style="triggerStyle"
            :collapsed-trigger-style="triggerStyle"
            :collapsed="state.collapsed"
            :native-scrollbar="false"
            class="sider"
            @update:collapsed="(c: boolean) => (state.collapsed = c)"
          >
            <RouterLink to="/" class="brand" :class="{ collapsed: state.collapsed }">
              <img :src="state.collapsed ? '/favicon.png' : '/logo.png'" alt="TRAM" />
              <span v-if="!state.collapsed">Manager</span>
            </RouterLink>
            <NMenu
              inverted
              :options="menu"
              :value="active"
              :collapsed="state.collapsed"
              :collapsed-width="64"
              :collapsed-icon-size="22"
            />
            <!-- The trigger that folds the sidebar sits at its bottom right;
                 the version of the manager's image sits at its bottom left. -->
            <div v-if="!state.collapsed" class="version">{{ managerVersion }}</div>
          </NLayoutSider>
          <NLayout>
            <NLayoutHeader bordered class="header">
              <NSpace align="center">
                <NText depth="3">Namespace</NText>
                <NSelect
                  v-model:value="state.namespace"
                  :options="namespaceOptions"
                  filterable
                  tag
                  style="width: 260px"
                  placeholder="Type a namespace"
                />
              </NSpace>
              <NSpace align="center">
                <NTooltip v-if="state.session">
                  <template #trigger>
                    <NText>{{ state.session.user }}</NText>
                  </template>
                  <div v-if="state.session.auth === 'none'">No sign-in: the UI uses the manager's credentials.</div>
                  <div v-else>Groups: {{ state.session.groups?.join(', ') || 'none' }}</div>
                </NTooltip>
                <NButton quaternary circle @click="state.dark = !state.dark">
                  <template #icon><NIcon :component="state.dark ? SunnyOutline : MoonOutline" /></template>
                </NButton>
                <NButton v-if="state.session?.auth === 'proxy'" quaternary circle title="Sign out" @click="logout">
                  <template #icon><NIcon :component="LogOutOutline" /></template>
                </NButton>
              </NSpace>
            </NLayoutHeader>
            <NLayoutContent class="content" :native-scrollbar="false" content-style="padding: 20px 24px">
              <RouterView :key="route.path" />
            </NLayoutContent>
          </NLayout>
        </NLayout>
      </NDialogProvider>
    </NMessageProvider>
  </NConfigProvider>
</template>

<style>
body { margin: 0; }
.brand { display: flex; flex-direction: column; align-items: center; gap: 4px; padding: 20px 22px 18px; text-decoration: none; }
.brand img { width: 150px; display: block; }
.brand.collapsed { padding: 16px 0 14px; }
.brand.collapsed img { width: 32px; }
.brand span { color: #fdd100; font-size: 13px; letter-spacing: 0.32em; text-transform: uppercase; opacity: 0.85; padding-left: 0.32em; }
.version { position: absolute; bottom: 26px; left: 22px; color: rgba(255, 255, 255, 0.45); font-size: 12px; }
/* A yellow stripe under the header, like the bumper of the tram and the docs. */
.header { height: 56px; display: flex; align-items: center; justify-content: space-between; padding: 0 20px; border-bottom: 3px solid #fdd100 !important; }
/* The content stacks below the sidebar as a whole, so its drawers stay
   under the sidebar's toggle, which reaches into the content. */
.content { position: absolute; top: 59px; bottom: 0; left: 0; right: 0; z-index: 0; }
.mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12.5px; }
/* One rhythm for every page: blocks under the header are 16px apart. */
.block { margin-bottom: 16px; }
a { color: inherit; }
</style>
