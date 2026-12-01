<script setup lang="ts">
import { computed, ref } from 'vue'
import { onKeyStroke, useElementBounding, useWindowSize } from '@vueuse/core'
import { NButton, NCard, NDrawer, NDrawerContent, NIcon, NTab, NTabs, NText, NTooltip } from 'naive-ui'
import { InformationCircleOutline } from '@vicons/ionicons5'
import ComponentForm from './ComponentForm.vue'
import KindTag from './KindTag.vue'
import StreamMetricsGraph from './StreamMetricsGraph.vue'
import TapView from './TapView.vue'
import StreamFlow from '../flow/StreamFlow.vue'
import type { StreamEditor } from '../streamEditor'
import type { CatalogEntry, Stream } from '../types'

// The graph of a draft and, below it, the drawer that edits or taps the
// selected component. With live, the running Stream, the graph shows the
// records per second and components can be tapped; a new Stream has none.
// The settings slot goes above the graph.
const props = withDefaults(defineProps<{ ed: StreamEditor; catalog: CatalogEntry[]; live?: Stream; active?: boolean }>(), { active: true })
const panel = defineModel<string>('panel', { default: 'edit' })

const ed = props.ed
const node = computed(() => ed.selected.value)
const stageTypes = computed(() => props.catalog.filter((c) => c.kind === 'stage').map((c) => c.type))
const sinkTypes = computed(() => props.catalog.filter((c) => c.kind === 'sink').map((c) => c.type))

// A component that runs nowhere yet cannot be tapped.
const isNew = computed(() => !!node.value && (!props.live || ed.marks.value[node.value.name] === 'new'))
const tab = computed(() => (isNew.value ? 'edit' : panel.value))

// The graph fills the page down to its bottom, or, while the drawer is open,
// down to the drawer, so another component can be selected there. Either
// way, the graph is centered in it.
const drawerOpen = computed(() => props.active && !!node.value)
const { height: windowHeight } = useWindowSize()
const drawerHeight = ref(Math.round(windowHeight.value * 0.5))
const graphBox = ref<HTMLElement>()
const { top: graphTop } = useElementBounding(graphBox)
// Above the graph is a line of 24px, below it the padding of the card and
// of the page.
const top = computed(() => graphTop.value + 24)
const graphHeight = computed(() =>
  drawerOpen.value
    ? Math.max(100, Math.round(windowHeight.value - drawerHeight.value - top.value - 24))
    : Math.max(240, Math.round(windowHeight.value - top.value - 36)))
// The segment of the drawer's tabs that is open stands out.
const help = computed(() =>
  `Click a component to edit${props.live ? ' or tap' : ''} it. + right of a component adds a stage or sink after it, + on a connection `
  + 'inserts a stage; drag from the dot right of a component onto another one to make that one read from it. '
  + 'The × of a stage or sink, or Delete, removes it.' + (props.live ? ' Changes take effect with Apply.' : ''))
const tabTheme = { tabColorSegment: '#fdd100', tabTextColorActiveSegment: '#1f2229', tabFontWeightActive: '600' }

// Delete or Backspace removes the selected stage or sink, unless the user
// types somewhere.
onKeyStroke(['Delete', 'Backspace'], (ev) => {
  const el = ev.target as HTMLElement | null
  if (!props.active || (el && (el.isContentEditable || el.closest('input, textarea, select, .cm-editor')))) return
  const n = node.value
  if (!n || n.kind === 'source') return
  ev.preventDefault()
  ed.removeNode(n)
})
</script>

<template>
  <NCard size="small">
    <slot name="settings" />
    <!-- Marks where the graph starts, with the line above it, to fill the page from there. -->
    <div ref="graphBox" />
    <StreamMetricsGraph
      v-if="live" status-first
      :stream="live" :display="ed.display.value" :selected="node?.name" :fill="graphHeight"
      editable :marks="ed.marks.value" :stage-types="stageTypes" :sink-types="sinkTypes" :can-connect="ed.canConnect"
      @select="ed.select" @add="ed.add" @insert="ed.insert" @reconnect="ed.rewire" @remove="ed.removeByName"
    >
      <template #extra><NTooltip><template #trigger><NIcon :component="InformationCircleOutline" :size="16" class="hint" /></template>{{ help }}</NTooltip></template>
    </StreamMetricsGraph>
    <template v-else-if="ed.display.value">
      <div class="graph-bar">
        <NText depth="3">Click a component to edit it.</NText>
        <NTooltip><template #trigger><NIcon :component="InformationCircleOutline" :size="16" class="hint" /></template>{{ help }}</NTooltip>
      </div>
      <StreamFlow
        :stream="ed.display.value" :selected="node?.name" :fill="graphHeight"
        editable :stage-types="stageTypes" :sink-types="sinkTypes" :can-connect="ed.canConnect"
        @select="ed.select" @add="ed.add" @insert="ed.insert" @reconnect="ed.rewire" @remove="ed.removeByName"
      />
    </template>
  </NCard>
  <!-- The drawer stays inside the content, so the graph above it remains usable. -->
  <NDrawer
    :show="drawerOpen" placement="bottom" to=".content" resizable
    :height="drawerHeight" :min-height="240" :max-height="windowHeight - 220"
    :show-mask="false" :mask-closable="false" :trap-focus="false" :block-scroll="false" :auto-focus="false" :close-on-esc="false"
    @update:height="(h: number) => (drawerHeight = h)"
    @update:show="(show: boolean) => !show && ed.select(undefined)"
  >
    <NDrawerContent
      v-if="node && ed.draft.value" closable :header-style="{ padding: '10px 52px 10px 20px' }"
      :body-content-style="{ height: '100%', boxSizing: 'border-box', padding: '10px 20px 12px' }"
    >
      <template #header>
        <div class="drawer-header">
          <div class="drawer-left">
            <NTabs
              v-if="live" :value="tab" type="segment" size="small" class="drawer-tabs" :theme-overrides="tabTheme"
              @update:value="(v: string) => (panel = v)"
            >
              <NTab name="edit">Edit</NTab>
              <NTab name="tap" :disabled="isNew">Tap</NTab>
            </NTabs>
            <NText v-if="live && isNew" depth="3" style="font-size: 12.5px">New: apply it to tap it.</NText>
          </div>
          <span class="drawer-title"><KindTag :kind="node.kind" /><span>{{ node.name }}</span></span>
          <div class="drawer-actions">
            <NButton v-if="node.kind !== 'source'" size="small" type="error" ghost @click="ed.removeNode(node)">Remove</NButton>
          </div>
        </div>
      </template>
      <!-- Both stay mounted, so a running tap survives a switch. -->
      <ComponentForm v-show="tab === 'edit'" :key="node.id" fill :draft="ed.draft.value" :node="node" :catalog="catalog" />
      <div v-if="live && !isNew" v-show="tab === 'tap'" class="drawer-tap">
        <TapView :key="node.name" :stream="live" :component="node.name" />
      </div>
    </NDrawerContent>
  </NDrawer>
</template>

<style scoped>
.drawer-header { display: grid; grid-template-columns: 1fr auto 1fr; align-items: center; gap: 16px; }
.drawer-left { display: flex; align-items: center; gap: 12px; min-width: 0; }
.drawer-title { display: flex; align-items: center; gap: 8px; font-size: 16px; font-weight: 600; white-space: nowrap; }
.drawer-tabs { width: 150px; flex: none; }
.drawer-actions { display: flex; justify-content: flex-end; }
.graph-bar { display: flex; align-items: center; gap: 8px; font-size: 12px; height: 18px; margin-bottom: 6px; }
.hint { opacity: 0.6; cursor: help; display: block; }
.drawer-tap { height: 100%; overflow: auto; }
</style>
