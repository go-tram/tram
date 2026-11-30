<script setup lang="ts">
import { computed, nextTick, provide, ref, shallowRef, toRef, useId, watch } from 'vue'
import { ConnectionMode, VueFlow, useVueFlow, type Connection } from '@vue-flow/core'
import { Background } from '@vue-flow/background'
import { Controls } from '@vue-flow/controls'
import { MiniMap } from '@vue-flow/minimap'
import { NDropdown, useThemeVars, type DropdownOption } from 'naive-ui'
import '@vue-flow/core/dist/style.css'
import '@vue-flow/controls/dist/style.css'
import '@vue-flow/minimap/dist/style.css'
import StreamNode from './StreamNode.vue'
import StreamEdge from './StreamEdge.vue'
import { flowContext } from './context'
import { NODE_HEIGHT, streamFlow } from './layout'
import type { NodeRates, Stream } from '../types'

// The graph of a Stream. Read-only, it shows the Stream and, with rates, the
// records per second of each component; clicking a component selects it.
// Editable, the + of a source or stage adds a component after it, the + of a
// connection inserts a stage, the x of a stage or sink removes it, and
// dragging from a component's right handle onto another one's left handle
// makes that one read from it.
const props = withDefaults(defineProps<{
  stream: Stream
  selected?: string
  editable?: boolean
  rates?: Record<string, NodeRates>
  stageTypes?: string[]
  sinkTypes?: string[]
  // canConnect tells whether child may read from parent: no cycles.
  canConnect?: (child: string, parent: string) => boolean
}>(), { editable: false, stageTypes: () => [], sinkTypes: () => [] })
const emit = defineEmits<{
  select: [string]
  add: [parent: string, kind: 'stage' | 'sink', type: string]
  insert: [parent: string, child: string, type: string]
  reconnect: [child: string, parent: string]
  remove: [string]
}>()
const vars = useThemeVars()

const id = `flow-${useId()}`
const { fitView, onConnect: onFlowConnect, updateNodeInternals } = useVueFlow(id)

// fit shows the whole graph; then the handles are measured again, as Vue
// Flow measured them before, and dropping a connection on a handle misses.
async function fit() {
  await nextTick()
  fitView({ padding: 0.12, maxZoom: 1 })
  await nextTick()
  updateNodeInternals()
}
// The graph is laid out again only when its shape changes: a polling page
// passes a new Stream object every few seconds, and new nodes would make Vue
// Flow measure them again, without edges meanwhile.
const shapeOf = (st: Stream) => JSON.stringify([
  st.spec.source.name, st.spec.source.type,
  ...(st.spec.stages ?? []).map((c) => [c.name, c.type, c.from]),
  ...(st.spec.sinks ?? []).map((c) => [c.name, c.type, c.from]),
])
const flow = shallowRef(streamFlow(props.stream))
watch(() => shapeOf(props.stream), () => {
  flow.value = streamFlow(props.stream)
})

// The height follows the graph, so a short Stream takes little room.
const height = computed(() => {
  const ys = flow.value.nodes.map((n) => n.position.y)
  const span = ys.length ? Math.max(...ys) - Math.min(...ys) : 0
  return Math.min(560, Math.max(150, span + NODE_HEIGHT + 70))
})

// Fit the view after the layout changes, e.g. a component was added.
const shape = computed(() => flow.value.nodes.map((n) => n.id).join(',') + '|' + flow.value.edges.map((e) => e.id).join(','))
watch(shape, fit)

const menu = ref<{ x: number; y: number; options: DropdownOption[]; pick: (key: string) => void }>()
const typeOptions = (prefix: string, types: string[]): DropdownOption[] => types.map((t) => ({ label: t, key: `${prefix}:${t}` }))

provide(flowContext, {
  editable: toRef(props, 'editable'),
  selected: toRef(props, 'selected'),
  rates: toRef(props, 'rates'),
  openAdd: (ev, parent) => {
    menu.value = {
      x: ev.clientX, y: ev.clientY,
      options: [
        { type: 'group', label: 'Add a stage', key: 'stage', children: typeOptions('stage', props.stageTypes) },
        { type: 'divider', key: 'divider' },
        { type: 'group', label: 'Add a sink', key: 'sink', children: typeOptions('sink', props.sinkTypes) },
      ],
      pick: (key) => {
        const [kind, type] = key.split(':') as ['stage' | 'sink', string]
        emit('add', parent, kind, type)
      },
    }
  },
  openInsert: (ev, parent, child) => {
    menu.value = {
      x: ev.clientX, y: ev.clientY,
      options: [{ type: 'group', label: 'Insert a stage', key: 'insert', children: typeOptions('stage', props.stageTypes) }],
      pick: (key) => emit('insert', parent, child, key.split(':')[1]),
    }
  },
  remove: (name) => emit('remove', name),
})

function onSelect(key: string) {
  menu.value?.pick(key)
  menu.value = undefined
}

// A connection runs from a parent's right handle to a child's left one.
function valid(c: Connection) {
  return c.source !== c.target && !!props.canConnect?.(c.target, c.source)
}
onFlowConnect((c: Connection) => {
  if (valid(c)) emit('reconnect', c.target, c.source)
})
</script>

<template>
  <div
    class="stream-flow"
    :style="{ height: `${height}px`, '--bg-dot': vars.borderColor, '--card': vars.cardColor, '--text2': vars.textColor2, '--hover': vars.hoverColor }"
  >
    <VueFlow
      :id="id"
      :nodes="flow.nodes" :edges="flow.edges"
      :nodes-draggable="false" :nodes-connectable="editable" :elements-selectable="false"
      :connection-mode="ConnectionMode.Strict" :is-valid-connection="valid"
      :zoom-on-scroll="false" :zoom-on-double-click="false" :pan-on-scroll="false" :prevent-scrolling="false"
      :min-zoom="0.3" :max-zoom="1.5" fit-view-on-init :auto-pan-on-connect="false" :connection-radius="30"
      :delete-key-code="null"
      @node-click="({ node }) => emit('select', node.id)"
      @pane-ready="fit" @nodes-initialized="updateNodeInternals()"
    >
      <template #node-stream="nodeProps"><StreamNode v-bind="nodeProps" /></template>
      <template #edge-stream="edgeProps"><StreamEdge v-bind="edgeProps" /></template>
      <Background :gap="18" :size="1" :pattern-color="vars.borderColor" />
      <Controls :show-interactive="false" position="bottom-right" />
      <MiniMap v-if="flow.nodes.length > 8" pannable zoomable position="top-right" :height="90" :width="140" />
    </VueFlow>
    <NDropdown
      trigger="manual" placement="bottom-start" scrollable :menu-props="() => ({ style: 'max-height: 420px' })"
      :show="!!menu" :x="menu?.x ?? 0" :y="menu?.y ?? 0" :options="menu?.options ?? []"
      @select="onSelect" @clickoutside="menu = undefined"
    />
  </div>
</template>

<style scoped>
.stream-flow { position: relative; width: 100%; border-radius: 8px; overflow: hidden; }
.stream-flow :deep(.vue-flow__handle) { cursor: crosshair; }
.stream-flow :deep(.vue-flow__controls) { box-shadow: none; border: 1px solid var(--bg-dot); border-radius: 6px; overflow: hidden; }
.stream-flow :deep(.vue-flow__controls-button) { background: var(--card); border-bottom: 1px solid var(--bg-dot); fill: var(--text2); color: var(--text2); }
.stream-flow :deep(.vue-flow__controls-button:hover) { background: var(--hover); }
.stream-flow :deep(.vue-flow__minimap) { background: var(--card); border: 1px solid var(--bg-dot); border-radius: 6px; }
.stream-flow :deep(.vue-flow__node) { cursor: pointer; }
.stream-flow :deep(.vue-flow__connection-path) { stroke-width: 2; stroke-dasharray: 5 4; }
</style>
