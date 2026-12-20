<script setup lang="ts">
import { computed, h, nextTick, provide, ref, shallowRef, toRef, useId, watch } from 'vue'
import { ConnectionMode, VueFlow, useVueFlow, type Connection } from '@vue-flow/core'
import { Background } from '@vue-flow/background'
import { Controls } from '@vue-flow/controls'
import { MiniMap } from '@vue-flow/minimap'
import { NDropdown, useThemeVars, type DropdownOption } from 'naive-ui'
import '@vue-flow/core/dist/style.css'
import '@vue-flow/controls/dist/style.css'
import '@vue-flow/minimap/dist/style.css'
import KindTag from '../components/KindTag.vue'
import LineNode from './LineNode.vue'
import LineEdge from './LineEdge.vue'
import { flowContext } from './context'
import { NODE_HEIGHT, lineFlow } from './layout'
import type { NodeRates, Line } from '../types'
import type { Mark } from '../lineEditor'

// The graph of a Line. Read-only, it shows the Line and, with rates, the
// records per second of each component; clicking a component selects it.
// Not interactive, it only shows: no clicks, no panning, no zooming.
// Editable, the + of a source or stage adds a component after it, the + of a
// connection inserts a stage, the x of a stage or sink removes it, and
// dragging from a component's right handle onto another one's left handle
// makes that one read from it.
const props = withDefaults(defineProps<{
  line: Line
  selected?: string
  editable?: boolean
  interactive?: boolean
  // maxHeight caps the height, which otherwise follows the graph.
  maxHeight?: number
  // fill sets the height instead, e.g. the room a page leaves.
  fill?: number
  rates?: Record<string, NodeRates>
  marks?: Record<string, Mark>
  stageTypes?: string[]
  sinkTypes?: string[]
  // canConnect tells whether child may read from parent: no cycles.
  canConnect?: (child: string, parent: string) => boolean
}>(), { editable: false, interactive: true, stageTypes: () => [], sinkTypes: () => [] })
const emit = defineEmits<{
  select: [string]
  add: [parent: string, kind: 'stage' | 'sink', type: string]
  insert: [parent: string, child: string, type: string]
  reconnect: [child: string, parent: string]
  remove: [string]
}>()
const vars = useThemeVars()

const id = `flow-${useId()}`
const { fitView, dimensions, onConnect: onFlowConnect, updateNodeInternals } = useVueFlow(id)

// fit shows the whole graph; then the handles are measured again, as Vue
// Flow measured them before, and dropping a connection on a handle misses.
// With duration, the graph moves there instead of jumping.
async function fit(duration?: number) {
  await nextTick()
  await fitView({ padding: 0.06, maxZoom: 1.5, duration })
  await nextTick()
  updateNodeInternals()
}
// The graph is laid out again only when its shape changes: a polling page
// passes a new Line object every few seconds, and new nodes would make Vue
// Flow measure them again, without edges meanwhile.
const shapeOf = (st: Line) => JSON.stringify([
  st.spec.source.name, st.spec.source.type,
  ...(st.spec.stages ?? []).map((c) => [c.name, c.type, c.from]),
  ...(st.spec.sinks ?? []).map((c) => [c.name, c.type, c.from]),
])
const flow = shallowRef(lineFlow(props.line))
watch(() => shapeOf(props.line), () => {
  flow.value = lineFlow(props.line)
})
// What a node shows besides its shape, like the metric groups it turns on,
// changes its data in place, without laying the graph out again.
const metricsOf = (st: Line) => JSON.stringify(
  [st.spec.source, ...(st.spec.stages ?? []), ...st.spec.sinks].map((c) => [c.metrics ?? {}, Object.keys(c.spec ?? {})]),
)
watch(() => metricsOf(props.line), () => {
  const fresh = new Map(lineFlow(props.line).nodes.map((n) => [n.id, n.data]))
  flow.value = { ...flow.value, nodes: flow.value.nodes.map((n) => ({ ...n, data: fresh.get(n.id) ?? n.data })) }
})

// The height follows the graph, so a short Line takes little room.
const height = computed(() => {
  if (props.fill) return props.fill
  const ys = flow.value.nodes.map((n) => n.position.y)
  const span = ys.length ? Math.max(...ys) - Math.min(...ys) : 0
  return Math.min(props.maxHeight ?? 560, 560, Math.max(150, span + NODE_HEIGHT + 70))
})

// Fit the view after the layout changes, e.g. a component was added.
const shape = computed(() => flow.value.nodes.map((n) => n.id).join(',') + '|' + flow.value.edges.map((e) => e.id).join(','))
watch(shape, () => fit())
// A new height, e.g. as a drawer opens below the graph, centers the graph
// in it again, moving it there along with the drawer. Vue Flow measures the
// new height a moment after it is set.
watch(() => dimensions.value.height, (h, before) => {
  if (h && before) fit(300)
})

const menu = ref<{ x: number; y: number; options: DropdownOption[]; pick: (key: string) => void }>()
const typeOptions = (prefix: string, types: string[]): DropdownOption[] =>
  types.map((t) => ({ label: () => h('span', { class: 'mono' }, t), key: `${prefix}:${t}` }))
// The heading of a group of types: what it does and the kind's tag.
const heading = (text: string, kind: string) => () =>
  h('span', { style: 'display: inline-flex; align-items: center; gap: 6px' }, [text, h(KindTag, { kind, size: 'tiny' })])

provide(flowContext, {
  editable: toRef(props, 'editable'),
  selected: toRef(props, 'selected'),
  rates: toRef(props, 'rates'),
  marks: toRef(props, 'marks'),
  openAdd: (ev, parent) => {
    menu.value = {
      x: ev.clientX, y: ev.clientY,
      options: [
        { type: 'group', label: heading('Add a', 'stage'), key: 'stage', children: typeOptions('stage', props.stageTypes) },
        { type: 'divider', key: 'divider' },
        { type: 'group', label: heading('Add a', 'sink'), key: 'sink', children: typeOptions('sink', props.sinkTypes) },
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
      options: [{ type: 'group', label: heading('Insert a', 'stage'), key: 'insert', children: typeOptions('stage', props.stageTypes) }],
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
    class="line-flow" :class="{ static: !interactive }"
    :style="{ height: `${height}px`, '--bg-dot': vars.borderColor, '--card': vars.cardColor, '--text2': vars.textColor2, '--hover': vars.hoverColor }"
  >
    <VueFlow
      :id="id"
      :nodes="flow.nodes" :edges="flow.edges"
      :nodes-draggable="false" :nodes-connectable="editable" :elements-selectable="false"
      :connection-mode="ConnectionMode.Strict" :is-valid-connection="valid"
      :pan-on-drag="interactive" :zoom-on-pinch="interactive"
      :zoom-on-scroll="false" :zoom-on-double-click="false" :pan-on-scroll="false" :prevent-scrolling="false"
      :min-zoom="0.3" :max-zoom="1.5" fit-view-on-init :auto-pan-on-connect="false" :connection-radius="30"
      :delete-key-code="null"
      @node-click="({ node }) => interactive && emit('select', node.id)"
      @pane-ready="fit()" @nodes-initialized="fit()"
    >
      <template #node-line="nodeProps"><LineNode v-bind="nodeProps" /></template>
      <template #edge-line="edgeProps"><LineEdge v-bind="edgeProps" /></template>
      <Background :gap="18" :size="1" :pattern-color="vars.borderColor" />
      <Controls v-if="interactive" :show-interactive="false" position="bottom-right" />
      <MiniMap v-if="interactive && flow.nodes.length > 8" pannable zoomable position="top-right" :height="90" :width="140" />
    </VueFlow>
    <NDropdown
      trigger="manual" placement="bottom-start" scrollable :menu-props="() => ({ style: 'max-height: 420px' })"
      :show="!!menu" :x="menu?.x ?? 0" :y="menu?.y ?? 0" :options="menu?.options ?? []"
      @select="onSelect" @clickoutside="menu = undefined"
    />
  </div>
</template>

<style scoped>
.line-flow { position: relative; width: 100%; border-radius: 8px; overflow: hidden; }
.line-flow :deep(.vue-flow__handle) { cursor: crosshair; }
.line-flow :deep(.vue-flow__controls) { box-shadow: none; border: 1px solid var(--bg-dot); border-radius: 6px; overflow: hidden; }
.line-flow :deep(.vue-flow__controls-button) { background: var(--card); border-bottom: 1px solid var(--bg-dot); fill: var(--text2); color: var(--text2); }
.line-flow :deep(.vue-flow__controls-button:hover) { background: var(--hover); }
.line-flow :deep(.vue-flow__minimap) { background: var(--card); border: 1px solid var(--bg-dot); border-radius: 6px; }
.line-flow :deep(.vue-flow__node) { cursor: pointer; }
.line-flow.static :deep(.vue-flow__renderer) { pointer-events: none; }
.line-flow.static :deep(.vue-flow__node) { cursor: default; }
.line-flow :deep(.vue-flow__connection-path) { stroke-width: 2; stroke-dasharray: 5 4; }
</style>
