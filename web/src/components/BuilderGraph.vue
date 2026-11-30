<script setup lang="ts">
import { computed, ref } from 'vue'
import { NDropdown, useThemeVars, type DropdownOption } from 'naive-ui'
import { NODE_H as H, NODE_W as W, edgePath, layoutStream, type GraphEdge, type GraphNode } from '../graphLayout'
import type { Stream } from '../types'

// The editable graph of the stream builder. The + right of a source or stage
// adds a stage or sink that reads from it; the + on a connection puts a stage
// in between. The handle left of a stage or sink is its connection: drag it
// onto another component to read from that one instead. The x that a stage
// or sink shows under the mouse removes it.
const props = defineProps<{
  stream: Stream
  selected?: string
  stageTypes: string[]
  sinkTypes: string[]
  // canConnect tells whether child may read from parent: no cycles.
  canConnect: (child: string, parent: string) => boolean
}>()
const emit = defineEmits<{
  select: [string]
  add: [parent: string, kind: 'stage' | 'sink', type: string]
  insert: [parent: string, child: string, type: string]
  reconnect: [child: string, parent: string]
  remove: [string]
}>()
const vars = useThemeVars()

// Room around the tree for the handles and the + buttons.
const PAD = 14
const PLUS_R = 9
const GAP_X = 84

const layout = computed(() => layoutStream(props.stream, GAP_X, 22))
const width = computed(() => layout.value.width + 2 * PAD + 2 * PLUS_R + 8)
const height = computed(() => layout.value.height + PAD)

function color(kind: string) {
  return kind === 'source' ? vars.value.infoColor : kind === 'sink' ? vars.value.successColor : vars.value.primaryColor
}
function path(e: GraphEdge) {
  return edgePath(e.from.x + W, e.from.y + H / 2, e.to.x, e.to.y + H / 2)
}
function middle(e: GraphEdge) {
  return { x: (e.from.x + W + e.to.x) / 2, y: (e.from.y + e.to.y) / 2 + H / 2 }
}

// The menu of a + button.
const menu = ref<{ x: number; y: number; options: DropdownOption[]; pick: (key: string) => void }>()
function typeOptions(prefix: string, types: string[]): DropdownOption[] {
  return types.map((t) => ({ label: t, key: `${prefix}:${t}` }))
}
function openAdd(ev: MouseEvent, n: GraphNode) {
  menu.value = {
    x: ev.clientX, y: ev.clientY,
    options: [
      { type: 'group', label: 'Add a stage', key: 'stage', children: typeOptions('stage', props.stageTypes) },
      { type: 'divider', key: 'divider' },
      { type: 'group', label: 'Add a sink', key: 'sink', children: typeOptions('sink', props.sinkTypes) },
    ],
    pick: (key) => {
      const [kind, type] = key.split(':') as ['stage' | 'sink', string]
      emit('add', n.name, kind, type)
    },
  }
}
function openInsert(ev: MouseEvent, e: GraphEdge) {
  menu.value = {
    x: ev.clientX, y: ev.clientY,
    options: [{ type: 'group', label: 'Insert a stage', key: 'insert', children: typeOptions('stage', props.stageTypes) }],
    pick: (key) => emit('insert', e.from.name, e.to.name, key.split(':')[1]),
  }
}
function onSelect(key: string) {
  menu.value?.pick(key)
  menu.value = undefined
}

// Dragging the connection of a stage or sink.
const svg = ref<SVGSVGElement>()
const drag = ref<{ child: GraphNode; x: number; y: number }>()
const hover = ref<string>()
function point(ev: PointerEvent) {
  const r = svg.value!.getBoundingClientRect()
  return { x: ev.clientX - r.left - PAD, y: ev.clientY - r.top - PAD / 2 }
}
function startDrag(ev: PointerEvent, n: GraphNode) {
  ev.stopPropagation()
  drag.value = { child: n, ...point(ev) }
}
function moveDrag(ev: PointerEvent) {
  if (drag.value) Object.assign(drag.value, point(ev))
}
function endDrag() {
  const d = drag.value
  drag.value = undefined
  if (d && hover.value && hover.value !== d.child.name && props.canConnect(d.child.name, hover.value)) {
    emit('reconnect', d.child.name, hover.value)
  }
}
function target(n: GraphNode): 'valid' | 'invalid' | undefined {
  if (!drag.value || n === drag.value.child) return undefined
  return n.kind !== 'sink' && props.canConnect(drag.value.child.name, n.name) ? 'valid' : 'invalid'
}
</script>

<template>
  <div style="overflow-x: auto">
    <svg
      ref="svg" :width="width" :height="height" style="display: block; user-select: none"
      @pointermove="moveDrag" @pointerup="endDrag" @pointerleave="drag = undefined"
    >
      <g :transform="`translate(${PAD},${PAD / 2})`">
        <g v-for="(e, i) in layout.edges" :key="i">
          <path
            :d="path(e)" fill="none" stroke-width="2"
            :stroke="drag?.child === e.to ? 'transparent' : vars.borderColor"
          />
          <g
            v-if="!drag" class="plus edge-plus" :transform="`translate(${middle(e).x},${middle(e).y})`"
            @click.stop="openInsert($event, e)"
          >
            <circle :r="PLUS_R - 2" :fill="vars.cardColor" :stroke="vars.borderColor" />
            <path d="M-3.5,0 H3.5 M0,-3.5 V3.5" :stroke="vars.textColor3" stroke-width="1.6" />
            <title>Insert a stage here</title>
          </g>
        </g>

        <path
          v-if="drag" :d="edgePath(drag.x, drag.y, drag.child.x, drag.child.y + H / 2)"
          fill="none" :stroke="vars.primaryColor" stroke-width="2" stroke-dasharray="5 4"
        />

        <g
          v-for="n in layout.nodes" :key="n.name" :transform="`translate(${n.x},${n.y})`"
          :opacity="target(n) === 'invalid' ? 0.35 : 1"
          @pointerenter="hover = n.name" @pointerleave="hover = undefined"
        >
          <g style="cursor: pointer" @click="emit('select', n.name)">
            <rect
              :width="W" :height="H" rx="6" :fill="vars.cardColor"
              :stroke="target(n) === 'valid' && hover === n.name ? vars.primaryColor : color(n.kind)"
              :stroke-width="selected === n.name || (target(n) === 'valid' && hover === n.name) ? 3 : 1.5"
              :stroke-dasharray="target(n) === 'valid' ? '6 3' : undefined"
            />
            <rect :width="5" :height="H" rx="2" :fill="color(n.kind)" />
            <text x="14" y="19" :fill="vars.textColor1" font-size="13" font-weight="600">{{ n.name.length > 20 ? n.name.slice(0, 19) + '…' : n.name }}</text>
            <text x="14" y="36" :fill="vars.textColor3" font-size="11">{{ n.kind }} · {{ n.type }}</text>
            <title>{{ n.kind }} {{ n.name }} ({{ n.type }})</title>
          </g>
          <g
            v-if="n.kind !== 'source' && hover === n.name && !drag" class="remove" :transform="`translate(${W - 2},2)`"
            @click.stop="emit('remove', n.name)"
          >
            <circle r="8" :fill="vars.cardColor" :stroke="vars.errorColor" stroke-width="1.5" />
            <path d="M-3,-3 L3,3 M3,-3 L-3,3" :stroke="vars.errorColor" stroke-width="1.8" />
            <title>Remove {{ n.name }}</title>
          </g>
          <!-- The connection of a stage or sink: drag it to another component. -->
          <g v-if="n.kind !== 'source'" class="handle" :transform="`translate(0,${H / 2})`" @pointerdown="startDrag($event, n)">
            <circle r="9" fill="transparent" />
            <circle r="5" :fill="vars.cardColor" :stroke="color(n.kind)" stroke-width="2" />
            <title>Drag onto another component to read from it</title>
          </g>
          <g
            v-if="n.kind !== 'sink' && !drag" class="plus" :transform="`translate(${W + PLUS_R + 4},${H / 2})`"
            @click.stop="openAdd($event, n)"
          >
            <circle :r="PLUS_R" :fill="vars.cardColor" :stroke="color(n.kind)" stroke-width="1.5" />
            <path d="M-4,0 H4 M0,-4 V4" :stroke="color(n.kind)" stroke-width="2" />
            <title>Add a stage or sink after {{ n.name }}</title>
          </g>
        </g>
      </g>
    </svg>
    <NDropdown
      trigger="manual" placement="bottom-start" scrollable :menu-props="() => ({ style: 'max-height: 420px' })" :show="!!menu" :x="menu?.x ?? 0" :y="menu?.y ?? 0"
      :options="menu?.options ?? []" @select="onSelect" @clickoutside="menu = undefined"
    />
  </div>
</template>

<style scoped>
.plus { cursor: pointer; }
.plus:hover circle { stroke-width: 2.5; }
.edge-plus { opacity: 0.55; }
.edge-plus:hover { opacity: 1; }
.handle { cursor: grab; }
.remove { cursor: pointer; }
.remove:hover circle { stroke-width: 2.5; }
</style>
