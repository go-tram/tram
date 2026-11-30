<script setup lang="ts">
import { computed } from 'vue'
import { useThemeVars } from 'naive-ui'
import { NODE_H, NODE_W as W, edgePath, layoutStream, type GraphEdge } from '../graphLayout'
import { rate } from '../format'
import type { NodeRates, Stream } from '../types'

// Draws the tree of a stream: the source on the left, every stage and sink
// right of the node its `from` names. Clicking a node selects it. With rates,
// every node shows what passes it per second.
const props = defineProps<{ stream: Stream; selected?: string; rates?: Record<string, NodeRates> }>()
const emit = defineEmits<{ select: [string] }>()
const vars = useThemeVars()

const layout = computed(() => layoutStream(props.stream, 60, 18, props.rates ? NODE_H + 16 : NODE_H))
const H = computed(() => layout.value.nodeH)

function color(kind: string) {
  return kind === 'source' ? vars.value.infoColor : kind === 'sink' ? vars.value.successColor : vars.value.primaryColor
}
function path(e: GraphEdge) {
  return edgePath(e.from.x + W, e.from.y + H.value / 2, e.to.x, e.to.y + H.value / 2)
}
// The records a node received per second, and what failed; a node without
// counters, e.g. a stage whose metrics are off, shows a dash.
function line(name: string) {
  const r = props.rates?.[name]
  if (!r || r.in === undefined) return '–'
  return `${rate(r.in)}/s` + (r.failed ? ` · ${rate(r.failed)}/s failed` : '')
}
</script>

<template>
  <div style="overflow-x: auto">
    <svg :width="layout.width" :height="layout.height" style="display: block">
      <path v-for="(e, i) in layout.edges" :key="i" :d="path(e)" fill="none" :stroke="vars.borderColor" stroke-width="2" />
      <g
        v-for="n in layout.nodes"
        :key="n.name"
        :transform="`translate(${n.x},${n.y})`"
        style="cursor: pointer"
        @click="emit('select', n.name)"
      >
        <rect
          :width="W" :height="H" rx="6" :fill="vars.cardColor" :stroke="color(n.kind)"
          :stroke-width="selected === n.name ? 3 : 1.5"
        />
        <rect :width="5" :height="H" rx="2" :fill="color(n.kind)" />
        <text x="14" y="19" :fill="vars.textColor1" font-size="13" font-weight="600">{{ n.name.length > 20 ? n.name.slice(0, 19) + '…' : n.name }}</text>
        <text x="14" y="36" :fill="vars.textColor3" font-size="11">{{ n.kind }} · {{ n.type }}</text>
        <text
          v-if="rates" x="14" y="53" font-size="11" font-weight="600"
          :fill="rates[n.name]?.failed ? vars.errorColor : vars.textColor2"
        >{{ line(n.name) }}</text>
        <title>{{ n.kind }} {{ n.name }} ({{ n.type }})</title>
      </g>
    </svg>
  </div>
</template>
