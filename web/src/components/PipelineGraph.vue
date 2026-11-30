<script setup lang="ts">
import { computed } from 'vue'
import { useThemeVars } from 'naive-ui'
import { NODE_H as H, NODE_W as W, edgePath, layoutStream, type GraphEdge } from '../graphLayout'
import type { Stream } from '../types'

// Draws the tree of a stream: the source on the left, every stage and sink
// right of the node its `from` names. Clicking a node selects it.
const props = defineProps<{ stream: Stream; selected?: string }>()
const emit = defineEmits<{ select: [string] }>()
const vars = useThemeVars()

const layout = computed(() => layoutStream(props.stream))

function color(kind: string) {
  return kind === 'source' ? vars.value.infoColor : kind === 'sink' ? vars.value.successColor : vars.value.primaryColor
}
function path(e: GraphEdge) {
  return edgePath(e.from.x + W, e.from.y + H / 2, e.to.x, e.to.y + H / 2)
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
        <title>{{ n.kind }} {{ n.name }} ({{ n.type }})</title>
      </g>
    </svg>
  </div>
</template>
