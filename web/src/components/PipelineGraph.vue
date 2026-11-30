<script setup lang="ts">
import { computed } from 'vue'
import { useThemeVars } from 'naive-ui'
import type { Stream } from '../types'

// Draws the tree of a stream: the source on the left, every stage and sink
// right of the node its `from` names. Clicking a node selects it.
const props = defineProps<{ stream: Stream; selected?: string }>()
const emit = defineEmits<{ select: [string] }>()
const vars = useThemeVars()

interface Node { name: string; type: string; kind: 'source' | 'stage' | 'sink'; children: Node[]; x: number; y: number }

const W = 170, H = 46, GX = 60, GY = 18

const layout = computed(() => {
  const spec = props.stream.spec
  const root: Node = { name: spec.source.name, type: spec.source.type, kind: 'source', children: [], x: 0, y: 0 }
  const byName = new Map<string, Node>([[root.name, root]])
  const pending = [
    ...(spec.stages ?? []).map((c) => ({ c, kind: 'stage' as const })),
    ...(spec.sinks ?? []).map((c) => ({ c, kind: 'sink' as const })),
  ]
  for (const { c, kind } of pending) byName.set(c.name, { name: c.name, type: c.type, kind, children: [], x: 0, y: 0 })
  const orphans: Node[] = []
  for (const { c } of pending) {
    const parent = byName.get(c.from || root.name)
    const node = byName.get(c.name)!
    if (parent && parent !== node) parent.children.push(node)
    else orphans.push(node)
  }
  let row = 0
  const nodes: Node[] = []
  const edges: { from: Node; to: Node }[] = []
  const place = (n: Node, depth: number, seen: Set<Node>) => {
    if (seen.has(n)) return
    seen.add(n)
    n.x = depth * (W + GX)
    nodes.push(n)
    if (n.children.length === 0) {
      n.y = row++ * (H + GY)
      return
    }
    for (const child of n.children) {
      edges.push({ from: n, to: child })
      place(child, depth + 1, seen)
    }
    const ys = n.children.map((c) => c.y)
    n.y = (Math.min(...ys) + Math.max(...ys)) / 2
  }
  const seen = new Set<Node>()
  place(root, 0, seen)
  for (const o of orphans) place(o, 1, seen)
  const width = Math.max(...nodes.map((n) => n.x)) + W + 2
  const height = Math.max(row, 1) * (H + GY)
  return { nodes, edges, width, height }
})

function color(kind: string) {
  return kind === 'source' ? vars.value.infoColor : kind === 'sink' ? vars.value.successColor : vars.value.primaryColor
}
function path(e: { from: Node; to: Node }) {
  const x1 = e.from.x + W, y1 = e.from.y + H / 2, x2 = e.to.x, y2 = e.to.y + H / 2
  const mx = (x1 + x2) / 2
  return `M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}`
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
