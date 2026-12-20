<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import { NText, NTooltip } from 'naive-ui'
import LineFlow from '../flow/LineFlow.vue'
import { errorText } from '../api'
import { useLineMetrics } from '../queries'
import type { NodeCounts, NodeRates, Line } from '../types'

// The graph of a running Line with the records per second of each
// component. The dispatcher reads the counters from the pods of the Line's
// Depots; the rates come from two readings, so the second is taken a second
// after the first, and the graph shows rates right after it opens.
// The graph shows display, e.g. a draft with changes, and line's rates;
// other attributes, such as editable and its events, go to the graph.
// With statusFirst, the line about the metrics comes above the graph, with
// the slot extra at its end.
defineOptions({ inheritAttrs: false })
const props = withDefaults(defineProps<{
  line: Line; display?: Line; selected?: string; interval?: number; interactive?: boolean; maxHeight?: number
  statusFirst?: boolean
}>(), { interval: 5000, interactive: true, statusFirst: false })
const emit = defineEmits<{ select: [string] }>()

const query = useLineMetrics(() => props.line.metadata.namespace, () => props.line.metadata.name, props.interval)
const pods = computed(() => query.data.value?.pods)
const problems = computed(() => query.data.value?.problems ?? [])
const error = computed(() => (query.error.value ? errorText(query.error.value) : ''))

const rates = ref<Record<string, NodeRates>>({})
let previous: { at: number; nodes: Record<string, NodeCounts> } | undefined
// firstReadingDelay is how soon after the first reading the second is taken.
const firstReadingDelay = 1000
let early: ReturnType<typeof setTimeout> | undefined
onBeforeUnmount(() => clearTimeout(early))
watch(() => query.dataUpdatedAt.value, (at) => {
  const m = query.data.value
  if (!m) return
  if (!previous) early = setTimeout(() => void query.refetch(), firstReadingDelay)
  if (previous) {
    const seconds = (at - previous.at) / 1000
    const next: Record<string, NodeRates> = {}
    for (const [node, c] of Object.entries(m.nodes)) {
      const p = previous.nodes[node] ?? {}
      // A restarted pod starts its counters over; show 0, not a negative rate.
      const per = (now?: number, before?: number) =>
        now === undefined ? undefined : Math.max(0, (now - (before ?? 0)) / seconds)
      next[node] = { in: per(c.in, p.in), out: per(c.out, p.out), failed: per(c.failed, p.failed) }
    }
    rates.value = next
  }
  previous = { at, nodes: m.nodes }
})
</script>

<template>
  <div class="metrics-graph" :class="{ 'status-first': statusFirst }">
    <LineFlow
      v-bind="$attrs" :line="display ?? line" :selected="selected" :rates="rates" :interactive="interactive" :max-height="maxHeight"
      @select="(n: string) => emit('select', n)"
    />
    <div class="metrics-status">
      <NText v-if="error" type="error">Metrics: {{ error }}</NText>
      <NText v-else-if="pods === undefined" depth="3">Reading metrics…</NText>
      <NText v-else-if="pods === 0" depth="3">No ready pod runs the Line, so there are no metrics.</NText>
      <NText v-else depth="3">
        Records per second, from {{ pods }} {{ pods === 1 ? 'pod' : 'pods' }}, every {{ interval / 1000 }}s.
        A dash: no counter yet, as no record passed since the pod started, or the Line's
        <span class="mono">metrics</span> turn it off, as for stages by default.
      </NText>
      <NTooltip v-if="problems.length">
        <template #trigger><NText type="warning" style="margin-left: 8px">{{ problems.length }} pods not read</NText></template>
        <div v-for="p in problems" :key="p">{{ p }}</div>
      </NTooltip>
      <slot name="extra" />
    </div>
  </div>
</template>

<style scoped>
.metrics-status { font-size: 12px; margin-top: 6px; display: flex; align-items: center; gap: 8px; }
.metrics-status > :first-child { flex: 1; min-width: 0; }
.status-first { display: flex; flex-direction: column-reverse; }
.status-first .metrics-status { margin: 0 0 6px; height: 18px; }
.status-first .metrics-status > :first-child { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
</style>
