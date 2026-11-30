<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { NText, NTooltip } from 'naive-ui'
import PipelineGraph from './PipelineGraph.vue'
import { api, errorText, resourcePath } from '../api'
import type { NodeCounts, NodeRates, Stream, StreamMetrics } from '../types'

// The graph of a running Stream with the records per second of each
// component. The manager reads the counters from the pods of the Stream's
// Engines; the rates come from two readings, so they show from the second.
const props = withDefaults(defineProps<{ stream: Stream; selected?: string; interval?: number }>(), { interval: 5000 })
const emit = defineEmits<{ select: [string] }>()

const rates = ref<Record<string, NodeRates>>()
const pods = ref<number>()
const problems = ref<string[]>([])
const error = ref('')
let previous: { at: number; nodes: Record<string, NodeCounts> } | undefined
let timer: number | undefined

const path = () => resourcePath('streams', props.stream.metadata.namespace, props.stream.metadata.name) + '/metrics'

async function read() {
  try {
    const m = await api.get<StreamMetrics>(path())
    const at = Date.now()
    pods.value = m.pods
    problems.value = m.problems ?? []
    error.value = ''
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
    } else {
      rates.value = {}
    }
    previous = { at, nodes: m.nodes }
  } catch (e) {
    error.value = errorText(e)
  }
}
onMounted(() => {
  read()
  timer = window.setInterval(read, props.interval)
})
onBeforeUnmount(() => clearInterval(timer))
</script>

<template>
  <div>
    <PipelineGraph :stream="stream" :selected="selected" :rates="rates ?? {}" @select="(n) => emit('select', n)" />
    <div class="metrics-status">
      <NText v-if="error" type="error">Metrics: {{ error }}</NText>
      <NText v-else-if="pods === undefined" depth="3">Reading metrics…</NText>
      <NText v-else-if="pods === 0" depth="3">No ready pod runs the Stream, so there are no metrics.</NText>
      <NText v-else depth="3">
        Records per second, from {{ pods }} {{ pods === 1 ? 'pod' : 'pods' }}, every {{ interval / 1000 }}s.
        A dash: no counter yet, as no record passed since the pod started, or the Stream's
        <span class="mono">metrics</span> turn it off, as for stages by default.
      </NText>
      <NTooltip v-if="problems.length">
        <template #trigger><NText type="warning" style="margin-left: 8px">{{ problems.length }} pods not read</NText></template>
        <div v-for="p in problems" :key="p">{{ p }}</div>
      </NTooltip>
    </div>
  </div>
</template>

<style scoped>
.metrics-status { font-size: 12px; margin-top: 6px; }
</style>
