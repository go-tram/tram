<script setup lang="ts">
import { computed } from 'vue'
import { NButton, NPopover, NSwitch, NText, NTooltip } from 'naive-ui'
import type { Draft } from '../builder'
import { kinds, nodeMetricOn, nodeMetrics, requestSizeOn, setNodeMetric, setRequestSize } from '../metrics'

// The node metrics of a Line: what the core records around every source,
// stage and sink. Switching them keeps every component running. Only
// choices that differ from the default go into the resource.
const props = defineProps<{ draft: Draft }>()

const changes = computed(() => {
  const m = props.draft.metrics
  if (!m) return 0
  return nodeMetrics.reduce((n, metric) => n + Object.keys(m[metric.key] ?? {}).length, 0) + (m.request_size === undefined ? 0 : 1)
})
const labels = computed(() => Object.entries(props.draft.metrics?.labels ?? {}))
</script>

<template>
  <NPopover trigger="click" placement="bottom-start">
    <template #trigger>
      <NButton size="small" quaternary>Node metrics{{ changes ? ` (${changes} changed)` : '' }}</NButton>
    </template>
    <div class="line-metrics">
      <table>
        <thead>
          <tr><th /><th v-for="k in kinds" :key="k">{{ k }}</th></tr>
        </thead>
        <tbody>
          <tr v-for="m in nodeMetrics" :key="m.key">
            <td>
              <NTooltip>
                <template #trigger><span class="name">{{ m.label }}</span></template>
                {{ m.description }}
              </NTooltip>
            </td>
            <td v-for="k in kinds" :key="k">
              <NSwitch
                size="small" :value="nodeMetricOn(draft.metrics, m.key, k)"
                @update:value="(on: boolean) => (draft.metrics = setNodeMetric(draft.metrics, m.key, k, on))"
              />
            </td>
          </tr>
          <tr>
            <td>
              <NTooltip>
                <template #trigger><span class="name">Request size</span></template>
                tram_source_request_size_bytes: size of the requests a source decoded events from
              </NTooltip>
            </td>
            <td>
              <NSwitch
                size="small" :value="requestSizeOn(draft.metrics)"
                @update:value="(on: boolean) => (draft.metrics = setRequestSize(draft.metrics, on))"
              />
            </td>
            <td /><td />
          </tr>
        </tbody>
      </table>
      <NText depth="3" class="note">Switching node metrics keeps every component running.</NText>
      <NText v-if="labels.length" depth="3" class="note">
        Labels: <code v-for="[k, v] in labels" :key="k">{{ k }}={{ v }} </code>. Changing them, in the YAML of the
        Line, replaces every stage and sink.
      </NText>
    </div>
  </NPopover>
</template>

<style scoped>
.line-metrics { font-size: 13px; max-width: 380px; }
table { border-collapse: collapse; margin-bottom: 6px; }
th { font-weight: 500; text-align: center; padding: 2px 10px; }
td { padding: 4px 10px; text-align: center; }
td:first-child { text-align: left; padding-left: 0; }
.name { cursor: help; border-bottom: 1px dotted; }
.note { display: block; font-size: 12px; margin-top: 4px; }
</style>
