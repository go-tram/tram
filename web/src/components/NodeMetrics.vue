<script setup lang="ts">
import { computed } from 'vue'
import { NSwitch, NText, NTooltip } from 'naive-ui'
import { parseSpec, type BuilderNode, type Draft } from '../builder'
import { groupOn, groupsOf, setGroup, statefulTypes } from '../metrics'
import type { CatalogEntry, MetricGroupDoc } from '../types'

// Turns the groups of a component's own metrics on and off. A group shows
// its default until the user changes it; only changes go into the resource.
const props = defineProps<{ draft: Draft; node: BuilderNode; entry?: CatalogEntry }>()

const spec = computed(() => {
  try {
    return parseSpec(props.node)
  } catch {
    return undefined
  }
})
const groups = computed(() => groupsOf(props.entry, spec.value))
// Groups that need a field of the spec that is not set yet, e.g. claim_check.
const waiting = computed(() => (props.entry?.metricGroups ?? []).filter((g) => !groups.value.includes(g)))

// The node as the running Line has it, to tell what saving would change.
const running = computed(() => {
  const s = props.draft.original?.spec
  if (!s) return undefined
  return [s.source, ...(s.stages ?? []), ...s.sinks].find((c) => c.name === props.node.name && c.type === props.node.type)
})
const changed = computed(() => {
  if (!running.value) return false
  const before = running.value.metrics ?? {}
  const after = props.node.metrics ?? {}
  return groups.value.some((g) => groupOn(before, g) !== groupOn(after, g))
})

function toggle(g: MetricGroupDoc, on: boolean) {
  props.node.metrics = setGroup(props.node.metrics, g, on)
}
</script>

<template>
  <div v-if="entry?.metricGroups?.length" class="node-metrics">
    <NText strong class="title">Metrics</NText>
    <div class="groups">
      <NTooltip v-for="g in groups" :key="g.name">
        <template #trigger>
          <label class="group">
            <NSwitch size="small" :value="groupOn(node.metrics, g)" @update:value="(on: boolean) => toggle(g, on)" />
            <span>{{ g.name }}</span>
            <NText v-if="node.metrics?.[g.name] === undefined" depth="3" class="default">default</NText>
          </label>
        </template>
        {{ g.description }}. {{ g.default ? 'On' : 'Off' }} by default.
      </NTooltip>
      <NText v-if="waiting.length" depth="3" class="waiting">
        {{ waiting.map((g) => g.name).join(', ') }} with <code>{{ waiting[0].requires }}</code>
      </NText>
    </div>
    <NText v-if="changed" depth="3" class="hint">
      Saving replaces only this component; the others keep running.
      {{ statefulTypes[node.type] ?? '' }}
    </NText>
  </div>
</template>

<style scoped>
.node-metrics { margin-top: 10px; display: flex; flex-wrap: wrap; align-items: center; gap: 6px 14px; font-size: 13px; }
.title { margin-right: 4px; }
.groups { display: flex; flex-wrap: wrap; align-items: center; gap: 6px 16px; }
.group { display: inline-flex; align-items: center; gap: 6px; cursor: pointer; }
.default { font-size: 11.5px; }
.waiting { font-size: 12px; }
.hint { flex-basis: 100%; font-size: 12px; }
</style>
