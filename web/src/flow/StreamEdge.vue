<script setup lang="ts">
import { computed, inject } from 'vue'
import { EdgeLabelRenderer, getBezierPath, type EdgeProps } from '@vue-flow/core'
import { NIcon, useThemeVars } from 'naive-ui'
import { AddOutline } from '@vicons/ionicons5'
import { flowContext } from './context'
import { rate } from '../format'
import type { StreamEdgeData } from './layout'

// A connection: with metrics, it is dashed, moves while records flow and
// shows how many per second pass it; in the builder, its + puts a stage in
// between.
const props = defineProps<EdgeProps<StreamEdgeData>>()
const ctx = inject(flowContext)!
const vars = useThemeVars()

const path = computed(() => getBezierPath(props))
// A child receives every record its parent emits, so the edge carries the
// parent's records out; when the Stream's metrics turn those off, as for
// stages by default, the records the child receives.
const perSecond = computed(() => {
  const rates = ctx.rates.value
  // Nothing flows to or from a component that is not applied yet.
  const marks = ctx.marks.value
  if (!rates || marks?.[props.source] === 'new' || marks?.[props.target] === 'new') return undefined
  return rates[props.source]?.out ?? rates[props.target]?.in
})
const pending = computed(() => ctx.marks.value?.[props.source] === 'new' || ctx.marks.value?.[props.target] === 'new')
const metrics = computed(() => !!ctx.rates.value && !pending.value)
const flowing = computed(() => (perSecond.value ?? 0) > 0)
// With metrics, every edge has a label; a dash: no counter yet or none.
const label = computed(() => {
  if (!metrics.value) return undefined
  return perSecond.value === undefined ? '–' : `${rate(perSecond.value)}/s`
})
</script>

<template>
  <path
    :id="id" :d="path[0]" class="vue-flow__edge-path" :class="{ metrics, flowing }" fill="none"
    :style="{ stroke: flowing ? vars.primaryColor : vars.borderColor, strokeWidth: flowing ? 2.2 : 1.8 }"
  />
  <EdgeLabelRenderer>
    <div
      class="edge-label nodrag nopan"
      :style="{ transform: `translate(-50%, -50%) translate(${path[1]}px, ${path[2]}px)`, '--card': vars.cardColor, '--border': vars.borderColor, '--text2': vars.textColor2, '--accent': vars.primaryColor }"
    >
      <span v-if="label" class="rate">{{ label }}</span>
      <button v-if="ctx.editable.value" class="insert" title="Insert a stage here" @click.stop="ctx.openInsert($event, source, target)">
        <NIcon :component="AddOutline" :size="12" />
      </button>
    </div>
  </EdgeLabelRenderer>
</template>

<style scoped>
.edge-label { position: absolute; pointer-events: all; display: flex; gap: 4px; align-items: center; }
.rate { padding: 0 6px; border-radius: 8px; font-size: 10.5px; font-weight: 600; background: var(--card); border: 1px solid var(--border); color: var(--text2); }
.insert {
  display: grid; place-items: center; width: 18px; height: 18px; padding: 0; border-radius: 50%; cursor: pointer;
  background: var(--card); border: 1px solid var(--border); color: var(--text2); opacity: 0.6;
}
.insert:hover { opacity: 1; border-color: var(--accent); color: var(--accent); }
.metrics { stroke-dasharray: 6 4; }
.flowing { animation: flow 0.8s linear infinite; }
@keyframes flow { to { stroke-dashoffset: -10; } }
</style>
