<script setup lang="ts">
import { computed, inject } from 'vue'
import { Handle, Position, type NodeProps } from '@vue-flow/core'
import { NIcon, useThemeVars } from 'naive-ui'
import { AddOutline, CloseOutline, StatsChartOutline } from '@vicons/ionicons5'
import { flowContext } from './context'
import { iconOf } from './icons'
import { rate } from '../format'
import { groupOn, groupsOf } from '../metrics'
import { useCatalog } from '../queries'
import type { LineNodeData } from './layout'

// A component of a Line: an icon for its type, its name, kind and type, the
// groups of its own metrics it turns on, and with metrics the records it
// receives per second. In the builder, the + on
// its right adds a component after it and the x removes it.
const props = defineProps<NodeProps<LineNodeData>>()
const ctx = inject(flowContext)!
const vars = useThemeVars()

const accent = computed(() => {
  const kind = props.data.kind
  if (kind === 'source') return vars.value.infoColor
  if (kind === 'sink') return vars.value.successColor
  return vars.value.primaryColor
})
const isSelected = computed(() => ctx.selected.value === props.id)
// The groups of its own metrics the component records, its defaults included.
const catalog = useCatalog()
const metricsOn = computed(() => {
  const entry = catalog.data.value?.find((c) => c.kind === props.data.kind && c.type === props.data.type)
  const fields = Object.fromEntries((props.data.fields ?? []).map((f) => [f, true]))
  return groupsOf(entry, fields).filter((g) => groupOn(props.data.metrics, g)).map((g) => g.name)
})
const mark = computed(() => ctx.marks.value?.[props.id])
// A new component runs nowhere yet, so it has no rates.
const r = computed(() => (mark.value === 'new' ? undefined : ctx.rates.value?.[props.id]))
// The rates are on the edges; the pill shows only failures.
const pill = computed(() => (ctx.rates.value && r.value?.failed ? `${rate(r.value.failed)}/s failed` : undefined))
</script>

<template>
  <div
    class="line-node" :class="{ selected: isSelected, editable: ctx.editable.value, new: mark === 'new' }"
    :style="{ '--accent': accent, '--card': vars.cardColor, '--border': vars.borderColor, '--text1': vars.textColor1, '--text3': vars.textColor3, '--error': vars.errorColor }"
  >
    <Handle v-if="data.kind !== 'source'" type="target" :position="Position.Left" class="handle" />
    <div class="icon"><NIcon :component="iconOf(data.kind, data.type)" :size="18" /></div>
    <div class="text">
      <div class="name" :title="id">
        {{ id }}<span v-if="mark === 'changed'" class="changed" title="Changed, not applied yet" />
      </div>
      <div class="meta"><span class="kind">{{ data.kind }}</span><span class="type">{{ data.type }}</span></div>
    </div>
    <div class="pills">
      <div v-if="mark === 'new'" class="pill new-pill" title="Added, not applied yet">new</div>
      <div v-else-if="pill" class="pill" :class="{ failed: r?.failed }" :title="`${rate(r?.failed ?? 0)} records per second failed`">
        {{ pill }}
      </div>
      <div v-if="metricsOn.length" class="pill metrics" :title="`Metrics on: ${metricsOn.join(', ')}`">
        <NIcon :component="StatsChartOutline" :size="11" />{{ metricsOn.length }}
      </div>
    </div>
    <Handle v-if="data.kind !== 'sink'" type="source" :position="Position.Right" class="handle" />
    <button
      v-if="ctx.editable.value && data.kind !== 'sink'" class="add nodrag" title="Add a stage or sink after this one"
      @click.stop="ctx.openAdd($event, id)"
    >
      <NIcon :component="AddOutline" :size="14" />
    </button>
    <button
      v-if="ctx.editable.value && data.kind !== 'source'" class="remove nodrag" :title="`Remove ${id}`"
      @click.stop="ctx.remove(id)"
    >
      <NIcon :component="CloseOutline" :size="12" />
    </button>
  </div>
</template>

<style scoped>
.line-node {
  position: relative; box-sizing: border-box; width: 210px; height: 64px; padding: 0 12px 0 14px;
  display: flex; align-items: center; gap: 10px;
  background: var(--card); border: 1px solid var(--border); border-left: 4px solid var(--accent); border-radius: 10px;
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.06), 0 2px 8px rgba(0, 0, 0, 0.06);
  transition: box-shadow 0.15s, border-color 0.15s; cursor: inherit;
}
.line-node:hover { box-shadow: 0 2px 4px rgba(0, 0, 0, 0.08), 0 6px 16px rgba(0, 0, 0, 0.1); }
.line-node.selected { border-color: var(--accent); box-shadow: 0 0 0 3px color-mix(in srgb, var(--accent) 30%, transparent); }
.icon {
  flex: none; width: 32px; height: 32px; border-radius: 8px; display: grid; place-items: center;
  color: var(--accent); background: color-mix(in srgb, var(--accent) 14%, transparent);
}
.text { min-width: 0; flex: 1; }
.name { font-weight: 600; font-size: 13.5px; color: var(--text1); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.meta { display: flex; gap: 6px; align-items: baseline; margin-top: 2px; font-size: 11.5px; color: var(--text3); }
.kind { text-transform: uppercase; letter-spacing: 0.06em; font-size: 9.5px; font-weight: 700; color: var(--accent); }
.pills { position: absolute; top: -10px; right: 14px; display: flex; gap: 4px; }
.pill {
  padding: 1px 7px; border-radius: 9px; font-size: 11px; font-weight: 600;
  background: var(--card); border: 1px solid var(--border); color: var(--text1); white-space: nowrap;
}
.pill.metrics { display: inline-flex; align-items: center; gap: 3px; color: var(--accent); }
.new { border-style: dashed; border-left-style: solid; }
.new-pill { color: var(--accent); border-color: var(--accent); border-style: dashed; }
.changed { display: inline-block; width: 7px; height: 7px; margin-left: 6px; border-radius: 50%; background: var(--accent); vertical-align: middle; }
.pill.failed { color: var(--error); border-color: var(--error); }
.handle { width: 10px; height: 10px; min-width: 0; min-height: 0; border-radius: 50%; background: var(--card); border: 2px solid var(--accent); }
.handle:hover, .handle.connecting { background: var(--accent); }
.editable .handle { width: 12px; height: 12px; }
.add, .remove {
  position: absolute; display: grid; place-items: center; padding: 0; cursor: pointer;
  border-radius: 50%; background: var(--card); color: var(--accent); border: 1.5px solid var(--accent);
}
.add { right: -34px; top: 50%; width: 20px; height: 20px; margin-top: -10px; }
.add:hover { background: var(--accent); color: var(--card); }
.remove { top: -9px; right: -9px; width: 18px; height: 18px; color: var(--error); border-color: var(--error); opacity: 0; transition: opacity 0.1s; }
.line-node:hover .remove { opacity: 1; }
.remove:hover { background: var(--error); color: var(--card); }
</style>
