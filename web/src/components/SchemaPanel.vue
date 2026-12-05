<script setup lang="ts">
import { computed } from 'vue'
import { useClipboard } from '@vueuse/core'
import { NButton, NEmpty, NScrollbar, NTag, NText, useMessage } from 'naive-ui'
import { docsUrl, type NodeKind } from '../builder'
import type { CatalogEntry, FieldDoc } from '../types'

// The fields of a component's spec, as COMPONENTS.md documents them, with
// a skeleton to copy into the editor. For a component with drivers, it shows
// the options of the driver in use.
const props = defineProps<{ entry?: CatalogEntry; driver?: string }>()
const message = useMessage()
const clipboard = useClipboard({ legacy: true })

const driver = computed(() => props.driver ?? props.entry?.drivers?.[0])
const own = computed(() => (props.entry?.fields ?? []).filter((f) => !props.entry?.drivers?.includes(f.name) || f.name === driver.value))
const driverFields = computed(() => (driver.value ? props.entry?.driverFields?.[driver.value] ?? [] : []))

function placeholder(f: FieldDoc): string {
  if (f.default && !/\s/.test(f.default)) return f.default
  const t = f.type.toLowerCase()
  if (t.startsWith('[]') || t.includes('list')) return '[]'
  if (t.includes('object') || t.includes('map')) return '{}'
  if (t.includes('int') || t.includes('number')) return '0'
  if (t.includes('bool')) return 'false'
  return "''"
}
function short(text: string) {
  // The first sentence: a period before a capital letter, not one in code.
  const first = text.split(/(?<=[a-z0-9)]\.)\s(?=[A-Z])/)[0].replace(/`/g, '')
  return first.length > 90 ? first.slice(0, 89) + '…' : first
}
function required(f: FieldDoc) {
  const r = (f.required ?? '').toLowerCase()
  if (r === 'yes') return 'required'
  if (r.startsWith('with')) return f.required!.replace(/`/g, '').toLowerCase()
  return 'optional'
}

// skeleton is YAML with every field, its default or an empty value, and a
// comment; the user deletes what is not needed.
const skeleton = computed(() => {
  if (!props.entry) return ''
  const lines: string[] = []
  const line = (indent: string, f: FieldDoc, value: string) =>
    lines.push(`${indent}${f.name}: ${value}`.padEnd(34) + ` # ${required(f)}. ${short(f.description)}`)
  for (const f of own.value) {
    if (f.name === 'driver' && driver.value) {
      line('', f, driver.value)
    } else if (f.name === driver.value && driverFields.value.length) {
      lines.push(`${f.name}:`.padEnd(34) + ` # options of the ${f.name} driver`)
      for (const d of driverFields.value) line('  ', d, placeholder(d))
    } else {
      line('', f, placeholder(f))
    }
  }
  if (driver.value && driverFields.value.length && !own.value.some((f) => f.name === driver.value)) {
    lines.push(`${driver.value}:`.padEnd(34) + ` # options of the ${driver.value} driver`)
    for (const d of driverFields.value) line('  ', d, placeholder(d))
  }
  return lines.join('\n') + '\n'
})

async function copy() {
  await clipboard.copy(skeleton.value)
  message.success('Copied')
}
</script>

<template>
  <div class="schema">
    <template v-if="entry && (own.length || driverFields.length)">
      <div class="schema-head">
        <NText strong>
          <span class="mono">{{ entry.type }}</span> {{ entry.kind }}<template v-if="driver"> · {{ driver }}</template>
        </NText>
        <div>
          <NButton size="tiny" @click="copy">Copy skeleton</NButton>
          <a :href="docsUrl(entry.kind as NodeKind, entry.type)" target="_blank" rel="noopener" style="margin-left: 6px">
            <NButton size="tiny" quaternary>Docs</NButton>
          </a>
        </div>
      </div>
      <NScrollbar style="max-height: 100%">
        <pre class="mono skeleton">{{ skeleton }}</pre>
        <div v-for="f in own" :key="f.name" class="field">
          <div>
            <span class="mono field-name">{{ f.name }}</span>
            <NTag size="tiny" :bordered="false">{{ f.type }}</NTag>
            <NTag v-if="required(f) !== 'optional'" size="tiny" :bordered="false" type="warning">{{ required(f) }}</NTag>
            <NText v-if="f.default" depth="3" style="font-size: 12px"> default {{ f.default }}</NText>
          </div>
          <NText depth="3" class="field-text">{{ f.description }}</NText>
        </div>
        <template v-if="driverFields.length">
          <NText strong style="display: block; margin: 12px 0 4px">Options of the {{ driver }} driver</NText>
          <div v-for="f in driverFields" :key="'d-' + f.name" class="field">
            <div>
              <span class="mono field-name">{{ f.name }}</span>
              <NTag size="tiny" :bordered="false">{{ f.type }}</NTag>
              <NTag v-if="required(f) !== 'optional'" size="tiny" :bordered="false" type="warning">{{ required(f) }}</NTag>
              <NText v-if="f.default" depth="3" style="font-size: 12px"> default {{ f.default }}</NText>
            </div>
            <NText depth="3" class="field-text">{{ f.description }}</NText>
          </div>
        </template>
      </NScrollbar>
    </template>
    <NEmpty v-else :description="entry ? `The ${entry.type} ${entry.kind} has no fields` : 'Put the cursor into a component'" style="margin-top: 40px" />
  </div>
</template>

<style scoped>
.schema { display: flex; flex-direction: column; height: 100%; min-height: 0; border: 1px solid rgba(128, 128, 128, 0.3); border-radius: 4px; padding: 10px 12px; box-sizing: border-box; }
.schema-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; }
.skeleton { margin: 0 0 12px; padding: 8px; font-size: 11.5px; white-space: pre; overflow-x: auto; background: rgba(128, 128, 128, 0.08); border-radius: 4px; }
.field { padding: 6px 0; border-top: 1px solid rgba(128, 128, 128, 0.15); }
.field-name { font-weight: 600; margin-right: 6px; }
.field-text { display: block; font-size: 12.5px; margin-top: 2px; }
</style>
