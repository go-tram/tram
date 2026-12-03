<script setup lang="ts">
import { computed, h, onBeforeUnmount, ref } from 'vue'
import {
  NAlert, NButton, NCode, NDataTable, NEmpty, NIcon, NInput, NInputNumber, NSelect, NSpace, NTag, NText, NTooltip,
  type DataTableColumns,
} from 'naive-ui'
import { InformationCircleOutline } from '@vicons/ionicons5'
import type { Stream } from '../types'
import { field, fieldLabels, fieldsOf, items, kindOf, lines, podField, signalOf, summary, validField, type TapEvent, type TapMessage } from '../tap'

const props = defineProps<{ stream: Stream; component?: string }>()

const rate = ref<number | null>(20)
const keep = ref(500)
const search = ref('')
const running = ref(false)
const paused = ref(false)
const messages = ref<TapMessage[]>([])
const notices = ref<{ time: string; pod?: string; message: string }[]>([])
// pods maps each pod of the tap to its last notice; 'tapping' while it is.
const pods = ref(new Map<string, string>())
const tapping = computed(() => [...pods.value].filter(([, state]) => state === 'tapping').length)
function setPod(pod: string, state: string) {
  pods.value = new Map(pods.value).set(pod, state)
}
const dropped = ref(0)
const expanded = ref<number[]>([])
const error = ref('')
let source: EventSource | undefined
let next = 0

// The fields shown as columns of the collapsed rows, kept per stream. Until
// they are chosen, the first event picks defaults for its signal.
const fieldDefaults = {
  logs: ['record.severity_text', 'record.body'],
  metrics: ['metric.name', 'metric.unit'],
  traces: ['span.name', 'span.status'],
}
const fieldsKey = `tram.tap.fields:${props.stream.metadata.namespace}/${props.stream.metadata.name}`
function loadFields(): string[] | null {
  try {
    const v = JSON.parse(localStorage.getItem(fieldsKey) ?? 'null')
    if (Array.isArray(v)) return v.filter((f) => typeof f === 'string' && validField(f))
  } catch { /* ignore a broken entry */ }
  return null
}
const chosen = ref<string[] | null>(loadFields())
const fields = computed(() => {
  if (chosen.value) return chosen.value
  const last = messages.value[messages.value.length - 1]
  return last ? fieldDefaults[signalOf(last.event)] : []
})
function setFields(v: string[]) {
  chosen.value = v.map((f) => f.trim()).filter(validField)
  localStorage.setItem(fieldsKey, JSON.stringify(chosen.value))
}
const labels = computed(() => fieldLabels(fields.value))

// The columns of the table: time, kind, component, summary, sink result, the
// chosen fields and the sink error, which takes the rest.
const fixedWidth = 85 + 70 + 130 + 85 + 115 + 36
const fieldWidth = (f: string) => (f === 'record.body' ? 420 : 180)
const columns = computed<DataTableColumns<TapMessage>>(() => [
  { type: 'expand', renderExpand: details },
  { title: 'time', key: 'time', width: 85, render: (m) => (m.event.time ? new Date(m.event.time).toLocaleTimeString() : '') },
  { title: 'kind', key: 'kind', width: 70, render: (m) => h(NTag, { size: 'tiny', bordered: false }, () => kindOf(m.event)) },
  { title: 'component', key: 'component', width: 130, ellipsis: { tooltip: true }, render: (m) => h('b', m.event.component) },
  { title: 'events', key: 'events', width: 85, render: (m) => summary(m.event) },
  {
    title: 'sink', key: 'sink', width: 115,
    render: (m) => m.event.sink && h(NTag, { size: 'tiny', type: m.event.sink.error ? 'error' : 'success' },
      () => `${m.event.sink?.error ? 'error' : 'ok'} ${duration(m.event.sink?.duration)}`),
  },
  ...fields.value.map((f, i) => ({
    key: `field:${f}`,
    title: () => h('span', { title: f }, labels.value[i]),
    width: fieldWidth(f),
    resizable: true,
    ellipsis: { tooltip: true },
    render: (m: TapMessage) => {
      const v = cell(m, f)
      return v ? v : h('span', { class: 'none', title: v === undefined ? 'not in this event' : 'empty' }, '–')
    },
  })),
  {
    title: '', key: 'error', minWidth: 120, ellipsis: { tooltip: true },
    render: (m) => m.event.sink?.error && h('span', { class: 'err' }, m.event.sink.error),
  },
])
const scrollX = computed(() => fixedWidth + fields.value.reduce((n, f) => n + fieldWidth(f), 0) + 200)

function details(m: TapMessage) {
  return h('div', { class: 'details' }, [
    h('div', { class: 'lines' }, [
      h('div', [h('span', { class: 'label' }, 'pod'), ' ', m.pod]),
      ...lines(m.event).map((l) => h('div', [h('span', { class: 'label' }, l.label), ` ${l.text} `, h('span', { class: 'attrs' }, l.attrs)])),
    ]),
    h(NCode, { code: JSON.stringify(m.event, null, 2), language: 'json', wordWrap: true, class: 'raw' }),
  ])
}

const rowProps = (m: TapMessage) => ({
  style: 'cursor: pointer',
  onClick: (e: MouseEvent) => {
    // Clicks inside the expanded details, e.g. to select text, keep them open.
    if ((e.target as HTMLElement).closest('.details')) return
    expanded.value = expanded.value.includes(m.id) ? expanded.value.filter((id) => id !== m.id) : [...expanded.value, m.id]
  },
})

// The fields seen in events so far, offered in the field select. Capped so a
// stream with ever new attribute keys cannot grow it without end.
const seen = new Set<string>([podField, ...Object.values(fieldDefaults).flat()])
const seenVersion = ref(0)
function discover(e: TapEvent) {
  let added = false
  for (const f of fieldsOf(e)) {
    if (seen.size >= 500) break
    if (!seen.has(f)) { seen.add(f); added = true }
  }
  if (added) seenVersion.value++
}
const fieldOptions = computed(() => {
  void seenVersion.value
  return [...new Set([...fields.value, ...seen])].sort().map((f) => ({ label: f, value: f }))
})

// cell is a field of the first record, metric or span of an event;
// undefined if it does not apply to its signal.
function cell(m: TapMessage, f: string) {
  if (f === podField) return m.pod
  const first = items(m.event)[0]
  return first ? field(first, f) : undefined
}

function start() {
  stop()
  error.value = ''
  const params = new URLSearchParams()
  if (props.component) params.set('component', props.component)
  if (rate.value) params.set('rate', String(rate.value))
  const m = props.stream.metadata
  source = new EventSource(`/api/namespaces/${encodeURIComponent(m.namespace)}/streams/${encodeURIComponent(m.name)}/tap?${params}`)
  running.value = true
  pods.value = new Map()
  source.addEventListener('event', (ev) => {
    const msg = JSON.parse((ev as MessageEvent).data)
    dropped.value += Number(msg.dropped ?? 0)
    if (!pods.value.has(msg.pod)) setPod(msg.pod, 'tapping')
    if (paused.value) return
    discover(msg.event)
    messages.value.unshift({ id: next++, pod: msg.pod, dropped: msg.dropped, event: msg.event })
    if (messages.value.length > keep.value) messages.value.length = keep.value
  })
  source.addEventListener('info', (ev) => {
    const msg = JSON.parse((ev as MessageEvent).data)
    if (msg.pod) setPod(msg.pod, msg.message)
    // Pods being tapped show in the pod count; notices are for the rest.
    if (msg.message === 'tapping') return
    notices.value.unshift({ time: new Date().toLocaleTimeString(), ...msg })
    if (notices.value.length > 50) notices.value.length = 50
  })
  source.addEventListener('failed', (ev) => {
    error.value = JSON.parse((ev as MessageEvent).data).message
    stop()
  })
  source.onerror = () => {
    // The server ends the stream on errors; EventSource would reconnect at
    // once, which hides the cause.
    if (source?.readyState === EventSource.CLOSED || source?.readyState === EventSource.CONNECTING) {
      if (!error.value) error.value = 'The tap ended. Check that you may create pods/portforward in this namespace.'
      stop()
    }
  }
}

function stop() {
  source?.close()
  source = undefined
  running.value = false
}

function clear() {
  messages.value = []
  expanded.value = []
  notices.value = []
  dropped.value = 0
}

const shown = computed(() => {
  const q = search.value.trim().toLowerCase()
  if (!q) return messages.value
  return messages.value.filter((m) => JSON.stringify(m.event).toLowerCase().includes(q) || m.pod.includes(q))
})

function download() {
  const text = messages.value.slice().reverse().map((m) => JSON.stringify({ pod: m.pod, ...m.event })).join('\n') + '\n'
  const a = document.createElement('a')
  a.href = URL.createObjectURL(new Blob([text], { type: 'application/x-ndjson' }))
  a.download = `${props.stream.metadata.name}-tap.ndjson`
  a.click()
  URL.revokeObjectURL(a.href)
}

function duration(d?: string) {
  if (!d) return ''
  const s = parseFloat(d)
  return s < 1 ? `${(s * 1000).toFixed(1)} ms` : `${s.toFixed(2)} s`
}

onBeforeUnmount(stop)
</script>

<template>
  <div class="tap">
    <NSpace align="center" size="small">
      <NInputNumber v-model:value="rate" size="small" :min="0" placeholder="no limit" style="width: 150px" :disabled="running">
        <template #suffix>events/s</template>
      </NInputNumber>
      <NInputNumber v-model:value="keep" size="small" :min="10" :max="5000" style="width: 135px">
        <template #suffix>kept</template>
      </NInputNumber>
      <NButton v-if="!running" size="small" type="primary" @click="start">Start tap</NButton>
      <NButton v-else size="small" type="warning" @click="stop">Stop</NButton>
      <NButton size="small" :disabled="!running" @click="paused = !paused">{{ paused ? 'Resume' : 'Pause' }}</NButton>
      <NButton size="small" @click="clear">Clear</NButton>
      <NButton size="small" :disabled="!messages.length" @click="download">Download NDJSON</NButton>
      <NSelect
        :value="fields" size="small" multiple filterable tag clearable max-tag-count="responsive"
        :options="fieldOptions" placeholder="Fields in rows" style="width: 320px"
        @update:value="setFields"
      />
      <NTooltip placement="bottom-end" :style="{ maxWidth: '380px' }">
        <template #trigger><NIcon :component="InformationCircleOutline" :size="16" style="opacity: 0.6; cursor: help; display: block" /></template>
        Fields shown in the collapsed rows; pod is the pod an event came from. Other fields come from the first record, metric or span of each event. Name them like in CEL:
        record.body, record.attributes["http.route"], resource.attributes["service.name"], scope.name, span.name.
        Fields seen in events are offered; type to add others.
      </NTooltip>
      <NInput v-model:value="search" size="small" placeholder="Search events" clearable style="width: 180px" />
      <NTooltip placement="bottom-end" :style="{ maxWidth: '380px' }">
        <template #trigger><NIcon :component="InformationCircleOutline" :size="16" style="opacity: 0.6; cursor: help; display: block" /></template>
        The tap copies the events of this component on every pod; the stream never waits for it.
        Events beyond the rate are dropped.
      </NTooltip>
      <NTooltip v-if="pods.size" placement="bottom-end">
        <template #trigger>
          <NText depth="3" style="font-size: 12.5px; cursor: help">{{ tapping }} {{ tapping === 1 ? 'pod' : 'pods' }} tapped</NText>
        </template>
        <div v-for="[pod, state] in pods" :key="pod" class="mono">{{ pod }} <span style="opacity: 0.7">{{ state }}</span></div>
      </NTooltip>
      <NText v-if="dropped" depth="3" style="font-size: 12.5px">{{ dropped }} dropped</NText>
    </NSpace>
    <NAlert v-if="error" type="error" :title="error" closable @close="error = ''" />
    <div v-if="notices.length" class="notices mono">
      <div v-for="(n, i) in notices.slice(0, 5)" :key="i">{{ n.time }} <b v-if="n.pod">{{ n.pod }}</b> {{ n.message }}</div>
    </div>
    <NDataTable
      class="table mono" size="small" flex-height virtual-scroll :min-row-height="34"
      :columns="columns" :data="shown" :row-key="(m: TapMessage) => m.id" :row-props="rowProps"
      :scroll-x="scrollX" :expanded-row-keys="expanded" @update:expanded-row-keys="(k: Array<string | number>) => (expanded = k as number[])"
    >
      <template #empty>
        <NEmpty :description="running ? 'Waiting for events…' : 'Start the tap to see events'" />
      </template>
    </NDataTable>
  </div>
</template>

<style scoped>
.tap { display: flex; flex-direction: column; gap: 12px; height: 100%; }
.table { flex: 1; min-height: 240px; }
.table :deep(.none) { opacity: 0.35; }
.table :deep(.err) { color: #e88080; }
.table :deep(.lines) { padding: 2px 0 6px; }
.table :deep(.label) { display: inline-block; min-width: 56px; opacity: 0.7; }
.table :deep(.attrs) { opacity: 0.6; }
.table :deep(.raw) { display: block; margin-bottom: 6px; max-height: 360px; overflow: auto; font-size: 12px; }
.notices { opacity: 0.75; }
</style>
