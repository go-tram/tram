<script setup lang="ts">
import { computed, onBeforeUnmount, ref } from 'vue'
import {
  NAlert, NButton, NCollapseTransition, NEmpty, NIcon, NInput, NInputNumber, NSelect, NSpace, NTag, NText, NTooltip, NCode,
} from 'naive-ui'
import { InformationCircleOutline } from '@vicons/ionicons5'
import type { Stream } from '../types'
import { kindOf, lines, summary, type TapMessage } from '../tap'

const props = defineProps<{ stream: Stream; component?: string }>()

const component = ref(props.component ?? '')
const rate = ref<number | null>(20)
const keep = ref(500)
const search = ref('')
const running = ref(false)
const paused = ref(false)
const messages = ref<TapMessage[]>([])
const notices = ref<{ time: string; pod?: string; message: string }[]>([])
const dropped = ref(0)
const open = ref(new Set<number>())
const error = ref('')
let source: EventSource | undefined
let next = 0

const componentOptions = computed(() => {
  const s = props.stream.spec
  return [
    { label: 'All components', value: '' },
    { label: `source ${s.source.name}`, value: s.source.name },
    ...(s.stages ?? []).map((c) => ({ label: `stage ${c.name}`, value: c.name })),
    ...s.sinks.map((c) => ({ label: `sink ${c.name}`, value: c.name })),
  ]
})

function start() {
  stop()
  error.value = ''
  const params = new URLSearchParams()
  if (component.value) params.set('component', component.value)
  if (rate.value) params.set('rate', String(rate.value))
  const m = props.stream.metadata
  source = new EventSource(`/api/namespaces/${encodeURIComponent(m.namespace)}/streams/${encodeURIComponent(m.name)}/tap?${params}`)
  running.value = true
  source.addEventListener('event', (ev) => {
    const msg = JSON.parse((ev as MessageEvent).data)
    dropped.value += Number(msg.dropped ?? 0)
    if (paused.value) return
    messages.value.unshift({ id: next++, pod: msg.pod, dropped: msg.dropped, event: msg.event })
    if (messages.value.length > keep.value) messages.value.length = keep.value
  })
  source.addEventListener('info', (ev) => {
    const msg = JSON.parse((ev as MessageEvent).data)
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
  notices.value = []
  dropped.value = 0
}

function toggle(id: number) {
  const s = new Set(open.value)
  s.has(id) ? s.delete(id) : s.add(id)
  open.value = s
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

function sinkTag(m: TapMessage) {
  if (!m.event.sink) return undefined
  return m.event.sink.error ? 'error' : 'success'
}
function duration(d?: string) {
  if (!d) return ''
  const s = parseFloat(d)
  return s < 1 ? `${(s * 1000).toFixed(1)} ms` : `${s.toFixed(2)} s`
}

onBeforeUnmount(stop)
</script>

<template>
  <NSpace vertical>
    <NSpace align="center" size="small">
      <NSelect v-model:value="component" size="small" :options="componentOptions" style="width: 190px" :disabled="running" />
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
      <NInput v-model:value="search" size="small" placeholder="Search events" clearable style="width: 180px" />
      <NTooltip>
        <template #trigger><NIcon :component="InformationCircleOutline" :size="16" style="opacity: 0.6; cursor: help; display: block" /></template>
        The tap copies events at the source, every stage and every sink of every pod; the stream never waits for it.
        Events beyond the rate are dropped.
      </NTooltip>
      <NText v-if="dropped" depth="3" style="font-size: 12.5px">{{ dropped }} dropped</NText>
    </NSpace>
    <NAlert v-if="error" type="error" :title="error" closable @close="error = ''" />
    <div v-if="notices.length" class="notices mono">
      <div v-for="(n, i) in notices.slice(0, 5)" :key="i">{{ n.time }} <b v-if="n.pod">{{ n.pod }}</b> {{ n.message }}</div>
    </div>
    <NEmpty v-if="!shown.length" :description="running ? 'Waiting for events…' : 'Start the tap to see events'" style="margin: 40px 0" />
    <div v-for="m in shown" :key="m.id" class="event">
      <div class="row mono" @click="toggle(m.id)">
        <span class="t">{{ m.event.time ? new Date(m.event.time).toLocaleTimeString() : '' }}</span>
        <span class="pod">{{ m.pod }}</span>
        <NTag size="tiny" :bordered="false">{{ kindOf(m.event) }}</NTag>
        <b>{{ m.event.component }}</b>
        <span>{{ summary(m.event) }}</span>
        <NTag v-if="sinkTag(m)" size="tiny" :type="sinkTag(m)">
          {{ m.event.sink?.error ? 'error' : 'ok' }} {{ duration(m.event.sink?.duration) }}
        </NTag>
        <span v-if="m.event.sink?.error" class="err">{{ m.event.sink.error }}</span>
      </div>
      <NCollapseTransition :show="open.has(m.id)">
        <div class="lines mono">
          <div v-for="(l, i) in lines(m.event)" :key="i">
            <span class="label">{{ l.label }}</span> {{ l.text }} <span class="attrs">{{ l.attrs }}</span>
          </div>
        </div>
        <NCode :code="JSON.stringify(m.event, null, 2)" language="json" word-wrap class="raw" />
      </NCollapseTransition>
    </div>
  </NSpace>
</template>

<style scoped>
.event { border-bottom: 1px solid rgba(128, 128, 128, 0.18); }
.row { display: flex; gap: 12px; align-items: center; padding: 5px 4px; cursor: pointer; }
.row:hover { background: rgba(128, 128, 128, 0.08); }
.t { opacity: 0.6; width: 80px; }
.pod { opacity: 0.7; min-width: 120px; }
.err { color: #e88080; }
.lines { padding: 4px 0 6px 96px; }
.label { display: inline-block; min-width: 56px; opacity: 0.7; }
.attrs { opacity: 0.6; }
.raw { display: block; margin: 0 0 10px 96px; max-height: 360px; overflow: auto; font-size: 12px; }
.notices { opacity: 0.75; }
</style>
