<script setup lang="ts">
import { computed, h, onMounted, ref, watch } from 'vue'
import { RouterLink, useRouter } from 'vue-router'
import { NAlert, NButton, NDataTable, NH2, NInput, NSpace, NSwitch, NTag, useMessage, type DataTableColumns } from 'naive-ui'
import { api, errorText, resourcePath } from '../api'
import { listStreams, streamProblems } from '../resources'
import { age } from '../format'
import { state } from '../state'
import type { Stream } from '../types'

const router = useRouter()
const message = useMessage()
const streams = ref<Stream[]>([])
const loading = ref(true)
const error = ref('')
const search = ref('')

async function load() {
  loading.value = true
  error.value = ''
  try {
    streams.value = await listStreams(state.namespace)
  } catch (e) {
    error.value = errorText(e)
  } finally {
    loading.value = false
  }
}
onMounted(load)
watch(() => state.namespace, load)

async function setSuspended(s: Stream, suspended: boolean) {
  try {
    const updated = await api.patch<Stream>(resourcePath('streams', s.metadata.namespace, s.metadata.name), { spec: { suspended } })
    Object.assign(s, updated)
    message.success(`${s.metadata.name} ${suspended ? 'suspended' : 'resumed'}`)
  } catch (e) {
    message.error(errorText(e))
  }
}

const columns = computed<DataTableColumns<Stream>>(() => [
  {
    title: 'Name', key: 'name', sorter: (a, b) => a.metadata.name.localeCompare(b.metadata.name),
    render: (s) => h(RouterLink, { to: `/streams/${s.metadata.namespace}/${s.metadata.name}` }, { default: () => h('b', s.metadata.name) }),
  },
  ...(state.namespace ? [] : [{ title: 'Namespace', key: 'ns', render: (s: Stream) => s.metadata.namespace }]),
  {
    title: 'Engines', key: 'engines',
    render: (s) => h(NSpace, { size: 'small' }, {
      default: () => (s.spec.engineRefs ?? []).map((r) => h(RouterLink, { to: `/engines/${s.metadata.namespace}/${r.name}` }, {
        default: () => h(NTag, { size: 'small', bordered: false }, { default: () => r.name }),
      })),
    }),
  },
  { title: 'Source', key: 'source', render: (s) => `${s.spec.source.type}` },
  { title: 'Stages', key: 'stages', width: 75, render: (s) => s.spec.stages?.length ?? 0 },
  { title: 'Sinks', key: 'sinks', width: 65, render: (s) => s.spec.sinks.length },
  {
    title: 'Status', key: 'status',
    render: (s) => {
      if (s.spec.suspended) return h(NTag, { size: 'small' }, { default: () => 'suspended' })
      const problems = streamProblems(s)
      if (!problems.length) return h(NTag, { size: 'small', type: 'success' }, { default: () => 'mounted' })
      return h(NSpace, { size: 'small' }, { default: () => problems.map((p) => h(NTag, { size: 'small', type: 'error' }, { default: () => p })) })
    },
  },
  {
    title: 'Run', key: 'run', width: 70,
    render: (s) => h(NSwitch, { size: 'small', value: !s.spec.suspended, 'onUpdate:value': (v: boolean) => setSuspended(s, !v) }),
  },
  { title: 'Age', key: 'age', width: 70, render: (s) => age(s.metadata.creationTimestamp) },
])

const shown = computed(() => streams.value.filter((s) => !search.value || s.metadata.name.includes(search.value)))
</script>

<template>
  <NSpace justify="space-between" align="center">
    <NH2 style="margin: 0">Streams</NH2>
    <NSpace>
      <NInput v-model:value="search" placeholder="Filter by name" clearable />
      <NButton @click="load">Refresh</NButton>
      <NButton type="primary" @click="router.push('/new/streams')">New Stream</NButton>
    </NSpace>
  </NSpace>
  <NAlert v-if="error" type="error" :title="error" style="margin-top: 12px" />
  <NDataTable :columns="columns" :data="shown" :loading="loading" :bordered="false" style="margin-top: 16px" :row-key="(s: Stream) => s.metadata.namespace + '/' + s.metadata.name" />
</template>
