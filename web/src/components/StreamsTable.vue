<script setup lang="ts">
import { computed, h } from 'vue'
import { RouterLink } from 'vue-router'
import { NSpace, NSwitch, NTag, useMessage, type DataTableColumns } from 'naive-ui'
import PagedTable from './PagedTable.vue'
import StreamMetricsGraph from './StreamMetricsGraph.vue'
import { api, errorText, resourcePath } from '../api'
import { streamProblems } from '../resources'
import { useStreamWritten } from '../queries'
import { age } from '../format'
import type { Stream } from '../types'

// StreamsTable lists Streams the same way wherever they show: on the page
// of all Streams and on the page of the Engine they run on.
const props = defineProps<{
  streams: Stream[]
  loading?: boolean
  // showNamespace adds the column of the namespace, for a list across them.
  showNamespace?: boolean
}>()

const message = useMessage()
const written = useStreamWritten()

async function setSuspended(s: Stream, suspended: boolean) {
  try {
    await written(await api.patch<Stream>(resourcePath('streams', s.metadata.namespace, s.metadata.name), { spec: { suspended } }))
    message.success(`${s.metadata.name} ${suspended ? 'suspended' : 'resumed'}`)
  } catch (e) {
    message.error(errorText(e))
  }
}

const columns = computed<DataTableColumns<Stream>>(() => [
  // A row opens to the Stream's graph with the records per second of its
  // components. It only shows; the detail view of the Stream acts on it.
  { type: 'expand', renderExpand: (s) => h(StreamMetricsGraph, { stream: s, interactive: false }) },
  {
    title: 'Name', key: 'name', sorter: (a, b) => a.metadata.name.localeCompare(b.metadata.name),
    render: (s) => h(RouterLink, { to: `/streams/${s.metadata.namespace}/${s.metadata.name}` }, { default: () => h('b', s.metadata.name) }),
  },
  ...(props.showNamespace ? [{ title: 'Namespace', key: 'ns', render: (s: Stream) => s.metadata.namespace }] : []),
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
</script>

<template>
  <PagedTable
    :columns="columns" :data="streams" :loading="loading" :bordered="false"
    :row-key="(s: Stream) => s.metadata.namespace + '/' + s.metadata.name"
  />
</template>
