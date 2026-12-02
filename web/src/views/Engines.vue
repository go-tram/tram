<script setup lang="ts">
import { computed, h, ref } from 'vue'
import { RouterLink, useRouter } from 'vue-router'
import { NAlert, NCard, NButton, NInput, NTag, type DataTableColumns } from 'naive-ui'
import PageHeader from '../components/PageHeader.vue'
import PagedTable from '../components/PagedTable.vue'
import ConditionTags from '../components/ConditionTags.vue'
import { errorText } from '../api'
import { useEngines, useEnginePods } from '../queries'
import { age } from '../format'
import { tagOf } from '../version'
import { engineLabel } from '../k8s'
import { state } from '../state'
import type { Engine } from '../types'

const router = useRouter()
const search = ref('')
const query = useEngines(() => state.namespace)
const podsQuery = useEnginePods(() => state.namespace)
const engines = computed<Engine[]>(() => query.data.value ?? [])
const loading = computed(() => query.isFetching.value)
const error = computed(() => (query.error.value ? errorText(query.error.value) : ''))
const load = () => query.refetch()

// The version of an Engine's instances: the image of the first of its pods,
// as the version the table's column shows.
const versionOf = computed(() => {
  const images = new Map<string, string>()
  for (const pod of podsQuery.data.value?.items ?? []) {
    const engine = pod.metadata.labels?.[engineLabel]
    const image = pod.spec.containers[0]?.image
    if (engine && image) images.set(`${pod.metadata.namespace}/${engine}`, image)
  }
  return images
})

const columns = computed<DataTableColumns<Engine>>(() => [
  {
    title: 'Name', key: 'name', sorter: (a, b) => a.metadata.name.localeCompare(b.metadata.name),
    render: (e) => h(RouterLink, { to: `/engines/${e.metadata.namespace}/${e.metadata.name}` }, { default: () => h('b', e.metadata.name) }),
  },
  ...(state.namespace ? [] : [{ title: 'Namespace', key: 'ns', render: (e: Engine) => e.metadata.namespace }]),
  {
    title: 'Ready', key: 'ready', width: 90,
    render: (e) => {
      const ready = e.status?.readyReplicas ?? 0, want = e.status?.replicas ?? e.spec.replicas ?? 1
      return h(NTag, { size: 'small', type: ready >= want && want > 0 ? 'success' : 'warning' }, { default: () => `${ready}/${want}` })
    },
  },
  { title: 'Workload', key: 'workload', width: 110, render: (e) => e.status?.workload ?? '–' },
  {
    title: 'Version', key: 'version', width: 110,
    render: (e) => {
      const image = versionOf.value.get(`${e.metadata.namespace}/${e.metadata.name}`)
      return image ? h('span', { class: 'mono', title: image }, tagOf(image)) : '–'
    },
  },
  { title: 'Streams', key: 'streams', width: 90, render: (e) => e.status?.streams ?? 0 },
  { title: 'Storage', key: 'storage', width: 100, render: (e) => e.spec.storage?.size ?? '–' },
  {
    title: 'Autoscaling', key: 'hpa', width: 120,
    render: (e) => (e.spec.autoscaling?.enabled ? `${e.spec.autoscaling.minReplicas ?? 1}–${e.spec.autoscaling.maxReplicas ?? '?'}` : '–'),
  },
  { title: 'Conditions', key: 'conditions', render: (e) => h(ConditionTags, { conditions: e.status?.conditions }) },
  { title: 'Age', key: 'age', width: 70, render: (e) => age(e.metadata.creationTimestamp) },
])

const shown = computed(() => engines.value.filter((e) => !search.value || e.metadata.name.includes(search.value)))
</script>

<template>
  <PageHeader title="Engines" :subtitle="state.namespace || 'all namespaces'">
    <NInput v-model:value="search" placeholder="Filter by name" clearable style="width: 220px" />
    <NButton @click="load">Refresh</NButton>
    <NButton type="primary" @click="router.push('/new/engines')">New Engine</NButton>
  </PageHeader>
  <NAlert v-if="error" type="error" :title="error" class="block" />
  <NCard size="small">
    <PagedTable
      :columns="columns" :data="shown" :loading="loading" :bordered="false"
      :row-key="(e: Engine) => e.metadata.namespace + '/' + e.metadata.name"
    />
  </NCard>
</template>
