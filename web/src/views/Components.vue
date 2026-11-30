<script setup lang="ts">
import { computed, h, onMounted, ref } from 'vue'
import { NAlert, NDataTable, NH2, NInput, NSpace, NTag, NText, type DataTableColumns } from 'naive-ui'
import { api, errorText } from '../api'
import type { CatalogEntry } from '../types'

const entries = ref<CatalogEntry[]>([])
const error = ref('')
const search = ref('')

onMounted(async () => {
  try {
    entries.value = await api.get('/api/components')
  } catch (e) {
    error.value = errorText(e)
  }
})

const columns: DataTableColumns<CatalogEntry> = [
  {
    title: 'Kind', key: 'kind', width: 100,
    render: (r) => h(NTag, { size: 'small', type: r.kind === 'source' ? 'info' : r.kind === 'sink' ? 'success' : 'primary' }, { default: () => r.kind }),
  },
  { title: 'Type', key: 'type', width: 140, render: (r) => h('b', { class: 'mono' }, r.type) },
  {
    title: 'Drivers', key: 'drivers', width: 240,
    render: (r) => h(NSpace, { size: 'small' }, { default: () => (r.drivers ?? []).map((d) => h(NTag, { size: 'small', bordered: false }, { default: () => d })) }),
  },
  { title: 'Description', key: 'description' },
]

const shown = computed(() => {
  const q = search.value.toLowerCase()
  return entries.value.filter((e) => !q || `${e.kind} ${e.type} ${e.drivers?.join(' ')} ${e.description}`.toLowerCase().includes(q))
})
</script>

<template>
  <NH2>Components</NH2>
  <NText depth="3">The sources, stages and sinks this TRAM version knows, with their drivers, like <code>tram components</code>.</NText>
  <NInput v-model:value="search" placeholder="Search" clearable style="margin: 14px 0; width: 300px" />
  <NAlert v-if="error" type="error" :title="error" />
  <NDataTable :columns="columns" :data="shown" :bordered="false" size="small" />
</template>
