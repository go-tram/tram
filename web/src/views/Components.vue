<script setup lang="ts">
import { computed, h, onMounted, ref } from 'vue'
import { NAlert, NCard, NDataTable, NInput, NSpace, NTag, type DataTableColumns } from 'naive-ui'
import PageHeader from '../components/PageHeader.vue'
import SchemaPanel from '../components/SchemaPanel.vue'
import { loadCatalog } from '../catalog'
import { errorText } from '../api'
import type { CatalogEntry } from '../types'

const entries = ref<CatalogEntry[]>([])
const error = ref('')
const loading = ref(true)
const search = ref('')

onMounted(async () => {
  try {
    entries.value = await loadCatalog()
  } catch (e) {
    error.value = errorText(e)
  } finally {
    loading.value = false
  }
})

const kindType = (k: string) => (k === 'source' ? 'info' : k === 'sink' ? 'success' : 'primary')

const columns: DataTableColumns<CatalogEntry> = [
  // A row opens to the fields of the component.
  {
    type: 'expand',
    expandable: (r) => !!r.fields?.length,
    renderExpand: (r) => h(SchemaPanel, { entry: r, style: 'max-height: 520px' }),
  },
  {
    title: 'Kind', key: 'kind', width: 100,
    render: (r) => h(NTag, { size: 'small', bordered: false, type: kindType(r.kind) }, { default: () => r.kind }),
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
  <PageHeader title="Components" subtitle="The sources, stages and sinks of this TRAM version, like tram components">
    <NInput v-model:value="search" placeholder="Search" clearable style="width: 260px" />
  </PageHeader>
  <NAlert v-if="error" type="error" :title="error" class="block" />
  <NCard size="small">
    <NDataTable
      :columns="columns" :data="shown" :loading="loading" :bordered="false"
      :row-key="(r: CatalogEntry) => r.kind + '/' + r.type"
    />
  </NCard>
</template>
