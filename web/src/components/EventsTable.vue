<script setup lang="ts">
import { h } from 'vue'
import { NAlert, NTag, type DataTableColumns } from 'naive-ui'
import PagedTable from './PagedTable.vue'
import { age } from '../format'
import type { EventInfo, Part } from '../types'

defineProps<{ events: Part<EventInfo> }>()
const columns: DataTableColumns<EventInfo> = [
  { title: 'Type', key: 'type', width: 90, render: (e) => h(NTag, { size: 'small', type: e.type === 'Warning' ? 'warning' : 'default' }, { default: () => e.type }) },
  { title: 'Reason', key: 'reason', width: 180 },
  { title: 'Message', key: 'message' },
  { title: 'Count', key: 'count', width: 70 },
  { title: 'Last', key: 'last', width: 70, render: (e) => age(e.last) },
]
</script>

<template>
  <NAlert v-if="events.error" type="warning" :title="'Events: ' + events.error" />
  <PagedTable v-else :columns="columns" :data="events.items" size="small" :bordered="false" />
</template>
