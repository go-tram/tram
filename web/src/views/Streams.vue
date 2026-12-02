<script setup lang="ts">
import { computed, ref } from 'vue'
import { useRouter } from 'vue-router'
import { NAlert, NButton, NCard, NInput } from 'naive-ui'
import PageHeader from '../components/PageHeader.vue'
import StreamsTable from '../components/StreamsTable.vue'
import { errorText } from '../api'
import { useStreams } from '../queries'
import { state } from '../state'
import type { Stream } from '../types'

const router = useRouter()
const search = ref('')
const query = useStreams(() => state.namespace)
const streams = computed<Stream[]>(() => query.data.value ?? [])
const loading = computed(() => query.isFetching.value)
const error = computed(() => (query.error.value ? errorText(query.error.value) : ''))
const load = () => query.refetch()

const shown = computed(() => streams.value.filter((s) => !search.value || s.metadata.name.includes(search.value)))
</script>

<template>
  <PageHeader title="Streams" :subtitle="state.namespace || 'all namespaces'">
    <NInput v-model:value="search" placeholder="Filter by name" clearable style="width: 220px" />
    <NButton @click="load">Refresh</NButton>
    <NButton quaternary @click="router.push('/new/streams')">From YAML</NButton>
    <NButton type="primary" @click="router.push('/streams/new')">New Stream</NButton>
  </PageHeader>
  <NAlert v-if="error" type="error" :title="error" class="block" />
  <NCard size="small">
    <StreamsTable :streams="shown" :loading="loading" :show-namespace="!state.namespace" />
  </NCard>
</template>
