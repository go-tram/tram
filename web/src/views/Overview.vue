<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { NAlert, NCard, NEmpty, NGi, NGrid, NList, NListItem, NSpin, NStatistic, NTag, NButton } from 'naive-ui'
import PageHeader from '../components/PageHeader.vue'
import { errorText } from '../api'
import { engineProblems, listEngines, listStreams, streamProblems } from '../resources'
import { state } from '../state'
import type { Engine, Stream } from '../types'

const engines = ref<Engine[]>([])
const streams = ref<Stream[]>([])
const loading = ref(true)
const errors = ref<string[]>([])

async function load() {
  loading.value = true
  errors.value = []
  const [e, s] = await Promise.allSettled([listEngines(state.namespace), listStreams(state.namespace)])
  if (e.status === 'fulfilled') engines.value = e.value
  else errors.value.push('Engines: ' + errorText(e.reason))
  if (s.status === 'fulfilled') streams.value = s.value
  else errors.value.push('Streams: ' + errorText(s.reason))
  loading.value = false
}
onMounted(load)
watch(() => state.namespace, load)

const replicas = computed(() => engines.value.reduce((n, e) => n + (e.status?.replicas ?? 0), 0))
const ready = computed(() => engines.value.reduce((n, e) => n + (e.status?.readyReplicas ?? 0), 0))
const mounted = computed(() => streams.value.filter((s) => s.status?.mounted).length)
const suspended = computed(() => streams.value.filter((s) => s.spec.suspended).length)
const draining = computed(() => engines.value.reduce((n, e) => n + (e.status?.drainingVolumes ?? 0), 0))
const badEngines = computed(() => engines.value.map((e) => ({ e, p: engineProblems(e) })).filter((x) => x.p.length))
const badStreams = computed(() => streams.value.map((s) => ({ s, p: streamProblems(s) })).filter((x) => x.p.length))
</script>

<template>
  <PageHeader title="Overview" :subtitle="state.namespace || 'all namespaces'">
    <NButton @click="$router.push('/build')">Build a Stream</NButton>
  </PageHeader>
  <NAlert v-for="e in errors" :key="e" type="error" :title="e" class="block" />
  <NSpin :show="loading">
    <NGrid :cols="5" :x-gap="12" :y-gap="12" responsive="screen" item-responsive>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Engines" :value="engines.length" /></NCard></NGi>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Ready instances"><template #default>{{ ready }} / {{ replicas }}</template></NStatistic></NCard></NGi>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Streams mounted"><template #default>{{ mounted }} / {{ streams.length }}</template></NStatistic></NCard></NGi>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Suspended streams" :value="suspended" /></NCard></NGi>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Draining volumes" :value="draining" /></NCard></NGi>
    </NGrid>
    <NGrid :cols="2" :x-gap="12" :y-gap="12" style="margin-top: 12px" responsive="screen" item-responsive>
      <NGi span="2 l:1">
        <NCard size="small" title="Engines needing attention">
          <NEmpty v-if="!badEngines.length" description="All Engines are fine" />
          <NList v-else>
            <NListItem v-for="{ e, p } in badEngines" :key="e.metadata.namespace + e.metadata.name">
              <RouterLink :to="`/engines/${e.metadata.namespace}/${e.metadata.name}`"><b>{{ e.metadata.namespace }}/{{ e.metadata.name }}</b></RouterLink>
              <div><NTag v-for="x in p" :key="x" size="small" type="warning" style="margin: 4px 4px 0 0">{{ x }}</NTag></div>
            </NListItem>
          </NList>
        </NCard>
      </NGi>
      <NGi span="2 l:1">
        <NCard size="small" title="Streams needing attention">
          <NEmpty v-if="!badStreams.length" description="All Streams are fine" />
          <NList v-else>
            <NListItem v-for="{ s, p } in badStreams" :key="s.metadata.namespace + s.metadata.name">
              <RouterLink :to="`/streams/${s.metadata.namespace}/${s.metadata.name}`"><b>{{ s.metadata.namespace }}/{{ s.metadata.name }}</b></RouterLink>
              <div><NTag v-for="x in p" :key="x" size="small" type="error" style="margin: 4px 4px 0 0">{{ x }}</NTag></div>
            </NListItem>
          </NList>
        </NCard>
      </NGi>
    </NGrid>
  </NSpin>
</template>
