<script setup lang="ts">
import { computed } from 'vue'
import { NAlert, NCard, NEmpty, NGi, NGrid, NList, NListItem, NSpin, NStatistic, NTag, NButton } from 'naive-ui'
import PageHeader from '../components/PageHeader.vue'
import { errorText } from '../api'
import { depotProblems, lineProblems } from '../resources'
import { useDepots, useLines } from '../queries'
import { state } from '../state'
import type { Depot, Line } from '../types'

const depotQuery = useDepots(() => state.namespace)
const lineQuery = useLines(() => state.namespace)
const depots = computed<Depot[]>(() => depotQuery.data.value ?? [])
const lines = computed<Line[]>(() => lineQuery.data.value ?? [])
const loading = computed(() => depotQuery.isPending.value || lineQuery.isPending.value)
const errors = computed(() => [
  ...(depotQuery.error.value ? ['Depots: ' + errorText(depotQuery.error.value)] : []),
  ...(lineQuery.error.value ? ['Lines: ' + errorText(lineQuery.error.value)] : []),
])

const replicas = computed(() => depots.value.reduce((n, e) => n + (e.status?.replicas ?? 0), 0))
const ready = computed(() => depots.value.reduce((n, e) => n + (e.status?.readyReplicas ?? 0), 0))
const mounted = computed(() => lines.value.filter((s) => s.status?.mounted).length)
const suspended = computed(() => lines.value.filter((s) => s.spec.suspended).length)
const draining = computed(() => depots.value.reduce((n, e) => n + (e.status?.drainingVolumes ?? 0), 0))
const badDepots = computed(() => depots.value.map((e) => ({ e, p: depotProblems(e) })).filter((x) => x.p.length))
const badLines = computed(() => lines.value.map((s) => ({ s, p: lineProblems(s) })).filter((x) => x.p.length))
</script>

<template>
  <PageHeader title="Overview" :subtitle="state.namespace || 'all namespaces'">
    <NButton @click="$router.push('/lines/new')">Build a Line</NButton>
  </PageHeader>
  <NAlert v-for="e in errors" :key="e" type="error" :title="e" class="block" />
  <NSpin :show="loading">
    <NGrid :cols="5" :x-gap="12" :y-gap="12" responsive="screen" item-responsive>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Depots" :value="depots.length" /></NCard></NGi>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Ready instances"><template #default>{{ ready }} / {{ replicas }}</template></NStatistic></NCard></NGi>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Lines mounted"><template #default>{{ mounted }} / {{ lines.length }}</template></NStatistic></NCard></NGi>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Suspended lines" :value="suspended" /></NCard></NGi>
      <NGi span="5 m:1"><NCard size="small"><NStatistic label="Draining volumes" :value="draining" /></NCard></NGi>
    </NGrid>
    <NGrid :cols="2" :x-gap="12" :y-gap="12" style="margin-top: 12px" responsive="screen" item-responsive>
      <NGi span="2 l:1">
        <NCard size="small" title="Depots needing attention">
          <NEmpty v-if="!badDepots.length" description="All Depots are fine" />
          <NList v-else>
            <NListItem v-for="{ e, p } in badDepots" :key="e.metadata.namespace + e.metadata.name">
              <RouterLink :to="`/depots/${e.metadata.namespace}/${e.metadata.name}`"><b>{{ e.metadata.namespace }}/{{ e.metadata.name }}</b></RouterLink>
              <div><NTag v-for="x in p" :key="x" size="small" type="warning" style="margin: 4px 4px 0 0">{{ x }}</NTag></div>
            </NListItem>
          </NList>
        </NCard>
      </NGi>
      <NGi span="2 l:1">
        <NCard size="small" title="Lines needing attention">
          <NEmpty v-if="!badLines.length" description="All Lines are fine" />
          <NList v-else>
            <NListItem v-for="{ s, p } in badLines" :key="s.metadata.namespace + s.metadata.name">
              <RouterLink :to="`/lines/${s.metadata.namespace}/${s.metadata.name}`"><b>{{ s.metadata.namespace }}/{{ s.metadata.name }}</b></RouterLink>
              <div><NTag v-for="x in p" :key="x" size="small" type="error" style="margin: 4px 4px 0 0">{{ x }}</NTag></div>
            </NListItem>
          </NList>
        </NCard>
      </NGi>
    </NGrid>
  </NSpin>
</template>
