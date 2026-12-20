<script setup lang="ts">
import { computed } from 'vue'
import { NInput, NSelect, NSwitch, NText } from 'naive-ui'
import { useDepots } from '../queries'
import LineMetricsSettings from './LineMetricsSettings.vue'
import type { Draft } from '../builder'

// The settings of a Line in the draft, in one row above its graph: the
// Depots that run it, its node metrics and, while it is new, its namespace,
// name and whether it starts suspended. A Line keeps its name; Suspend and Resume of a
// running one take effect right away.
const props = defineProps<{ draft: Draft; creating?: boolean }>()

// The Depots of the namespace, to choose from; a name may also be typed.
const depotQuery = useDepots(() => props.draft.namespace || 'default')
const depotOptions = computed(() => (depotQuery.data.value ?? []).map((e) => ({ label: e.metadata.name, value: e.metadata.name })))
</script>

<template>
  <div class="settings">
    <template v-if="creating">
      <label>
        <NText depth="3">Namespace</NText>
        <NInput v-model:value="draft.namespace" size="small" style="width: 150px" />
      </label>
      <label>
        <NText depth="3">Name</NText>
        <NInput v-model:value="draft.name" size="small" style="width: 190px" />
      </label>
    </template>
    <label class="depots">
      <NText depth="3">Depots</NText>
      <NSelect
        v-model:value="draft.depots" size="small" multiple filterable tag :options="depotOptions"
        placeholder="The Depots that run it"
      />
    </label>
    <label v-if="creating">
      <NText depth="3">Suspended</NText>
      <NSwitch v-model:value="draft.suspended" size="small" />
    </label>
    <LineMetricsSettings :draft="draft" />
  </div>
</template>

<style scoped>
.settings { display: flex; align-items: center; gap: 20px; flex-wrap: wrap; margin-bottom: 8px; font-size: 13px; }
label { display: flex; align-items: center; gap: 8px; white-space: nowrap; }
.depots { flex: 1; min-width: 260px; max-width: 560px; }
</style>
