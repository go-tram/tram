<script setup lang="ts">
import { computed } from 'vue'
import { NInput, NSelect, NSwitch, NText } from 'naive-ui'
import { useEngines } from '../queries'
import type { Draft } from '../builder'

// The settings of a Stream in the draft, in one row above its graph: the
// Engines that run it and, while it is new, its namespace, name and whether
// it starts suspended. A Stream keeps its name; Suspend and Resume of a
// running one take effect right away.
const props = defineProps<{ draft: Draft; creating?: boolean }>()

// The Engines of the namespace, to choose from; a name may also be typed.
const engineQuery = useEngines(() => props.draft.namespace || 'default')
const engineOptions = computed(() => (engineQuery.data.value ?? []).map((e) => ({ label: e.metadata.name, value: e.metadata.name })))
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
    <label class="engines">
      <NText depth="3">Engines</NText>
      <NSelect
        v-model:value="draft.engines" size="small" multiple filterable tag :options="engineOptions"
        placeholder="The Engines that run it"
      />
    </label>
    <label v-if="creating">
      <NText depth="3">Suspended</NText>
      <NSwitch v-model:value="draft.suspended" size="small" />
    </label>
  </div>
</template>

<style scoped>
.settings { display: flex; align-items: center; gap: 20px; flex-wrap: wrap; margin-bottom: 8px; font-size: 13px; }
label { display: flex; align-items: center; gap: 8px; white-space: nowrap; }
.engines { flex: 1; min-width: 260px; max-width: 560px; }
</style>
