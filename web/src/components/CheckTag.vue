<script setup lang="ts">
import { computed } from 'vue'
import { NAlert, NPopover, NSpace, NTag } from 'naive-ui'
import ProblemList from './ProblemList.vue'
import type { StreamEditor } from '../streamEditor'

// The result of the checks of a draft in a tag; its problems in a popover.
const props = defineProps<{ ed: StreamEditor }>()
const ed = props.ed

const summary = computed(() => {
  if (ed.localProblems.value.length) return { type: 'warning' as const, text: `${ed.localProblems.value.length} to fix` }
  if (ed.checking.value || !ed.check.value) return { type: 'default' as const, text: 'Checking…' }
  return ed.check.value.valid
    ? { type: 'success' as const, text: 'Valid' }
    : { type: 'error' as const, text: `${ed.check.value.problems.length} problems` }
})
</script>

<template>
  <NPopover trigger="hover" :disabled="summary.type === 'default' || summary.type === 'success'" style="max-width: 640px">
    <template #trigger><NTag size="small" :type="summary.type" :bordered="false">{{ summary.text }}</NTag></template>
    <NSpace vertical>
      <NAlert v-for="p in ed.localProblems.value" :key="p" type="warning" :show-icon="false">{{ p }}</NAlert>
      <ProblemList v-if="ed.check.value && !ed.check.value.valid" :problems="ed.check.value.problems" />
    </NSpace>
  </NPopover>
</template>
