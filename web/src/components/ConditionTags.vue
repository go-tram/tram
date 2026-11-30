<script setup lang="ts">
import { NSpace, NTag, NTooltip } from 'naive-ui'
import type { Condition } from '../types'
import { progressConditions } from '../resources'

defineProps<{ conditions?: Condition[] }>()

// True is good for most conditions; progress conditions like Migrating are
// True while something is under way and False normally.
function tagType(c: Condition) {
  if (c.status === 'Unknown') return 'warning'
  if (progressConditions.includes(c.type)) return c.status === 'True' ? 'info' : 'default'
  return c.status === 'True' ? 'success' : 'error'
}
</script>

<template>
  <NSpace size="small">
    <NTooltip v-for="c in conditions ?? []" :key="c.type">
      <template #trigger>
        <NTag size="small" :type="tagType(c)" round>{{ c.type }}</NTag>
      </template>
      <div><b>{{ c.reason || c.status }}</b></div>
      <div v-if="c.message" style="max-width: 420px">{{ c.message }}</div>
    </NTooltip>
    <span v-if="!conditions?.length" style="opacity: 0.5">–</span>
  </NSpace>
</template>
