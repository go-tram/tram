<script setup lang="ts">
import { computed } from 'vue'
import { NTag } from 'naive-ui'

// The kind of a component as a tag, in its color: sources blue, stages in
// the primary color, sinks green; the same everywhere a kind shows.
const props = defineProps<{ kind: string; size?: 'tiny' | 'small' | 'medium' }>()
const types: Record<string, 'info' | 'success'> = { source: 'info', sink: 'success' }
const type = computed(() => types[props.kind] ?? 'primary')
</script>

<template>
  <NTag :size="size ?? 'small'" :bordered="false" :type="type">{{ kind }}</NTag>
</template>
