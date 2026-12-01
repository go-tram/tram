<script setup lang="ts">
import { computed } from 'vue'
import { NTag } from 'naive-ui'

// The kind of a component as a tag, in its color: sources blue, stages in
// the primary color, sinks green; the same everywhere a kind shows.
const props = defineProps<{ kind: string; size?: 'tiny' | 'small' | 'medium' }>()
const type = computed(() => (props.kind === 'source' ? 'info' : props.kind === 'sink' ? 'success' : 'primary'))
</script>

<template>
  <NTag :size="size ?? 'small'" :bordered="false" :type="type">{{ kind }}</NTag>
</template>
