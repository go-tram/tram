<script setup lang="ts">
import StreamFlow from '../flow/StreamFlow.vue'
import type { NodeRates, Stream } from '../types'

// The read-only graph of a Stream; with rates, it shows the records per
// second of each component. Clicking a component selects it.
defineProps<{ stream: Stream; selected?: string; rates?: Record<string, NodeRates> }>()
const emit = defineEmits<{ select: [string] }>()
</script>

<template>
  <StreamFlow :stream="stream" :selected="selected" :rates="rates" @select="(n) => emit('select', n)" />
</template>
