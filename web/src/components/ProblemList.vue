<script setup lang="ts">
import { NAlert, NSpace } from 'naive-ui'
import type { Problem } from '../types'

defineProps<{ valid?: boolean; problems: Problem[] }>()
</script>

<template>
  <NAlert v-if="valid" type="success" title="Valid">TRAM and the Kubernetes API server accept the resource.</NAlert>
  <NSpace v-else vertical>
    <NAlert v-for="(p, i) in problems" :key="i" type="error" :title="p.source === 'tram' ? 'TRAM' : 'Kubernetes'">
      <pre class="mono" style="white-space: pre-wrap; margin: 0">{{ p.message }}</pre>
    </NAlert>
  </NSpace>
</template>
