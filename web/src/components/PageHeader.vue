<script setup lang="ts">
import { NH2, NText } from 'naive-ui'

// The head of every page: the title with what it is on the left, tags next
// to it, the actions of the page on the right.
defineProps<{ title: string; subtitle?: string }>()
</script>

<template>
  <header class="page-header">
    <div class="page-title">
      <NH2 style="margin: 0">{{ title }}</NH2>
      <NText v-if="subtitle" depth="3">{{ subtitle }}</NText>
      <slot name="tags" />
    </div>
    <div class="page-actions">
      <slot />
    </div>
  </header>
</template>

<style scoped>
.page-header { display: flex; align-items: center; justify-content: space-between; gap: 16px; flex-wrap: wrap; min-height: 40px; margin-bottom: 16px; }
.page-title { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
.page-actions { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
</style>
