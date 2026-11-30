<script setup lang="ts">
import { NResult, NButton } from 'naive-ui'
</script>

<template>
  <NResult status="404" title="Not found" description="This page does not exist.">
    <template #footer><RouterLink to="/"><NButton>Overview</NButton></RouterLink></template>
  </NResult>
</template>
