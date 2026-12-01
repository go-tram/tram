<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { NButton, NText } from 'naive-ui'
import PageHeader from '../components/PageHeader.vue'
import ResourceEditor from '../components/ResourceEditor.vue'
import { state } from '../state'
import type { Kind } from '../api'

const props = defineProps<{ kind: Kind }>()
const router = useRouter()
const editor = ref<InstanceType<typeof ResourceEditor>>()
const namespace = computed(() => state.namespace || 'default')

const templates: Record<Kind, (ns: string) => string> = {
  engines: (ns) => `apiVersion: io.tram.core/v1alpha1
kind: Engine
metadata:
  name: telemetry
  namespace: ${ns}
spec:
  replicas: 1
  resources:
    requests:
      cpu: 100m
      memory: 128Mi
    limits:
      memory: 512Mi
  ports:
    - name: otlp-http
      port: 4318
  runtime:
    logLevel: info
  # A volume per instance for buffer queues; the instances then run as a
  # StatefulSet.
  # storage:
  #   size: 1Gi
`,
  streams: (ns) => `apiVersion: io.tram.core/v1
kind: Stream
metadata:
  name: my-stream
  namespace: ${ns}
spec:
  engineRefs:
    - name: telemetry
  source:
    name: otlp
    type: otlp
    spec:
      http_port: 4318
  stages: []
  sinks:
    - name: out
      type: debug
      from: otlp
`,
}

onMounted(() => {
  if (editor.value) editor.value.text = templates[props.kind](namespace.value)
})

function saved(obj: Record<string, any>) {
  router.push(`/${props.kind}/${obj.metadata.namespace}/${obj.metadata.name}`)
}
</script>

<template>
  <PageHeader :title="kind === 'engines' ? 'New Engine' : 'New Stream from YAML'" :subtitle="`in ${namespace}`">
    <NButton v-if="kind === 'streams'" quaternary @click="router.push('/streams/new')">Build it in the graph</NButton>
  </PageHeader>
  <NText depth="3" class="block" style="display: block">
    Edit the resource and create it. Validate checks it with TRAM and the Kubernetes API server without creating it.
  </NText>
  <ResourceEditor ref="editor" :kind="kind" :namespace="namespace" @saved="saved" />
</template>
