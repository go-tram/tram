<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import {
  NAlert, NButton, NCard, NDescriptions, NDescriptionsItem, NSpace, NSpin, NTabPane, NTabs, NTag, NText,
  useDialog, useMessage,
} from 'naive-ui'
import ConditionTags from '../components/ConditionTags.vue'
import EventsTable from '../components/EventsTable.vue'
import PageHeader from '../components/PageHeader.vue'
import StreamMetricsGraph from '../components/StreamMetricsGraph.vue'
import ResourceEditor from '../components/ResourceEditor.vue'
import TapView from '../components/TapView.vue'
import TestPanel from '../components/TestPanel.vue'
import { api, errorText, resourcePath } from '../api'
import { age } from '../format'
import { streamProblems } from '../resources'
import { useQueryClient } from '@tanstack/vue-query'
import { useRefresh, useStreamDetail } from '../queries'
import { toYaml } from '../yaml'
import type { Stream, StreamDetail } from '../types'

const props = defineProps<{ ns: string; name: string }>()
const router = useRouter()
const route = useRoute()
const message = useMessage()
const dialog = useDialog()

const query = useStreamDetail(() => props.ns, () => props.name)
const detail = computed(() => query.data.value)
const error = computed(() => (query.error.value ? errorText(query.error.value) : ''))
const refresh = useRefresh()
// The tab is part of the URL, so a link can open it.
const tab = ref(String(route.query.tab ?? 'pipeline'))
watch(tab, (t) => router.replace({ query: { ...route.query, tab: t } }))
const selected = ref(String(route.query.component ?? ''))
const tapKey = ref(0)
const editor = ref<InstanceType<typeof ResourceEditor>>()

const path = computed(() => resourcePath('streams', props.ns, props.name))
const stream = computed(() => detail.value?.stream)


async function setSuspended(suspended: boolean) {
  try {
    await api.patch(path.value, { spec: { suspended } })
    message.success(suspended ? 'Suspended' : 'Resumed')
    refresh()
  } catch (e) {
    message.error(errorText(e))
  }
}

function remove() {
  dialog.error({
    title: 'Delete Stream',
    content: `The Stream ${props.name} is deleted and stops on all its Engines. A buffer source that is deleted no longer drains its queue.`,
    positiveText: 'Delete',
    negativeText: 'Cancel',
    onPositiveClick: async () => {
      try {
        await api.del(path.value)
        message.success('Deleted')
        refresh()
        router.push('/streams')
      } catch (e) {
        message.error(errorText(e))
        return false
      }
    },
  })
}

function tapComponent(name: string) {
  selected.value = name
  tapKey.value++
  tab.value = 'tap'
}

// The tests run against the YAML in the editor, so a change can be tested
// before it is applied.
function edited(): Record<string, any> | undefined {
  return editor.value?.parsed() ?? (stream.value ? JSON.parse(JSON.stringify(stream.value)) : undefined)
}

// A saved Stream shows right away; the refetch brings its status.
const client = useQueryClient()
function onSaved(obj: Record<string, any>) {
  client.setQueryData(['stream', props.ns, props.name], (old: StreamDetail | undefined) =>
    old ? { ...old, stream: obj as Stream } : old)
}

const problems = computed(() => (stream.value ? streamProblems(stream.value) : []))
const components = computed(() => {
  const s = stream.value?.spec
  if (!s) return []
  return [
    { kind: 'source', from: undefined as string | undefined, ...s.source },
    ...(s.stages ?? []).map((c) => ({ kind: 'stage', ...c })),
    ...s.sinks.map((c) => ({ kind: 'sink', ...c })),
  ]
})
</script>

<template>
  <PageHeader :title="name" :subtitle="`Stream in ${ns}`">
    <template #tags>
      <template v-if="stream">
        <NTag v-if="stream.spec.suspended">suspended</NTag>
        <NTag v-else-if="!problems.length" type="success">mounted</NTag>
        <NTag v-for="p in problems" :key="p" type="error">{{ p }}</NTag>
      </template>
    </template>
    <template v-if="stream">
      <NButton @click="router.push(`/build/${ns}/${name}`)">Open in builder</NButton>
      <NButton v-if="stream.spec.suspended" type="primary" @click="setSuspended(false)">Resume</NButton>
      <NButton v-else @click="setSuspended(true)">Suspend</NButton>
      <NButton type="error" ghost @click="remove">Delete</NButton>
    </template>
  </PageHeader>
  <NAlert v-if="error" type="error" :title="error" class="block" />
  <NSpin :show="!detail && !error">
    <NTabs v-if="detail && stream" v-model:value="tab" type="line" display-directive="show:lazy">
      <NTabPane name="pipeline" tab="Pipeline">
        <NSpace vertical size="large">
          <NCard size="small">
            <StreamMetricsGraph :stream="stream" :selected="selected" @select="tapComponent" />
            <NText depth="3" style="font-size: 12px">Click a component to tap it.</NText>
          </NCard>
          <NDescriptions bordered :column="2" label-placement="left" size="small">
            <NDescriptionsItem label="Mounted">{{ stream.status?.mounted ? 'yes' : 'no' }}</NDescriptionsItem>
            <NDescriptionsItem label="Age">{{ age(stream.metadata.creationTimestamp) }}</NDescriptionsItem>
            <NDescriptionsItem v-for="e in stream.spec.engineRefs ?? []" :key="e.name" :label="`Engine ${e.name}`" :span="2">
              <NSpace align="center">
                <RouterLink :to="`/engines/${ns}/${e.name}`">{{ e.name }}</RouterLink>
                <ConditionTags :conditions="stream.status?.engines?.find((x) => x.name === e.name)?.conditions" />
              </NSpace>
            </NDescriptionsItem>
          </NDescriptions>
          <NCard v-for="c in components" :key="c.name" size="small" :title="`${c.kind} ${c.name}`">
            <template #header-extra>
              <NSpace size="small">
                <NTag size="small" :bordered="false">{{ c.type }}</NTag>
                <NTag v-if="c.from" size="small" :bordered="false">from {{ c.from }}</NTag>
                <NButton size="tiny" @click="tapComponent(c.name)">Tap</NButton>
              </NSpace>
            </template>
            <pre class="mono" style="margin: 0; white-space: pre-wrap">{{ c.spec ? toYaml(c.spec) : '{}' }}</pre>
          </NCard>
        </NSpace>
      </NTabPane>
      <NTabPane name="yaml" tab="YAML" display-directive="show">
        <ResourceEditor ref="editor" :key="stream.metadata.uid as string" kind="streams" :namespace="ns" :original="stream" @saved="onSaved" />
      </NTabPane>
      <NTabPane name="test" tab="Test">
        <TestPanel :storage-key="`${ns}/${name}`" :stream="edited" />
      </NTabPane>
      <NTabPane name="tap" tab="Tap">
        <TapView :key="tapKey" :stream="stream" :component="selected" />
      </NTabPane>
      <NTabPane name="events" tab="Events">
        <EventsTable :events="detail.events" />
      </NTabPane>
    </NTabs>
  </NSpin>
</template>
