<script setup lang="ts">
import { computed, ref } from 'vue'
import { useClipboard } from '@vueuse/core'
import { useRouter } from 'vue-router'
import {
  NAlert, NButton, NCard, NGrid, NGridItem, NH3, NSpace, NSpin, NTabPane, NTabs, NTag, NText, useDialog, useMessage,
} from 'naive-ui'
import CheckTag from '../components/CheckTag.vue'
import PageHeader from '../components/PageHeader.vue'
import StreamCanvas from '../components/StreamCanvas.vue'
import StreamSettings from '../components/StreamSettings.vue'
import TestPanel from '../components/TestPanel.vue'
import YamlEditor from '../components/YamlEditor.vue'
import { clearDraft, draftSummary, loadDraft, newDraft, setSource, type Draft } from '../builder'
import { useCatalog, useRefresh } from '../queries'
import { useStreamEditor } from '../streamEditor'
import { state } from '../state'
import { toYaml } from '../yaml'
import type { CatalogEntry, Stream } from '../types'

// A new Stream, built like a running one is edited: choose the source,
// then add stages and sinks in the graph and edit them in the drawer.
// Create makes the Stream and opens its page. The browser keeps the draft,
// so it survives a reload and can be continued later.
const router = useRouter()
const message = useMessage()
const dialog = useDialog()
const clipboard = useClipboard({ legacy: true })
const refresh = useRefresh()

const catalogQuery = useCatalog()
const catalog = computed<CatalogEntry[]>(() => catalogQuery.data.value ?? [])
const sources = computed(() => catalog.value.filter((c) => c.kind === 'source'))
const ed = useStreamEditor(ref<Stream>(), catalog)
const tab = ref('pipeline')

// A draft of an earlier visit is offered, not opened.
const saved = ref(loadDraft())
const fresh = () => newDraft(state.namespace || 'default')
ed.start(fresh())
const d = computed(() => ed.draft.value!)

function chooseSource(type: string) {
  ed.selectedId.value = setSource(d.value, catalog.value, type).id
}
function continueDraft() {
  if (saved.value) ed.start(saved.value as Draft)
  saved.value = undefined
}
function discardSaved() {
  clearDraft()
  saved.value = undefined
}
function startOver() {
  dialog.warning({
    title: 'Start over',
    content: 'The draft is discarded.',
    positiveText: 'Start over', negativeText: 'Cancel',
    onPositiveClick: () => {
      clearDraft()
      ed.start(fresh())
    },
  })
}

const yaml = computed(() => (ed.display.value ? toYaml(ed.display.value) : ''))
async function copyYaml() {
  await clipboard.copy(yaml.value)
  message.success('Copied')
}
function download() {
  const a = document.createElement('a')
  a.href = URL.createObjectURL(new Blob([yaml.value], { type: 'application/yaml' }))
  a.download = `${d.value.name}.yaml`
  a.click()
  URL.revokeObjectURL(a.href)
}

async function save() {
  const st = await ed.apply()
  if (!st) return
  refresh()
  router.push(`/streams/${st.metadata.namespace}/${st.metadata.name}`)
}
// Create asks first when the checks found problems or no Engine runs it.
function create() {
  let warn = ''
  if (ed.check.value && !ed.check.value.valid) {
    warn = 'TRAM or Kubernetes found problems, see the checks. The Stream may not run. Create it anyway?'
  } else if (!d.value.suspended && !d.value.engines.length) {
    warn = 'The Stream names no Engine, so no Engine runs it. Create it anyway?'
  }
  if (!warn) return save()
  dialog.warning({ title: 'Create', content: warn, positiveText: 'Create', negativeText: 'Cancel', onPositiveClick: save })
}

// The tests run against the draft.
function tested() {
  return ed.display.value ? JSON.parse(JSON.stringify(ed.display.value)) : undefined
}
</script>

<template>
  <PageHeader title="New Stream" :subtitle="d.source ? `${d.name} in ${d.namespace}` : 'Start with its source'">
    <template v-if="d.source">
      <NButton quaternary @click="startOver">Start over</NButton>
      <NButton quaternary @click="copyYaml">Copy YAML</NButton>
      <NButton quaternary @click="download">Download YAML</NButton>
    </template>
  </PageHeader>
  <NAlert v-if="ed.error.value" type="error" closable class="block" @close="ed.error.value = ''">
    <pre class="mono" style="white-space: pre-wrap; margin: 0">{{ ed.error.value }}</pre>
  </NAlert>

  <NSpin :show="!catalog.length">
    <NSpace v-if="!d.source" vertical size="large">
      <NAlert v-if="saved" type="info" :title="`Continue ${saved.name}?`">
        <NSpace vertical>
          <span>You left the Stream {{ saved.name }} in {{ saved.namespace }} unfinished: {{ draftSummary(saved) }}.</span>
          <NSpace>
            <NButton size="small" type="primary" @click="continueDraft">Continue</NButton>
            <NButton size="small" @click="discardSaved">Discard</NButton>
          </NSpace>
        </NSpace>
      </NAlert>
      <div>
        <NH3 style="margin: 0 0 4px">Where does the data come from?</NH3>
        <NText depth="3">Every Stream starts with one source. Choose it, then add stages and sinks in the graph.</NText>
      </div>
      <NGrid :cols="2" :x-gap="16" :y-gap="16" responsive="screen" item-responsive>
        <NGridItem v-for="c in sources" :key="c.type" span="2 m:1">
          <NCard hoverable class="source-choice" @click="chooseSource(c.type)">
            <NSpace align="center" size="small">
              <NText strong class="mono" style="font-size: 15px">{{ c.type }}</NText>
              <NTag v-for="dr in c.drivers ?? []" :key="dr" size="small" :bordered="false">{{ dr }}</NTag>
            </NSpace>
            <NText depth="3" style="display: block; margin-top: 6px">{{ c.description }}</NText>
          </NCard>
        </NGridItem>
      </NGrid>
    </NSpace>

    <NTabs v-else v-model:value="tab" type="line" display-directive="show:lazy">
      <template #suffix>
        <div class="changes">
          <CheckTag :ed="ed" />
          <NButton size="small" type="primary" :loading="ed.busy.value" :disabled="ed.localProblems.value.length > 0" @click="create">
            {{ d.suspended ? 'Create suspended' : 'Create' }}
          </NButton>
        </div>
      </template>
      <NTabPane name="pipeline" tab="Pipeline">
        <StreamCanvas :ed="ed" :catalog="catalog" :active="tab === 'pipeline'">
          <template #settings><StreamSettings :draft="d" creating /></template>
        </StreamCanvas>
      </NTabPane>
      <NTabPane name="yaml" tab="YAML">
        <YamlEditor :model-value="yaml" readonly />
      </NTabPane>
      <NTabPane name="test" tab="Test">
        <TestPanel :storage-key="`new/${d.namespace}/${d.name}`" :stream="tested" />
      </NTabPane>
    </NTabs>
  </NSpin>
</template>

<style scoped>
.source-choice { cursor: pointer; height: 100%; }
.source-choice:hover { border-color: #fdd100; }
.changes { display: flex; align-items: center; gap: 8px; margin-bottom: 4px; }
</style>
