<script setup lang="ts">
import { computed, h, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import {
  NAlert, NButton, NCard, NEmpty, NForm, NFormItem, NGrid, NGridItem, NH3, NInput, NSelect, NSpace,
  NSpin, NStep, NSteps, NSwitch, NTabPane, NTabs, NTag, NText, useDialog, useMessage,
} from 'naive-ui'
import BuilderGraph from '../components/BuilderGraph.vue'
import PageHeader from '../components/PageHeader.vue'
import ProblemList from '../components/ProblemList.vue'
import TestPanel from '../components/TestPanel.vue'
import YamlEditor from '../components/YamlEditor.vue'
import SchemaPanel from '../components/SchemaPanel.vue'
import { loadCatalog } from '../catalog'
import { ApiError, api, errorText, resourcePath } from '../api'
import {
  addSink, branchStage, changeDriver, docsUrl, changeType, clearDraft, driverOf, fromStream, insertBetween, loadDraft,
  draftSummary, managedElsewhere, newDraft, nodes, problems, reconnect, remove, rename, saveDraft, setSource, sourceName, toStream, upstream,
  type BuilderNode, type Draft,
} from '../builder'
import { listEngines } from '../resources'
import { state } from '../state'
import { toYaml } from '../yaml'
import type { CatalogEntry, Engine, Problem, StreamDetail } from '../types'

// Builds a Stream resource from components picked from the catalog, checks
// and tests it, and creates or applies it as the signed-in user. Without
// ns and name it builds a new Stream; with them it edits that one.
const props = defineProps<{ ns?: string; name?: string }>()
const router = useRouter()
const message = useMessage()
const dialog = useDialog()

const catalog = ref<CatalogEntry[]>([])
const engines = ref<Engine[]>([])
const draft = ref<Draft>()
const selectedId = ref<number>()
const loading = ref(true)
const error = ref('')
const busy = ref(false)
const check = ref<{ valid: boolean; problems: Problem[] }>()
const checking = ref(false)
const tab = ref('checks')

const editing = computed(() => !!props.ns && !!props.name)
const d = computed(() => draft.value!)
const all = computed(() => (draft.value ? nodes(draft.value) : []))
const selected = computed(() => all.value.find((n) => n.id === selectedId.value))
const stream = computed(() => (draft.value ? toStream(draft.value) : undefined))
const localProblems = computed(() => (draft.value ? problems(draft.value) : []))
const yamlPreview = computed(() => (stream.value ? toYaml(stream.value) : ''))
const managedBy = computed(() => managedElsewhere(draft.value?.original))
// A draft of an earlier visit, offered on the first step instead of opened.
const savedDraft = ref<Draft>()

// The workflow: pick the source, build the pipeline, create the Stream.
const step = computed(() => {
  if (!draft.value?.source) return 1
  return !localProblems.value.length && check.value?.valid ? 3 : 2
})

onMounted(async () => {
  try {
    catalog.value = await loadCatalog()
    if (editing.value) {
      const detail = await api.get<StreamDetail>(resourcePath('streams', props.ns!, props.name!))
      draft.value = reactive(fromStream(detail.stream)) as Draft
    } else {
      const saved = loadDraft()
      if (saved) savedDraft.value = saved
      draft.value = reactive(newDraft(state.namespace || 'default')) as Draft
    }
    selectedId.value = draft.value.source?.id
  } catch (e) {
    error.value = errorText(e)
  } finally {
    loading.value = false
  }
})

watch(() => draft.value?.namespace, async (ns) => {
  if (!ns) return
  try {
    engines.value = await listEngines(ns)
  } catch {
    engines.value = []
  }
}, { immediate: true })

// Every change is kept as the draft and checked after a pause in typing.
let timer: number | undefined
watch(draft, () => {
  if (!draft.value) return
  // A draft without a source would replace the one offered to continue.
  if (draft.value.source) {
    saveDraft(draft.value)
    savedDraft.value = undefined
  }
  check.value = undefined
  clearTimeout(timer)
  timer = window.setTimeout(validate, 800)
}, { deep: true })
onBeforeUnmount(() => clearTimeout(timer))

async function validate() {
  if (!stream.value || localProblems.value.length) return
  checking.value = true
  try {
    check.value = await api.post('/api/check/validate', { stream: stream.value })
  } catch (e) {
    check.value = { valid: false, problems: [{ source: 'kubernetes', message: errorText(e) }] }
  } finally {
    checking.value = false
  }
}

const engineOptions = computed(() => engines.value.map((e) => ({ label: e.metadata.name, value: e.metadata.name })))

function typeOptions(kind: string) {
  return catalog.value.filter((c) => c.kind === kind).map((c) => ({ label: c.type, value: c.type }))
}
function entry(n: BuilderNode) {
  return catalog.value.find((c) => c.kind === n.kind && c.type === n.type)
}

function byName(name: string) {
  return all.value.find((n) => n.name === name)
}
// The graph adds, inserts and reconnects components by name.
function onAdd(parent: string, kind: 'stage' | 'sink', type: string) {
  const p = byName(parent)
  if (!p) return
  const n = kind === 'stage' ? branchStage(d.value, catalog.value, p, type) : addSink(d.value, catalog.value, p, type)
  selectedId.value = n.id
}
function onInsert(parent: string, child: string, type: string) {
  const p = byName(parent)
  const c = byName(child)
  if (p && c) selectedId.value = insertBetween(d.value, catalog.value, p, c, type).id
}
function onReconnect(child: string, parent: string) {
  const c = byName(child)
  const p = byName(parent)
  if (c && p && !reconnect(d.value, c, p)) message.warning(`${child} cannot read from ${parent}`)
}
function canConnect(child: string, parent: string) {
  const c = byName(child)
  return !!c && upstream(d.value, c).some((n) => n.name === parent)
}
const stageTypes = computed(() => typeOptions('stage').map((o) => o.value))
const sinkTypes = computed(() => typeOptions('sink').map((o) => o.value))
function chooseSource(type: string) {
  selectedId.value = setSource(d.value, catalog.value, type).id
}
function continueDraft() {
  if (!savedDraft.value) return
  draft.value = reactive(savedDraft.value) as Draft
  savedDraft.value = undefined
  selectedId.value = draft.value.source?.id
}
function discardDraft() {
  clearDraft()
  savedDraft.value = undefined
}
// Removing the source keeps the rest; the next source takes its place.
// Removing a component can be undone for a while: the stages and sinks that
// read from a removed stage were moved to its parent, which is easy to miss.
function removeNode(n: BuilderNode) {
  const before = JSON.stringify(d.value)
  const selectedBefore = selectedId.value
  const parent = all.value.find((x) => x.name === n.from) ?? d.value.source
  remove(d.value, n)
  if (selectedId.value === n.id || n.kind === 'source') selectedId.value = n.kind === 'source' ? undefined : parent?.id
  const note = message.info(() => h('span', [
    `${n.name} removed `,
    h(NButton, {
      text: true, type: 'primary', size: 'small', style: 'margin-left: 6px',
      onClick: () => {
        const original = d.value.original
        draft.value = reactive({ ...JSON.parse(before), original }) as Draft
        selectedId.value = selectedBefore
        note.destroy()
      },
    }, { default: () => 'Undo' }),
  ]), { duration: 6000 })
}
function removeSelected() {
  if (selected.value) removeNode(selected.value)
}
function onRemove(name: string) {
  const n = byName(name)
  if (n) removeNode(n)
}
// Delete or Backspace removes the selected stage or sink, unless the user
// types somewhere.
function onKey(ev: KeyboardEvent) {
  if (ev.key !== 'Delete' && ev.key !== 'Backspace') return
  const el = ev.target as HTMLElement | null
  if (el && (el.isContentEditable || ['INPUT', 'TEXTAREA', 'SELECT'].includes(el.tagName))) return
  const n = selected.value
  if (!n || n.kind === 'source') return
  ev.preventDefault()
  removeNode(n)
}
onMounted(() => window.addEventListener('keydown', onKey))
onBeforeUnmount(() => window.removeEventListener('keydown', onKey))
const sources = computed(() => catalog.value.filter((c) => c.kind === 'source'))
function select(name: string) {
  selectedId.value = all.value.find((n) => n.name === name)?.id
}

const fromOptions = computed(() => {
  const n = selected.value
  if (!n || n.kind === 'source') return []
  return upstream(d.value, n).map((c) => ({ label: `${c.name} (${c.kind})`, value: c.name }))
})

function onRename(value: string) {
  if (selected.value) rename(d.value, selected.value, value.trim())
}
function onType(type: string) {
  const n = selected.value
  if (!n) return
  const apply = () => changeType(catalog.value, n, type)
  if (n.specText.trim()) {
    dialog.warning({
      title: 'Change the type',
      content: `The spec of ${n.name} is replaced by an example of ${type}.`,
      positiveText: 'Change', negativeText: 'Cancel', onPositiveClick: apply,
    })
  } else {
    apply()
  }
}
function onDriver(driver: string) {
  if (!selected.value) return
  try {
    changeDriver(catalog.value, selected.value, driver)
  } catch (e) {
    message.error('Fix the YAML of the spec first: ' + errorText(e))
  }
}
function resetSpec() {
  if (selected.value) changeType(catalog.value, selected.value, selected.value.type)
}

function startOver() {
  dialog.warning({
    title: 'Start over',
    content: 'The draft is discarded.',
    positiveText: 'Start over', negativeText: 'Cancel',
    onPositiveClick: () => {
      clearDraft()
      draft.value = reactive(newDraft(d.value.namespace)) as Draft
      selectedId.value = undefined
    },
  })
}

function download() {
  const a = document.createElement('a')
  a.href = URL.createObjectURL(new Blob([yamlPreview.value], { type: 'application/yaml' }))
  a.download = `${d.value.name}.yaml`
  a.click()
  URL.revokeObjectURL(a.href)
}

async function copyYaml() {
  await navigator.clipboard.writeText(yamlPreview.value)
  message.success('Copied')
}

async function save() {
  if (localProblems.value.length || !stream.value) return
  busy.value = true
  try {
    const obj = stream.value
    const saved = editing.value
      ? await api.put<any>(resourcePath('streams', props.ns!, props.name!), obj)
      : await api.post<any>(resourcePath('streams', obj.metadata.namespace), obj)
    message.success(editing.value ? 'Applied' : 'Created')
    if (!editing.value) clearDraft()
    router.push(`/streams/${saved.metadata.namespace}/${saved.metadata.name}`)
  } catch (e) {
    if (e instanceof ApiError && e.conflict) {
      error.value = editing.value
        ? 'The Stream changed since the builder opened it. Reload the page to build on the newer version.'
        : `A Stream ${d.value.name} exists in ${d.value.namespace} already. Choose another name, or open it in the builder.`
    } else {
      error.value = errorText(e)
    }
  } finally {
    busy.value = false
  }
}

async function confirmSave() {
  if (!check.value) await validate()
  const warn = check.value && !check.value.valid
    ? 'TRAM or Kubernetes found problems, see Checks. The Stream may not run. Continue anyway?'
    : managedBy.value
    ? `This Stream is managed by ${managedBy.value}, which may overwrite the change. Apply anyway?`
    : !d.value.suspended && !d.value.engines.length
      ? 'The Stream names no Engine, so no Engine runs it. Create it anyway?'
      : ''
  if (!warn) return save()
  dialog.warning({ title: editing.value ? 'Apply' : 'Create', content: warn, positiveText: 'Continue', negativeText: 'Cancel', onPositiveClick: save })
}

// The tests run against the stream as built so far.
function testStream() {
  return stream.value ? JSON.parse(JSON.stringify(stream.value)) : undefined
}
</script>

<template>
  <PageHeader :title="editing ? `Build ${name}` : 'Stream Builder'" :subtitle="editing ? `Stream in ${ns}` : 'Build a Stream step by step'">
    <template v-if="draft?.source">
      <NButton v-if="!editing" quaternary @click="startOver">Start over</NButton>
      <NButton quaternary @click="copyYaml">Copy YAML</NButton>
      <NButton quaternary @click="download">Download YAML</NButton>
      <NButton :loading="checking" :disabled="localProblems.length > 0" @click="validate">Validate</NButton>
      <NButton type="primary" :loading="busy" :disabled="localProblems.length > 0" @click="confirmSave">
        {{ editing ? 'Apply' : d.suspended ? 'Create suspended' : 'Create and mount' }}
      </NButton>
    </template>
  </PageHeader>

  <NAlert v-if="error" type="error" closable class="block" @close="error = ''">
    <pre class="mono" style="white-space: pre-wrap; margin: 0">{{ error }}</pre>
  </NAlert>
  <NAlert v-if="managedBy" type="warning" class="block" :title="`Managed by ${managedBy}`">
    Changes made here are overwritten when {{ managedBy }} syncs the Stream. Change its source instead, e.g. with the YAML from here.
  </NAlert>

  <NSteps v-if="draft && !editing" :current="step" size="small" class="block" style="max-width: 760px">
    <NStep title="Source" description="Where the data comes from" />
    <NStep title="Pipeline" description="Stages and sinks" />
    <NStep title="Create" description="Check, test and mount" />
  </NSteps>

  <NSpin :show="loading">
    <NSpace v-if="draft && !d.source" vertical size="large">
      <NAlert v-if="savedDraft" type="info" :title="`Continue ${savedDraft.name}?`">
        <NSpace vertical>
          <span>You left the Stream {{ savedDraft.name }} in {{ savedDraft.namespace }} unfinished: {{ draftSummary(savedDraft) }}.</span>
          <NSpace>
            <NButton size="small" type="primary" @click="continueDraft">Continue</NButton>
            <NButton size="small" @click="discardDraft">Discard</NButton>
          </NSpace>
        </NSpace>
      </NAlert>
      <div>
        <NH3 style="margin: 0 0 4px">Where does the data come from?</NH3>
        <NText depth="3">
          {{ d.stages.length || d.sinks.length
            ? 'Choose the new source; the stages and sinks that read from the old one read from it.'
            : 'Every Stream starts with one source. Choose it, then add stages and sinks in the graph.' }}
        </NText>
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

    <NSpace v-else-if="draft" vertical size="large">
      <NCard size="small" title="Stream">
        <NForm label-placement="top" :show-feedback="false">
          <NGrid :cols="24" :x-gap="16">
            <NGridItem :span="5">
              <NFormItem label="Namespace">
                <NInput v-model:value="d.namespace" :disabled="editing" />
              </NFormItem>
            </NGridItem>
            <NGridItem :span="6">
              <NFormItem label="Name">
                <NInput v-model:value="d.name" :disabled="editing" />
              </NFormItem>
            </NGridItem>
            <NGridItem :span="9">
              <NFormItem label="Engines that run it">
                <NSelect v-model:value="d.engines" multiple filterable tag :options="engineOptions" placeholder="Choose Engines" />
              </NFormItem>
            </NGridItem>
            <NGridItem :span="4">
              <NFormItem label="Suspended">
                <NSwitch v-model:value="d.suspended" />
              </NFormItem>
            </NGridItem>
          </NGrid>
        </NForm>
      </NCard>

      <NCard size="small" title="Pipeline">
        <BuilderGraph
          v-if="stream" :stream="stream" :selected="selected?.name" :stage-types="stageTypes" :sink-types="sinkTypes"
          :can-connect="canConnect" @select="select" @add="onAdd" @insert="onInsert" @reconnect="onReconnect" @remove="onRemove"
        />
        <NText depth="3" style="font-size: 12px">
          Click a component to edit it. <b>+</b> right of a component adds a stage or sink after it, <b>+</b> on a connection
          puts a stage in between. Drag the dot left of a stage or sink onto another component to connect it there; the
          <b>×</b> on it, or Delete, removes it.
        </NText>
      </NCard>
      <NCard v-if="selected" size="small" :key="selected.id">
        <template #header>
          <NSpace align="center" size="small">
            <NTag size="small" :type="selected.kind === 'source' ? 'info' : selected.kind === 'sink' ? 'success' : 'primary'">{{ selected.kind }}</NTag>
            <span>{{ selected.name }}</span>
          </NSpace>
        </template>
        <template #header-extra>
          <NButton size="small" type="error" ghost @click="removeSelected">Remove</NButton>
        </template>
        <NForm label-placement="top" :show-feedback="false">
          <NGrid :cols="2" :x-gap="12" :y-gap="8">
            <NGridItem>
              <NFormItem label="Name">
                <NInput :value="selected.name" @update:value="onRename" />
              </NFormItem>
            </NGridItem>
            <NGridItem>
              <NFormItem label="Type">
                <NSelect :value="selected.type" :options="typeOptions(selected.kind)" filterable @update:value="onType" />
              </NFormItem>
            </NGridItem>
            <NGridItem v-if="selected.kind !== 'source'">
              <NFormItem label="Reads from">
                <NSelect :value="selected.from || sourceName(d)" :options="fromOptions" @update:value="(v: string) => (selected!.from = v)" />
              </NFormItem>
            </NGridItem>
            <NGridItem v-if="entry(selected)?.drivers?.length">
              <NFormItem label="Driver">
                <NSelect :value="driverOf(selected)" :options="entry(selected)!.drivers!.map((v) => ({ label: v, value: v }))" @update:value="onDriver" />
              </NFormItem>
            </NGridItem>
          </NGrid>
        </NForm>
        <NText depth="3" style="display: block; margin: 10px 0 6px">{{ entry(selected)?.description }}</NText>
        <NSpace justify="space-between" align="center" style="margin-bottom: 6px">
          <NText strong>Spec</NText>
          <NSpace size="small">
            <NButton size="tiny" quaternary @click="resetSpec">Reset to example</NButton>
            <NButton size="tiny" quaternary @click="state.schema = !state.schema">{{ state.schema ? 'Hide fields' : 'Show fields' }}</NButton>
            <a :href="docsUrl(selected.kind, selected.type)" target="_blank" rel="noopener">
              <NButton size="tiny" quaternary>Docs</NButton>
            </a>
          </NSpace>
        </NSpace>
        <div :class="{ 'editor-with-schema': state.schema }">
          <YamlEditor v-model="selected.specText" height="340px" />
          <SchemaPanel v-if="state.schema" :entry="entry(selected)" :driver="driverOf(selected)" style="height: 340px" />
        </div>
        <NText depth="3" style="font-size: 12px">
          A secret goes into a Secret of the namespace: <code>valueFrom: {secretKeyRef: {name: …, key: …}}</code>.
        </NText>
      </NCard>
      <NEmpty v-else description="Select a component" />

      <NTabs v-model:value="tab" type="line" display-directive="show:lazy">
        <NTabPane name="checks" tab="Checks">
          <NSpace vertical>
            <NAlert v-for="p in localProblems" :key="p" type="warning">{{ p }}</NAlert>
            <NSpin v-if="!localProblems.length" :show="checking">
              <ProblemList v-if="check" :valid="check.valid" :problems="check.problems" />
              <NText v-else depth="3">Checking…</NText>
            </NSpin>
          </NSpace>
        </NTabPane>
        <NTabPane name="test" tab="Test">
          <TestPanel :storage-key="`builder/${d.namespace}/${d.name}`" :stream="testStream" />
        </NTabPane>
        <NTabPane name="yaml" tab="YAML">
          <YamlEditor :model-value="yamlPreview" readonly height="420px" />
        </NTabPane>
      </NTabs>
    </NSpace>
  </NSpin>
</template>

<style scoped>
.source-choice { cursor: pointer; height: 100%; }
.source-choice:hover { border-color: #fdd100; }
.editor-with-schema { display: grid; grid-template-columns: minmax(0, 3fr) minmax(280px, 2fr); gap: 12px; }
</style>
