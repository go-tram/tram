<script setup lang="ts">
import { computed, ref } from 'vue'
import { NAlert, NButton, NModal, NSpace, NText, useDialog, useMessage } from 'naive-ui'
import YamlEditor from './YamlEditor.vue'
import DiffView from './DiffView.vue'
import ProblemList from './ProblemList.vue'
import SchemaPanel from './SchemaPanel.vue'
import { componentAt } from '../catalog'
import { useCatalog, useRefresh } from '../queries'
import { streamSchema } from '../schema'
import { state } from '../state'
import { api, errorText, resourcePath, type Kind, ApiError } from '../api'
import { editable, fromYaml, toYaml, withoutVersion } from '../yaml'
import type { CatalogEntry, Problem } from '../types'

// Edits a resource as YAML. Changes go to the Kubernetes API as the signed-in
// user; the resourceVersion makes a change made meanwhile a conflict instead
// of overwriting it.
const props = defineProps<{ kind: Kind; namespace: string; original?: Record<string, any> }>()
const emit = defineEmits<{ saved: [Record<string, any>] }>()
const message = useMessage()
const dialog = useDialog()

// The editor works on the version it was opened from, not on the newer ones
// a polling page passes in; applying it then detects changes made meanwhile.
const base = ref(props.original)
const originalText = computed(() => (base.value ? toYaml(editable(base.value)) : ''))
const text = ref(originalText.value)
const busy = ref(false)
const error = ref('')
const conflict = ref(false)
const check = ref<{ valid: boolean; problems: Problem[] }>()
const diffOpen = ref(false)

// Next to a Stream, the fields of the component the cursor is in.
const catalogQuery = useCatalog()
const catalog = computed<CatalogEntry[]>(() => catalogQuery.data.value ?? [])
const refresh = useRefresh()
const cursor = ref(0)
const at = computed(() => (props.kind === 'streams' ? componentAt(text.value, cursor.value) : undefined))
const atEntry = computed(() => catalog.value.find((c) => c.kind === at.value?.kind && c.type === at.value?.type))
const showSchema = computed(() => props.kind === 'streams' && state.schema)
// Completion and checks of the YAML: Streams follow their components' schemas.
const schema = computed(() => (props.kind === 'streams' ? streamSchema(catalog.value) : undefined))

const changed = computed(() => withoutVersion(text.value) !== withoutVersion(originalText.value))

function parsed(): Record<string, any> | undefined {
  try {
    error.value = ''
    const obj = fromYaml(text.value)
    obj.metadata ??= {}
    if (!obj.metadata.namespace) obj.metadata.namespace = props.namespace
    return obj
  } catch (e) {
    error.value = 'YAML: ' + errorText(e)
    return undefined
  }
}

async function validate() {
  const obj = parsed()
  if (!obj) return
  busy.value = true
  check.value = undefined
  try {
    if (props.kind === 'streams') {
      check.value = await api.post('/api/check/validate', { stream: obj })
    } else {
      await write(obj, true)
      check.value = { valid: true, problems: [] }
    }
  } catch (e) {
    check.value = { valid: false, problems: [{ source: 'kubernetes', message: errorText(e) }] }
  } finally {
    busy.value = false
  }
}

function write(obj: Record<string, any>, dryRun: boolean) {
  const query = dryRun ? '?dryRun=true' : ''
  const ns = obj.metadata.namespace
  return props.original
    ? api.put<Record<string, any>>(resourcePath(props.kind, ns, props.original.metadata.name) + query, obj)
    : api.post<Record<string, any>>(resourcePath(props.kind, ns) + query, obj)
}

async function apply() {
  const obj = parsed()
  if (!obj) return
  busy.value = true
  conflict.value = false
  try {
    const saved = await write(obj, false)
    message.success(props.original ? 'Applied' : 'Created')
    check.value = undefined
    if (props.original) base.value = saved
    emit('saved', saved)
    refresh()
    text.value = toYaml(editable(saved))
  } catch (e) {
    if (e instanceof ApiError && e.conflict && props.original) conflict.value = true
    else error.value = errorText(e)
  } finally {
    busy.value = false
  }
}

function confirmApply() {
  if (props.kind === 'engines' && props.original) {
    dialog.warning({
      title: 'Apply Engine',
      content: 'Changing an Engine may restart its pods, migrate its workload or remove storage. Apply?',
      positiveText: 'Apply', negativeText: 'Cancel', onPositiveClick: apply,
    })
  } else {
    apply()
  }
}

async function reloadLatest() {
  if (!props.original) return
  const ns = props.original.metadata.namespace
  const path = resourcePath(props.kind, ns, props.original.metadata.name)
  // The Kubernetes API proxy returns the resource itself.
  const obj = await api.get<Record<string, any>>(path)
  base.value = obj
  emit('saved', obj)
  conflict.value = false
  dialog.info({
    title: 'Newer version loaded',
    content: 'The resource changed meanwhile. The editor keeps your text; it now applies on top of the newer version. Check the diff before you apply.',
    positiveText: 'OK',
  })
  try {
    const mine = fromYaml(text.value)
    mine.metadata.resourceVersion = obj.metadata.resourceVersion
    text.value = toYaml(mine)
  } catch { /* the user fixes the YAML first */ }
}

function reset() {
  text.value = originalText.value
  check.value = undefined
  error.value = ''
}

function save(name: string, content: string, type: string) {
  const a = document.createElement('a')
  a.href = URL.createObjectURL(new Blob([content], { type }))
  a.download = name
  a.click()
  URL.revokeObjectURL(a.href)
}

async function exportStreamFile() {
  const obj = parsed()
  if (!obj) return
  try {
    const file = await api.post('/api/check/streamfile', { stream: obj })
    save(`${obj.metadata.name}.json`, JSON.stringify(file, null, 2) + '\n', 'application/json')
  } catch (e) {
    error.value = errorText(e)
  }
}

defineExpose({ text, parsed })
</script>

<template>
  <NSpace vertical size="medium">
    <NSpace align="center">
      <NButton :loading="busy" @click="validate">Validate</NButton>
      <NButton v-if="original" :disabled="!changed" @click="diffOpen = true">Diff</NButton>
      <NButton type="primary" :loading="busy" :disabled="!!original && !changed" @click="confirmApply">
        {{ original ? 'Apply' : 'Create' }}
      </NButton>
      <NButton v-if="original" :disabled="!changed" @click="reset">Reset</NButton>
      <NButton quaternary @click="save(`${parsed()?.metadata?.name ?? kind}.yaml`, text, 'application/yaml')">Download YAML</NButton>
      <NButton v-if="kind === 'streams'" quaternary @click="exportStreamFile">Export stream file</NButton>
      <NButton v-if="kind === 'streams'" quaternary @click="state.schema = !state.schema">
        {{ state.schema ? 'Hide fields' : 'Show fields' }}
      </NButton>
      <NText v-if="original && changed" type="warning">Unsaved changes</NText>
    </NSpace>
    <NAlert v-if="conflict" type="warning" title="The resource changed meanwhile">
      <NSpace vertical>
        <span>Someone else changed it since you opened it. Load the newer version, check the diff and apply again.</span>
        <NButton size="small" @click="reloadLatest">Load newer version</NButton>
      </NSpace>
    </NAlert>
    <NAlert v-if="error" type="error" closable @close="error = ''">
      <pre class="mono" style="white-space: pre-wrap; margin: 0">{{ error }}</pre>
    </NAlert>
    <ProblemList v-if="check" :valid="check.valid" :problems="check.problems" />
    <div :class="{ 'editor-with-schema': showSchema }">
      <YamlEditor v-model="text" :schema="schema" @cursor="cursor = $event" />
      <SchemaPanel v-if="showSchema" :entry="atEntry" :driver="at?.driver" style="height: 520px" />
    </div>
    <NModal v-model:show="diffOpen" preset="card" title="Changes" style="width: min(1400px, 95vw)">
      <DiffView v-if="diffOpen" :original="withoutVersion(originalText)" :modified="withoutVersion(text)" />
    </NModal>
  </NSpace>
</template>

<style scoped>
.editor-with-schema { display: grid; grid-template-columns: minmax(0, 3fr) minmax(280px, 2fr); gap: 12px; }
</style>
