<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useEventListener } from '@vueuse/core'
import { onBeforeRouteLeave, useRoute, useRouter } from 'vue-router'
import {
  NAlert, NButton, NDescriptions, NDescriptionsItem, NModal, NSpace, NSpin, NTabPane, NTabs, NTag, NText, NTooltip,
  useDialog, useMessage,
} from 'naive-ui'
import CheckTag from '../components/CheckTag.vue'
import ConditionTags from '../components/ConditionTags.vue'
import DiffView from '../components/DiffView.vue'
import EventsTable from '../components/EventsTable.vue'
import PageHeader from '../components/PageHeader.vue'
import ResourceEditor from '../components/ResourceEditor.vue'
import LineCanvas from '../components/LineCanvas.vue'
import LineSettings from '../components/LineSettings.vue'
import TestPanel from '../components/TestPanel.vue'
import YamlEditor from '../components/YamlEditor.vue'
import { api, errorText, resourcePath } from '../api'
import { age } from '../format'
import { lineProblems } from '../resources'
import { useQueryClient } from '@tanstack/vue-query'
import { useCatalog, useRefresh, useLineDetail } from '../queries'
import { useLineEditor } from '../lineEditor'
import { toYaml } from '../yaml'
import type { CatalogEntry, Line } from '../types'

// The detail view of a Line: its graph with the records per second, and
// editing. The page works on a draft of the Line, which equals the
// running one until the user changes it: the graph adds, inserts, rewires
// and removes components, the drawer edits or taps one, the row above the
// graph sets the Depots. Apply puts the whole Line.
const props = defineProps<{ ns: string; name: string }>()
const router = useRouter()
const route = useRoute()
const message = useMessage()
const dialog = useDialog()

const query = useLineDetail(() => props.ns, () => props.name)
const detail = computed(() => query.data.value)
const loadError = computed(() => (query.error.value ? errorText(query.error.value) : ''))
const refresh = useRefresh()
const path = computed(() => resourcePath('lines', props.ns, props.name))
// line is the running Line; ed.display the draft the page shows.
const line = computed(() => detail.value?.line)

const catalogQuery = useCatalog()
const catalog = computed<CatalogEntry[]>(() => catalogQuery.data.value ?? [])
const ed = useLineEditor(line, catalog)
const node = computed(() => ed.selected.value)

// The tab, the selected component and the tab of its drawer are part of
// the URL, so a link can open them.
const tabs = ['pipeline', 'yaml', 'test', 'status']
const tab = ref(tabs.includes(String(route.query.tab)) ? String(route.query.tab) : 'pipeline')
const panel = ref(route.query.panel === 'tap' ? 'tap' : 'edit')
let initial = route.query.component ? String(route.query.component) : undefined
watch(() => ed.draft.value, (d) => {
  if (d && initial) {
    ed.select(initial)
    initial = undefined
  }
}, { immediate: true })
watch([tab, () => node.value?.name, panel], ([t, c, p]) => {
  router.replace({ query: { tab: t, ...(c ? { component: c, panel: p } : {}) } })
})
const editor = ref<InstanceType<typeof ResourceEditor>>()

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
    title: 'Delete Line',
    content: `The Line ${props.name} is deleted and stops on all its Depots. A buffer source that is deleted no longer drains its queue.`,
    positiveText: 'Delete',
    negativeText: 'Cancel',
    onPositiveClick: async () => {
      try {
        await api.del(path.value)
        ed.discard()
        message.success('Deleted')
        refresh()
        router.push('/lines')
      } catch (e) {
        message.error(errorText(e))
        return false
      }
    },
  })
}

// The changes: a diff of the components, Apply and Discard.
const diffOpen = ref(false)
const client = useQueryClient()
// A saved Line shows right away; the refetch brings its status.
function onSaved(obj: Record<string, any>) {
  client.setQueryData(['line', props.ns, props.name], obj as Line)
}
async function save() {
  const saved = await ed.apply()
  if (saved) {
    onSaved(saved)
    refresh()
  }
}
// Apply asks first when the checks found problems.
function apply() {
  if (!ed.check.value || ed.check.value.valid) return save()
  dialog.warning({
    title: 'Apply',
    content: 'TRAM or Kubernetes found problems, see the checks. The Line may not run. Apply anyway?',
    positiveText: 'Apply', negativeText: 'Cancel', onPositiveClick: save,
  })
}
function discard() {
  dialog.warning({
    title: 'Discard changes',
    content: 'The changes to the Line are lost; the page shows the running Line again.',
    positiveText: 'Discard', negativeText: 'Cancel', onPositiveClick: ed.discard,
  })
}
// Leaving the page with changes asks first.
onBeforeRouteLeave(() => {
  if (!ed.changed.value) return true
  return new Promise<boolean>((resolve) => {
    dialog.warning({
      title: 'Unsaved changes',
      content: 'The changes to the Line are not applied. Leave and lose them?',
      positiveText: 'Leave', negativeText: 'Stay',
      onPositiveClick: () => resolve(true), onNegativeClick: () => resolve(false), onClose: () => resolve(false),
      onMaskClick: () => resolve(false),
    })
  })
})
useEventListener(window, 'beforeunload', (ev: BeforeUnloadEvent) => {
  if (ed.changed.value) ev.preventDefault()
})

// The tests run against the YAML tab's editor or else the draft, so a
// change can be tested before it is applied.
function tested(): Record<string, any> | undefined {
  return editor.value?.parsed() ?? ed.display.value
}

const problems = computed(() => (line.value ? lineProblems(line.value) : []))
</script>

<template>
  <PageHeader :title="name" :subtitle="`Line in ${ns}`">
    <template #tags>
      <template v-if="line">
        <NTag v-if="line.spec.suspended">suspended</NTag>
        <NTag v-else-if="!problems.length" type="success">mounted</NTag>
        <NTag v-for="p in problems" :key="p" type="error">{{ p }}</NTag>
      </template>
    </template>
    <template v-if="line">
      <NButton v-if="line.spec.suspended" type="primary" @click="setSuspended(false)">Resume</NButton>
      <NButton v-else @click="setSuspended(true)">Suspend</NButton>
      <NButton type="error" ghost @click="remove">Delete</NButton>
    </template>
  </PageHeader>
  <NAlert v-if="loadError" type="error" :title="loadError" class="block" />

  <NAlert v-if="ed.stale.value || ed.conflict.value" type="warning" title="The Line changed meanwhile" class="block">
    <NSpace align="center">
      <span>Someone else changed its components since you started. Discard your changes to see theirs, or keep yours on top: then check the diff before you apply.</span>
      <NButton size="small" @click="ed.discard">Discard mine</NButton>
      <NButton size="small" @click="ed.keepMine">Keep mine</NButton>
    </NSpace>
  </NAlert>
  <NAlert v-if="ed.error.value" type="error" closable class="block" @close="ed.error.value = ''">
    <pre class="mono" style="white-space: pre-wrap; margin: 0">{{ ed.error.value }}</pre>
  </NAlert>
  <NModal v-model:show="diffOpen" preset="card" title="Changes to the Line" style="width: min(1400px, 95vw)">
    <DiffView v-if="diffOpen" :original="ed.original.value" :modified="ed.edited.value" />
  </NModal>

  <NSpin :show="!detail && !loadError">
    <NTabs v-if="detail && line && ed.display.value" v-model:value="tab" type="line" display-directive="show:lazy">
      <!-- The changes of the draft, next to the tabs, so they show on every tab. -->
      <template #suffix>
        <div v-if="ed.changed.value" class="changes">
          <NText strong style="font-size: 13px">Unsaved changes</NText>
          <CheckTag :ed="ed" />
          <NTooltip v-if="ed.managedBy.value">
            <template #trigger><NTag size="small" type="warning" :bordered="false">{{ ed.managedBy.value }}</NTag></template>
            {{ ed.managedBy.value }} manages this Line and overwrites changes made here.
          </NTooltip>
          <NButton size="small" @click="diffOpen = true">Diff</NButton>
          <NButton size="small" @click="discard">Discard</NButton>
          <NButton
            size="small" type="primary" :loading="ed.busy.value"
            :disabled="ed.localProblems.value.length > 0 || ed.stale.value || ed.conflict.value" @click="apply"
          >
            Apply
          </NButton>
        </div>
      </template>
      <NTabPane name="pipeline" tab="Pipeline">
        <LineCanvas v-model:panel="panel" :ed="ed" :catalog="catalog" :live="line" :active="tab === 'pipeline'">
          <template #settings><LineSettings :draft="ed.draft.value!" /></template>
        </LineCanvas>
      </NTabPane>
      <NTabPane name="yaml" tab="YAML" display-directive="show">
        <template v-if="ed.changed.value">
          <NAlert type="info" :show-icon="false" class="block">
            The YAML with the unsaved changes. Apply or discard them to edit the YAML here.
          </NAlert>
          <YamlEditor :model-value="toYaml(ed.display.value)" readonly />
        </template>
        <ResourceEditor v-else ref="editor" :key="line.metadata.uid as string" kind="lines" :namespace="ns" :original="line" @saved="onSaved" />
      </NTabPane>
      <NTabPane name="test" tab="Test">
        <TestPanel :storage-key="`${ns}/${name}`" :line="tested" />
      </NTabPane>
      <NTabPane name="status" tab="Status">
        <NSpace vertical size="large">
          <NDescriptions bordered :column="2" label-placement="left" size="small">
            <NDescriptionsItem label="Mounted">{{ line.status?.mounted ? 'yes' : 'no' }}</NDescriptionsItem>
            <NDescriptionsItem label="Age">{{ age(line.metadata.creationTimestamp) }}</NDescriptionsItem>
            <NDescriptionsItem v-for="e in line.spec.depotRefs ?? []" :key="e.name" :label="`Depot ${e.name}`" :span="2">
              <NSpace align="center">
                <RouterLink :to="`/depots/${ns}/${e.name}`">{{ e.name }}</RouterLink>
                <ConditionTags :conditions="line.status?.depots?.find((x) => x.name === e.name)?.conditions" />
              </NSpace>
            </NDescriptionsItem>
          </NDescriptions>
          <EventsTable :events="detail.events" />
        </NSpace>
      </NTabPane>
    </NTabs>
  </NSpin>
</template>

<style scoped>
.changes {
  display: flex; align-items: center; gap: 8px; padding: 3px 4px 3px 12px; margin-bottom: 4px; border-radius: 6px;
  border: 1px solid rgba(253, 209, 0, 0.6); background: rgba(253, 209, 0, 0.08);
}
</style>
