<script setup lang="ts">
import { computed, h, ref, watch } from 'vue'
import { useQueryClient } from '@tanstack/vue-query'
import { useRoute, useRouter } from 'vue-router'
import {
  NAlert, NButton, NCard, NDescriptions, NDescriptionsItem, NForm, NFormItem, NInput, NInputNumber,
  NSelect, NSpace, NSpin, NTabPane, NTabs, NTag, NText, useDialog, useMessage, type DataTableColumns,
} from 'naive-ui'
import ConditionTags from '../components/ConditionTags.vue'
import EventsTable from '../components/EventsTable.vue'
import PagedTable from '../components/PagedTable.vue'
import StreamsTable from '../components/StreamsTable.vue'
import PageHeader from '../components/PageHeader.vue'
import ResourceEditor from '../components/ResourceEditor.vue'
import { api, errorText, resourcePath } from '../api'
import { age, time } from '../format'
import { useEngineDetail, useRefresh, useStorageClasses } from '../queries'
import type { Engine, JobInfo, PodInfo, VolumeInfo } from '../types'

const props = defineProps<{ ns: string; name: string }>()
const router = useRouter()
const route = useRoute()
const tab = ref(String(route.query.tab ?? 'overview'))
watch(tab, (t) => router.replace({ query: { ...route.query, tab: t } }))
const message = useMessage()
const dialog = useDialog()

const query = useEngineDetail(() => props.ns, () => props.name)
const detail = computed(() => query.data.value)
const error = computed(() => (query.error.value ? errorText(query.error.value) : ''))
const refresh = useRefresh()
const load = () => refresh()
// The replicas the user edits start from the Engine's, once it is read.
const replicas = ref<number | null>(null)
watch(detail, (d) => {
  if (d && replicas.value === null) replicas.value = d.engine.spec.replicas ?? 1
}, { immediate: true })

const engine = computed(() => detail.value?.engine)
const autoscaling = computed(() => !!engine.value?.spec.autoscaling?.enabled)
const path = computed(() => resourcePath('engines', props.ns, props.name))
const discarding = computed(() => engine.value?.metadata.annotations?.['tram.io/discard-buffers'] !== undefined)

async function scale() {
  try {
    await api.patch(path.value, { spec: { replicas: replicas.value } })
    message.success(`Scaled to ${replicas.value}`)
    load()
  } catch (e) {
    message.error(errorText(e))
  }
}

// confirmByName asks the user to type the Engine's name before a change
// that loses data or takes the Engine away.
function confirmByName(title: string, text: string, action: () => Promise<unknown>) {
  const typed = ref('')
  dialog.error({
    title,
    content: () => h('div', [
      h('p', text),
      h('p', ['Type ', h('b', props.name), ' to confirm.']),
      h(NInput, { value: typed.value, 'onUpdate:value': (v: string) => (typed.value = v) }),
    ]),
    positiveText: title,
    negativeText: 'Cancel',
    onPositiveClick: async () => {
      if (typed.value !== props.name) {
        message.error('The name does not match')
        return false
      }
      try {
        await action()
      } catch (e) {
        message.error(errorText(e))
        return false
      }
    },
  })
}

function discardBuffers() {
  confirmByName('Discard buffers',
    'The manager deletes the volumes of this Engine without draining them: events still in their buffer queues are lost.',
    async () => {
      await api.patch(path.value, { metadata: { annotations: { 'tram.io/discard-buffers': 'true' } } })
      message.warning('Buffers will be discarded')
      load()
    })
}

function remove() {
  confirmByName('Delete',
    'The Engine and its instances are deleted. Streams that name it stop running there; volumes are drained before they are deleted.',
    async () => {
      await api.del(path.value)
      message.success('Deleted')
      router.push('/engines')
    })
}

type Tag = { type: 'success' | 'warning' | 'error' | 'info'; text: string }
function podStatus(p: PodInfo): Tag {
  if (p.deleting) return { type: 'warning', text: 'Terminating' }
  if (p.ready) return { type: 'success', text: p.reason || 'Ready' }
  return { type: 'error', text: p.reason || p.phase }
}
function jobState(j: JobInfo): Tag {
  if (j.succeeded) return { type: 'success', text: 'Completed' }
  if (j.active) return { type: j.failed ? 'error' : 'info', text: 'Draining' }
  if (j.failed) return { type: 'error', text: 'Failed' }
  return { type: 'info', text: 'Pending' }
}
const podColumns: DataTableColumns<PodInfo> = [
  { title: 'Pod', key: 'name', render: (p) => h('span', { class: 'mono' }, p.name) },
  {
    title: 'Status', key: 'phase',
    render: (p) => h(NTag, { size: 'small', type: podStatus(p).type }, { default: () => podStatus(p).text }),
  },
  { title: 'Restarts', key: 'restarts', width: 90 },
  { title: 'Node', key: 'node' },
  { title: 'IP', key: 'ip', width: 130 },
  { title: 'Image', key: 'image', render: (p) => h('span', { class: 'mono' }, p.image) },
  { title: 'Age', key: 'started', width: 70, render: (p) => age(p.started) },
]
const volumeColumns: DataTableColumns<VolumeInfo> = [
  { title: 'Volume claim', key: 'name', ellipsis: { tooltip: true }, render: (v) => h('span', { class: 'mono' }, v.name) },
  { title: 'Phase', key: 'phase' },
  { title: 'Capacity', key: 'capacity' },
  { title: 'Storage class', key: 'storageClass', ellipsis: { tooltip: true } },
]
const jobColumns: DataTableColumns<JobInfo> = [
  { title: 'Drain job', key: 'name', ellipsis: { tooltip: true }, render: (j) => h('span', { class: 'mono' }, j.name) },
  {
    title: 'State', key: 'state',
    render: (j) => h(NTag, { size: 'small', type: jobState(j).type }, { default: () => jobState(j).text }),
  },
  { title: 'Started', key: 'started', ellipsis: { tooltip: true }, render: (j) => time(j.started) },
  { title: 'Completed', key: 'completed', ellipsis: { tooltip: true }, render: (j) => time(j.completed) },
]
// Storage: adding it moves the instances to a StatefulSet with a volume each;
// removing it waits until no Stream writes to a buffer, then drains the
// volumes through the Streams that read them.
const storageForm = ref({ size: '1Gi', storageClassName: null as string | null, mountPath: '' })
// Without permission to list them, the user types a class.
const classQuery = useStorageClasses()
const storageClasses = computed(() => classQuery.data.value ?? [])
const classOptions = computed(() => storageClasses.value.map((c) => ({
  label: c.default ? `${c.name} (default)` : c.name, value: c.name,
})))
// writers are the Streams on the Engine that write to buffers and keep
// storage from being removed.
const writers = computed(() => (detail.value?.streams.items ?? []).filter(
  (s) => !s.spec.suspended && s.spec.sinks.some((k) => k.type === 'buffer'),
))
const storageInUse = computed(() => engine.value?.status?.conditions?.find((c) => c.type === 'Reconciled' && c.reason === 'StorageInUse'))
const migrating = computed(() => engine.value?.status?.conditions?.find((c) => c.type === 'Migrating' && c.status === 'True'))

function addStorage() {
  const f = storageForm.value
  const storage: Record<string, string> = { size: f.size.trim() }
  if (f.storageClassName) storage.storageClassName = f.storageClassName
  if (f.mountPath.trim()) storage.mountPath = f.mountPath.trim()
  dialog.warning({
    title: 'Add storage',
    content: `Every instance gets a volume of ${storage.size}. The manager starts the instances as a StatefulSet next to the Deployment and switches over once they are ready; both serve meanwhile.`,
    positiveText: 'Add storage', negativeText: 'Cancel',
    onPositiveClick: async () => {
      try {
        await api.patch(path.value, { spec: { storage } })
        message.success('Storage added; the instances move to a StatefulSet')
        load()
      } catch (e) {
        message.error(errorText(e))
        return false
      }
    },
  })
}

function removeStorage() {
  const waiting = writers.value.length
    ? ` ${writers.value.length} Streams still write to buffers (${writers.value.map((s) => s.metadata.name).join(', ')}): the manager waits until they are suspended or lose their buffer sinks.`
    : ''
  confirmByName('Remove storage',
    'The instances move back to a Deployment. The volumes stay until drain Jobs delivered what they hold through the Streams that read the buffers.' + waiting,
    async () => {
      await api.patch(path.value, { spec: { storage: null } })
      message.success('Storage removed; the volumes are drained')
      load()
    })
}

async function suspendWriters() {
  try {
    await Promise.all(writers.value.map((s) =>
      api.patch(resourcePath('streams', s.metadata.namespace, s.metadata.name), { spec: { suspended: true } })))
    message.success(`Suspended ${writers.value.length} Streams`)
    load()
  } catch (e) {
    message.error(errorText(e))
  }
}

// A saved Engine shows right away; the refetch brings its status.
const client = useQueryClient()
function onSaved(obj: Record<string, any>) {
  client.setQueryData(['engine', props.ns, props.name], obj as Engine)
}
</script>

<template>
  <PageHeader :title="name" :subtitle="`Engine in ${ns}`">
    <template #tags>
      <NTag v-if="engine?.metadata.deletionTimestamp" type="warning">deleting</NTag>
      <NTag v-if="discarding" type="error">discarding buffers</NTag>
    </template>
    <NButton v-if="engine?.spec.storage || detail?.volumes.items.length" type="warning" ghost :disabled="discarding" @click="discardBuffers">Discard buffers</NButton>
    <NButton type="error" ghost @click="remove">Delete</NButton>
  </PageHeader>
  <NAlert v-if="error" type="error" :title="error" class="block" />
  <NSpin :show="!detail && !error">
    <NTabs v-if="detail && engine" v-model:value="tab" type="line" display-directive="show:lazy">
      <NTabPane name="overview" tab="Overview">
        <NSpace vertical size="large">
          <NDescriptions bordered :column="3" label-placement="left" size="small">
            <NDescriptionsItem label="Ready">{{ engine.status?.readyReplicas ?? 0 }} / {{ engine.status?.replicas ?? 0 }}</NDescriptionsItem>
            <NDescriptionsItem label="Workload">{{ engine.status?.workload ?? '–' }}</NDescriptionsItem>
            <NDescriptionsItem label="Streams">{{ engine.status?.streams ?? 0 }}</NDescriptionsItem>
            <NDescriptionsItem label="Image"><span class="mono">{{ engine.spec.image || 'manager default' }}</span></NDescriptionsItem>
            <NDescriptionsItem label="Storage">{{ engine.spec.storage ? `${engine.spec.storage.size} ${engine.spec.storage.storageClassName ?? ''}` : 'none' }}</NDescriptionsItem>
            <NDescriptionsItem label="Volumes">{{ engine.status?.volumes ?? 0 }} ({{ engine.status?.drainingVolumes ?? 0 }} draining)</NDescriptionsItem>
            <NDescriptionsItem label="Autoscaling">
              {{ autoscaling ? `${engine.spec.autoscaling?.minReplicas ?? 1}–${engine.spec.autoscaling?.maxReplicas} at ${engine.spec.autoscaling?.targetCPUUtilizationPercentage ?? 80}% CPU` : 'off' }}
            </NDescriptionsItem>
            <NDescriptionsItem label="Log level">{{ engine.spec.runtime?.logLevel ?? 'info' }}</NDescriptionsItem>
            <NDescriptionsItem label="Admin port">{{ engine.spec.runtime?.api?.adminPort ?? 50052 }}</NDescriptionsItem>
            <NDescriptionsItem label="Ports" :span="3">
              <NSpace size="small">
                <NTag v-for="p in engine.spec.ports ?? []" :key="p.name" size="small" :bordered="false">{{ p.name }}: {{ p.port }}</NTag>
              </NSpace>
            </NDescriptionsItem>
            <NDescriptionsItem label="Conditions" :span="3"><ConditionTags :conditions="engine.status?.conditions" /></NDescriptionsItem>
          </NDescriptions>
          <NCard title="Scale" size="small" style="max-width: 460px">
            <NSpace align="center">
              <NInputNumber v-model:value="replicas" :min="0" :max="100" :disabled="autoscaling" style="width: 120px" />
              <NButton type="primary" :disabled="autoscaling || replicas === (engine.spec.replicas ?? 1)" @click="scale">Scale</NButton>
              <NText v-if="autoscaling" depth="3">Autoscaling sets the replicas.</NText>
            </NSpace>
          </NCard>
        </NSpace>
      </NTabPane>
      <NTabPane name="pods" :tab="`Pods (${detail.pods.items.length})`">
        <NAlert v-if="detail.pods.error" type="warning" :title="detail.pods.error" />
        <PagedTable :columns="podColumns" :data="detail.pods.items" size="small" :bordered="false" />
      </NTabPane>
      <NTabPane name="storage" tab="Storage">
        <NSpace vertical size="large">
          <NAlert v-if="migrating" type="info" title="Migrating">{{ migrating.message }}</NAlert>
          <NAlert v-if="storageInUse" type="warning" title="Waiting to remove storage">
            <NSpace vertical>
              <span>{{ storageInUse.message }}</span>
              <NButton v-if="writers.length" size="small" @click="suspendWriters">Suspend the {{ writers.length }} Streams</NButton>
            </NSpace>
          </NAlert>
          <NCard v-if="engine.spec.storage" size="small" title="Storage">
            <template #header-extra>
              <NButton type="error" ghost size="small" @click="removeStorage">Remove storage</NButton>
            </template>
            <NDescriptions :column="3" label-placement="left" size="small">
              <NDescriptionsItem label="Size per instance">{{ engine.spec.storage.size }}</NDescriptionsItem>
              <NDescriptionsItem label="Storage class">{{ engine.spec.storage.storageClassName || 'cluster default' }}</NDescriptionsItem>
              <NDescriptionsItem label="Mount path"><span class="mono">{{ engine.spec.storage.mountPath || '/var/lib/tram' }}</span></NDescriptionsItem>
            </NDescriptions>
            <NText v-if="writers.length" depth="3" style="display: block; margin-top: 8px; font-size: 12.5px">
              {{ writers.length }} Streams write to buffers here; storage is removed once they are suspended.
            </NText>
          </NCard>
          <NCard v-else size="small" title="Add storage">
            <NText depth="3" style="display: block; margin-bottom: 10px">
              Streams with a buffer sink or source need storage: a volume per instance for the buffer queues.
            </NText>
            <NForm inline label-placement="top" :show-feedback="false">
              <NFormItem label="Size per instance">
                <NInput v-model:value="storageForm.size" placeholder="1Gi" style="width: 120px" />
              </NFormItem>
              <NFormItem label="Storage class">
                <NSelect
                  v-model:value="storageForm.storageClassName" :options="classOptions" clearable filterable tag
                  placeholder="Cluster default" style="width: 220px"
                />
              </NFormItem>
              <NFormItem label="Mount path">
                <NInput v-model:value="storageForm.mountPath" placeholder="/var/lib/tram" style="width: 180px" />
              </NFormItem>
              <NFormItem label=" ">
                <NButton type="primary" :disabled="!storageForm.size.trim()" @click="addStorage">Add storage</NButton>
              </NFormItem>
            </NForm>
          </NCard>
          <!-- Side by side, so both tables fit the window with the card above. -->
          <div class="storage-tables">
            <NCard size="small" title="Volumes">
              <NText depth="3" style="display: block; margin-bottom: 8px">
                Volumes of the instances hold buffer queues. A volume without an instance is drained by a job before it is deleted.
              </NText>
              <NAlert v-if="detail.volumes.error" type="warning" :title="detail.volumes.error" />
              <PagedTable :page-size="5" :columns="volumeColumns" :data="detail.volumes.items" size="small" :bordered="false" />
            </NCard>
            <NCard size="small" title="Drain jobs">
              <NText depth="3" style="display: block; margin-bottom: 8px">
                Jobs deliver what a volume without an instance holds through the Streams that read its buffers.
              </NText>
              <NAlert v-if="detail.jobs.error" type="warning" :title="detail.jobs.error" />
              <PagedTable :page-size="5" :columns="jobColumns" :data="detail.jobs.items" size="small" :bordered="false" />
            </NCard>
          </div>
        </NSpace>
      </NTabPane>
      <NTabPane name="streams" :tab="`Streams (${detail.streams.items.length})`">
        <NAlert v-if="detail.streams.error" type="warning" :title="detail.streams.error" />
        <StreamsTable :streams="detail.streams.items" />
      </NTabPane>
      <NTabPane name="events" tab="Events">
        <EventsTable :events="detail.events" />
      </NTabPane>
      <NTabPane name="yaml" tab="YAML">
        <ResourceEditor :key="engine.metadata.uid as string" kind="engines" :namespace="ns" :original="engine" @saved="onSaved" />
      </NTabPane>
    </NTabs>
  </NSpin>
</template>

<style scoped>
.storage-tables { display: grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap: 16px; align-items: stretch; }
</style>
