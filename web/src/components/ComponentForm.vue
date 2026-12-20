<script setup lang="ts">
import { computed } from 'vue'
import { NButton, NForm, NFormItem, NGrid, NGridItem, NIcon, NInput, NSelect, NSpace, NText, NTooltip, useDialog, useMessage } from 'naive-ui'
import { InformationCircleOutline } from '@vicons/ionicons5'
import YamlEditor from './YamlEditor.vue'
import SchemaPanel from './SchemaPanel.vue'
import NodeMetrics from './NodeMetrics.vue'
import { changeDriver, changeType, docsUrl, driverOf, rename, sourceName, upstream, type BuilderNode, type Draft } from '../builder'
import { errorText } from '../api'
import { specSchema } from '../schema'
import { state } from '../state'
import type { CatalogEntry } from '../types'

// Edits one component of a draft: its name, type, the component it reads
// from and its driver in fields, its spec as YAML with the schema of its
// type. The line builder and the detail view of a Line share it.
// With fill, it fills the height of its container: the fields in one row,
// the editor in the rest, for the drawer of the detail view.
const props = withDefaults(defineProps<{ draft: Draft; node: BuilderNode; catalog: CatalogEntry[]; height?: string; fill?: boolean }>(), {
  height: '340px', fill: false,
})
const editorHeight = computed(() => (props.fill ? '100%' : props.height))
const dialog = useDialog()
const message = useMessage()

const entry = computed(() => props.catalog.find((c) => c.kind === props.node.kind && c.type === props.node.type))
const typeOptions = computed(() => props.catalog.filter((c) => c.kind === props.node.kind).map((c) => ({ label: c.type, value: c.type })))
// Only components that do not read from this one: no cycles.
const fromOptions = computed(() =>
  props.node.kind === 'source' ? [] : upstream(props.draft, props.node).map((c) => ({ label: `${c.name} (${c.kind})`, value: c.name })),
)
const driver = computed(() => driverOf(props.node))

// A rename moves the components that read from it along.
function onRename(value: string) {
  rename(props.draft, props.node, value.trim())
}
function onType(type: string) {
  const apply = () => changeType(props.catalog, props.node, type)
  if (props.node.specText.trim()) {
    dialog.warning({
      title: 'Change the type',
      content: `The spec of ${props.node.name} is replaced by an example of ${type}.`,
      positiveText: 'Change', negativeText: 'Cancel', onPositiveClick: apply,
    })
  } else {
    apply()
  }
}
function onDriver(value: string) {
  try {
    changeDriver(props.catalog, props.node, value)
  } catch (e) {
    message.error('Fix the YAML of the spec first: ' + errorText(e))
  }
}
function resetSpec() {
  changeType(props.catalog, props.node, props.node.type)
}
</script>

<template>
  <div class="component-form" :class="{ fill }">
    <NForm :label-placement="fill ? 'left' : 'top'" label-width="auto" :show-feedback="false" :size="fill ? 'small' : 'medium'">
      <NGrid :cols="fill ? 4 : 2" :x-gap="12" :y-gap="8">
        <NGridItem>
          <NFormItem label="Name">
            <NInput :value="node.name" @update:value="onRename" />
          </NFormItem>
        </NGridItem>
        <NGridItem>
          <NFormItem label="Type">
            <NSelect :value="node.type" :options="typeOptions" filterable @update:value="onType" />
          </NFormItem>
        </NGridItem>
        <NGridItem v-if="node.kind !== 'source'">
          <NFormItem label="Reads from">
            <NSelect :value="node.from || sourceName(draft)" :options="fromOptions" @update:value="(v: string) => (node.from = v)" />
          </NFormItem>
        </NGridItem>
        <NGridItem v-if="entry?.drivers?.length">
          <NFormItem label="Driver">
            <NSelect :value="driver" :options="entry.drivers.map((v) => ({ label: v, value: v }))" @update:value="onDriver" />
          </NFormItem>
        </NGridItem>
      </NGrid>
    </NForm>
    <NodeMetrics :draft="draft" :node="node" :entry="entry" />
    <NText v-if="!fill" depth="3" style="display: block; margin: 10px 0 6px">{{ entry?.description }}</NText>
    <div class="spec-row">
      <div class="spec-title">
        <NText strong>Spec</NText>
        <NTooltip v-if="fill">
          <template #trigger><NIcon :component="InformationCircleOutline" :size="15" class="hint" /></template>
          A secret goes into a Secret of the namespace: <code>valueFrom: {secretKeyRef: {name: …, key: …}}</code>.
        </NTooltip>
        <NText v-if="fill" depth="3" class="description">{{ entry?.description }}</NText>
      </div>
      <NSpace size="small" :wrap="false">
        <NButton size="tiny" quaternary @click="resetSpec">Reset to example</NButton>
        <NButton size="tiny" quaternary @click="state.schema = !state.schema">{{ state.schema ? 'Hide fields' : 'Show fields' }}</NButton>
        <a :href="docsUrl(node.kind, node.type)" target="_blank" rel="noopener">
          <NButton size="tiny" quaternary>Docs</NButton>
        </a>
      </NSpace>
    </div>
    <div class="editors" :class="{ 'editor-with-schema': state.schema }">
      <YamlEditor v-model="node.specText" :height="editorHeight" :schema="specSchema(entry)" />
      <SchemaPanel v-if="state.schema" :entry="entry" :driver="driver" :style="{ height: editorHeight }" />
    </div>
    <NText v-if="!fill" depth="3" style="font-size: 12px">
      A secret goes into a Secret of the namespace: <code>valueFrom: {secretKeyRef: {name: …, key: …}}</code>.
    </NText>
  </div>
</template>

<style scoped>
.editor-with-schema { display: grid; grid-template-columns: minmax(0, 3fr) minmax(280px, 2fr); gap: 12px; }
.spec-row { display: flex; justify-content: space-between; align-items: center; gap: 12px; margin: 10px 0 6px; }
.spec-title { display: flex; align-items: center; gap: 6px; min-width: 0; }
.description { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; font-size: 12.5px; }
.hint { opacity: 0.6; cursor: help; display: block; }
/* fill: the editors take the height the fields leave. */
.fill { display: flex; flex-direction: column; height: 100%; min-height: 0; }
.fill .spec-row { margin: 8px 0 4px; }
.fill .editors { flex: 1; min-height: 120px; }
.fill .editor-with-schema { grid-template-rows: 100%; }
</style>
