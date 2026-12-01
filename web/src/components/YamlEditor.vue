<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { EditorView, basicSetup } from 'codemirror'
import { EditorState, Compartment } from '@codemirror/state'
import { yamlSchema } from 'codemirror-json-schema/yaml'
import { updateSchema } from 'codemirror-json-schema'
import { json } from '@codemirror/lang-json'
import { oneDark } from '@codemirror/theme-one-dark'
import { state } from '../state'

// With a schema, the YAML editor completes, explains on hover and checks
// what it edits (codemirror-json-schema).
const props = withDefaults(defineProps<{
  modelValue: string; readonly?: boolean; language?: 'yaml' | 'json'; height?: string; schema?: Record<string, any>
}>(), {
  readonly: false, language: 'yaml', height: '520px',
})
const emit = defineEmits<{ 'update:modelValue': [string]; cursor: [number] }>()

const el = ref<HTMLElement>()
let view: EditorView | undefined
const theme = new Compartment()

onMounted(() => {
  view = new EditorView({
    parent: el.value!,
    state: EditorState.create({
      doc: props.modelValue,
      extensions: [
        basicSetup,
        props.language === 'json' ? json() : yamlSchema(props.schema as any),
        EditorState.readOnly.of(props.readonly),
        theme.of(state.dark ? oneDark : []),
        EditorView.updateListener.of((u) => {
          if (u.docChanged) emit('update:modelValue', u.state.doc.toString())
          if (u.selectionSet || u.docChanged) emit('cursor', u.state.selection.main.head)
        }),
      ],
    }),
  })
})

watch(() => props.modelValue, (value) => {
  if (view && value !== view.state.doc.toString()) {
    view.dispatch({ changes: { from: 0, to: view.state.doc.length, insert: value } })
  }
})
watch(() => props.schema, (schema) => {
  if (view && props.language !== 'json') updateSchema(view, schema as any)
})
watch(() => state.dark, (dark) => view?.dispatch({ effects: theme.reconfigure(dark ? oneDark : []) }))
onBeforeUnmount(() => view?.destroy())
</script>

<template>
  <div ref="el" class="editor" :style="{ height }" />
</template>

<style scoped>
.editor { border: 1px solid rgba(128, 128, 128, 0.3); border-radius: 4px; overflow: hidden; }
.editor :deep(.cm-editor) { height: 100%; font-size: 13px; }
.editor :deep(.cm-scroller) { overflow: auto; }
</style>
