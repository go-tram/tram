<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { MergeView } from '@codemirror/merge'
import { EditorView, basicSetup } from 'codemirror'
import { EditorState } from '@codemirror/state'
import { yaml } from '@codemirror/lang-yaml'
import { oneDark } from '@codemirror/theme-one-dark'
import { state } from '../state'

// Shows what changes: the running resource left, the edited one right.
const props = defineProps<{ original: string; modified: string }>()
const el = ref<HTMLElement>()
let view: MergeView | undefined

onMounted(() => {
  const extensions = [basicSetup, yaml(), EditorState.readOnly.of(true), EditorView.editable.of(false), state.dark ? oneDark : []]
  view = new MergeView({
    parent: el.value!,
    a: { doc: props.original, extensions },
    b: { doc: props.modified, extensions },
    collapseUnchanged: { margin: 3, minSize: 6 },
  })
})
onBeforeUnmount(() => view?.destroy())
</script>

<template>
  <div class="labels"><span>Current</span><span>Edited</span></div>
  <div ref="el" class="diff" />
</template>

<style scoped>
.labels { display: grid; grid-template-columns: 1fr 1fr; font-size: 12px; opacity: 0.6; margin-bottom: 4px; }
.diff { border: 1px solid rgba(128, 128, 128, 0.3); border-radius: 4px; max-height: 70vh; overflow: auto; font-size: 13px; }
</style>
