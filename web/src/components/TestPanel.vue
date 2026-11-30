<script setup lang="ts">
import { ref, watch } from 'vue'
import { NAlert, NButton, NSpace, NTag, NText, NUpload, type UploadFileInfo } from 'naive-ui'
import YamlEditor from './YamlEditor.vue'
import { api, errorText } from '../api'
import type { TestResult } from '../types'

// Runs test cases against the edited stream like tram test: the stages are
// real, the source and sinks are replaced, nothing outside is contacted.
// Stream resources hold no tests, so the cases are kept in the browser.
const props = defineProps<{ storageKey: string; stream: () => Record<string, any> | undefined }>()

const example = [
  {
    name: 'keeps errors',
    input: { logs: { resourceLogs: [{ scopeLogs: [{ logRecords: [{ severityText: 'ERROR', body: { stringValue: 'boom' } }] }] }] } },
    expect: { 'my-sink': { logs: { resourceLogs: [{ scopeLogs: [{ logRecords: [{ severityText: 'ERROR', body: { stringValue: 'boom' } }] }] }] } } },
  },
]

const key = 'tram.tests.' + props.storageKey
const text = ref(localStorage.getItem(key) ?? JSON.stringify(example, null, 2))
watch(text, (t) => localStorage.setItem(key, t))
const results = ref<TestResult[]>()
const error = ref('')
const busy = ref(false)

async function run() {
  error.value = ''
  results.value = undefined
  let tests: unknown
  try {
    tests = JSON.parse(text.value)
    if (!Array.isArray(tests)) throw new Error('the tests must be a JSON array')
  } catch (e) {
    error.value = 'Tests: ' + errorText(e)
    return
  }
  const stream = props.stream()
  if (!stream) return
  busy.value = true
  try {
    results.value = (await api.post<{ results: TestResult[] }>('/api/check/test', { stream, tests })).results
  } catch (e) {
    error.value = errorText(e)
  } finally {
    busy.value = false
  }
}

// Takes the tests of a stream file, {"stream": {"tests": [...]}} or a bare
// stream with tests.
async function load({ file }: { file: UploadFileInfo }) {
  try {
    const data = JSON.parse(await file.file!.text())
    const tests = data.stream?.tests ?? data.tests ?? data
    if (!Array.isArray(tests)) throw new Error('the file holds no tests')
    text.value = JSON.stringify(tests, null, 2)
  } catch (e) {
    error.value = 'File: ' + errorText(e)
  }
  return false
}
</script>

<template>
  <NSpace vertical>
    <NText depth="3">
      Test cases as in stream files: an OTLP JSON input and, per sink, the expected event, "drop" or "reject".
      They run against the YAML in the editor, also before it is applied.
    </NText>
    <NSpace>
      <NButton type="primary" :loading="busy" @click="run">Run tests</NButton>
      <NUpload :show-file-list="false" accept=".json" :custom-request="() => {}" @before-upload="load">
        <NButton>Load from stream file</NButton>
      </NUpload>
    </NSpace>
    <NAlert v-if="error" type="error" closable @close="error = ''">
      <pre class="mono" style="white-space: pre-wrap; margin: 0">{{ error }}</pre>
    </NAlert>
    <div v-if="results">
      <NText strong>{{ results.filter((r) => r.passed).length }}/{{ results.length }} tests passed</NText>
      <div v-for="r in results" :key="r.name" style="margin-top: 6px">
        <NTag size="small" :type="r.passed ? 'success' : 'error'">{{ r.passed ? 'PASS' : 'FAIL' }}</NTag>
        <b style="margin-left: 8px">{{ r.name }}</b>
        <pre v-for="(p, i) in r.problems ?? []" :key="i" class="mono" style="margin: 2px 0 0 56px; white-space: pre-wrap">{{ p }}</pre>
      </div>
    </div>
    <YamlEditor v-model="text" language="json" height="420px" />
  </NSpace>
</template>
