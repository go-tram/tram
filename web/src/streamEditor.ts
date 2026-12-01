// Editing a Stream as a draft: the detail view of a Stream shows the draft,
// which equals the running Stream until the user changes it. Changes to the
// graph, the components and the Engines stay in the draft until Apply puts
// the whole Stream; Discard goes back to the running one. A new Stream is a
// draft without a running Stream, which Apply creates; the browser keeps it
// until then.
import { computed, h, reactive, ref, shallowRef, watch, type Ref } from 'vue'
import { useDebounceFn } from '@vueuse/core'
import { NButton, useMessage } from 'naive-ui'
import {
  addSink, branchStage, clearDraft, fromStream, insertBetween, managedElsewhere, nodes, problems, reconnect, remove, saveDraft, toStream, upstream,
  type BuilderNode, type Draft,
} from './builder'
import { api, ApiError, errorText, resourcePath } from './api'
import { editable, toYaml } from './yaml'
import type { CatalogEntry, Problem, Stream } from './types'

// withDraft is the Stream st with the components and Engines of the draft
// d; the rest of st, its metadata, metrics and suspended, stays as it is:
// Suspend and Resume take effect right away, not with Apply.
export function withDraft(st: Stream, d: Draft): Stream {
  const obj = editable(st) as unknown as Stream
  const spec = toStream(d).spec
  if (spec.engineRefs) obj.spec.engineRefs = spec.engineRefs
  else delete obj.spec.engineRefs
  obj.spec.source = spec.source
  obj.spec.sinks = spec.sinks
  if (spec.stages) obj.spec.stages = spec.stages
  else delete obj.spec.stages
  return obj
}

type Component = Stream['spec']['source'] & { from?: string }
const componentsOf = (st: Stream): Component[] => [st.spec.source, ...(st.spec.stages ?? []), ...st.spec.sinks]
// What the draft changes of a Stream, to compare and diff.
const specYaml = (st: Stream) =>
  toYaml({ engineRefs: st.spec.engineRefs, source: st.spec.source, stages: st.spec.stages, sinks: st.spec.sinks })
// canonical is a Stream as a draft writes it: the same order of fields and
// no empty spec, so that only real changes differ.
const canonical = (st: Stream) => withDraft(st, fromStream(st))

export type Mark = 'new' | 'changed'

export type StreamEditor = ReturnType<typeof useStreamEditor>

export function useStreamEditor(live: Ref<Stream | undefined>, catalog: Ref<CatalogEntry[]>) {
  const message = useMessage()
  // creating: the draft is a new Stream, which start began.
  const creating = ref(false)

  // base is the running Stream the draft started from.
  const base = shallowRef<Stream>()
  const draft = ref<Draft>()
  const selectedId = ref<number>()
  // The server changed the components of the Stream while the draft has
  // changes; Apply would overwrite them.
  const stale = ref(false)
  const conflict = ref(false)
  const busy = ref(false)
  const error = ref('')
  const check = ref<{ valid: boolean; problems: Problem[] }>()
  const checking = ref(false)

  const all = computed(() => (draft.value ? nodes(draft.value) : []))
  const selected = computed(() => all.value.find((n) => n.id === selectedId.value))
  const byName = (name: string) => all.value.find((n) => n.name === name)

  function load(st: Stream) {
    const name = selected.value?.name
    base.value = st
    draft.value = reactive(fromStream(st)) as Draft
    selectedId.value = name ? byName(name)?.id : undefined
    stale.value = false
    conflict.value = false
  }

  // start begins a new Stream with the draft d.
  function start(d: Draft) {
    base.value = undefined
    draft.value = reactive(d) as Draft
    selectedId.value = d.source?.id
    creating.value = true
  }
  // The browser keeps the draft of a new Stream, so a reload keeps it.
  watch(draft, (d) => {
    if (d?.source && creating.value) saveDraft(d)
  }, { deep: true })

  // display is the Stream as the draft has it, which the page shows; a new
  // Stream has none until it has a source.
  const display = computed(() => {
    if (!draft.value) return undefined
    if (base.value) return withDraft(base.value, draft.value)
    return creating.value && draft.value.source ? toStream(draft.value) : undefined
  })
  const original = computed(() => (base.value ? specYaml(canonical(base.value)) : ''))
  const edited = computed(() => (display.value ? specYaml(display.value) : ''))
  const localProblems = computed(() => (draft.value ? problems(draft.value) : []))
  const changed = computed(() => {
    if (!draft.value) return false
    if (creating.value) return !!draft.value.source
    return edited.value !== original.value || localProblems.value.length > 0
  })
  const managedBy = computed(() => managedElsewhere(base.value))

  // A newer Stream from the server with the same components, e.g. a new
  // status or suspended, only becomes the base: the draft and the form stay
  // as they are. Other components replace an unchanged draft; with changes,
  // the user decides (stale).
  watch(live, (st) => {
    if (!st || creating.value) return
    if (!base.value) return load(st)
    if (st.metadata.resourceVersion === base.value.metadata.resourceVersion) return
    if (specYaml(canonical(st)) === original.value) base.value = st
    else if (!changed.value) load(st)
    else stale.value = true
  }, { immediate: true })

  // marks tell the graph which components are new or changed in the draft;
  // in a new Stream, all are new, which needs no mark.
  const marks = computed<Record<string, Mark>>(() => {
    if (!base.value || !display.value) return {}
    const before = new Map(componentsOf(canonical(base.value)).map((c) => [c.name, JSON.stringify(c)]))
    const out: Record<string, Mark> = {}
    for (const c of componentsOf(display.value)) {
      const was = before.get(c.name)
      if (was === undefined) out[c.name] = 'new'
      else if (was !== JSON.stringify(c)) out[c.name] = 'changed'
    }
    return out
  })

  // The draft is checked by TRAM and the API server after a pause in typing.
  async function validate() {
    if (!display.value || localProblems.value.length) return
    checking.value = true
    try {
      check.value = await api.post('/api/check/validate', { stream: display.value })
    } catch (e) {
      check.value = { valid: false, problems: [{ source: 'kubernetes', message: errorText(e) }] }
    } finally {
      checking.value = false
    }
  }
  const validateLater = useDebounceFn(validate, 800)
  watch([edited, () => draft.value?.name, () => draft.value?.namespace], () => {
    check.value = undefined
    if (changed.value) validateLater()
  })

  async function apply(): Promise<Stream | undefined> {
    const obj = display.value
    if (!obj) return undefined
    busy.value = true
    conflict.value = false
    error.value = ''
    try {
      const saved = creating.value
        ? await api.post<Stream>(resourcePath('streams', obj.metadata.namespace), obj)
        : await api.put<Stream>(resourcePath('streams', obj.metadata.namespace, obj.metadata.name), obj)
      message.success(creating.value ? 'Created' : 'Applied')
      if (creating.value) clearDraft()
      creating.value = false
      load(saved)
      check.value = undefined
      return saved
    } catch (e) {
      if (e instanceof ApiError && e.conflict && creating.value) {
        error.value = `A Stream ${obj.metadata.name} exists in ${obj.metadata.namespace} already. Choose another name.`
      } else if (e instanceof ApiError && e.conflict) {
        conflict.value = true
      } else {
        error.value = errorText(e)
      }
      return undefined
    } finally {
      busy.value = false
    }
  }

  function discard() {
    const st = live.value ?? base.value
    if (st) load(st)
    check.value = undefined
    error.value = ''
  }

  // keepMine puts the draft on top of the newer Stream; Diff then shows
  // what Apply changes in it.
  function keepMine() {
    if (live.value) base.value = live.value
    stale.value = false
    conflict.value = false
  }

  // The graph adds, inserts, reconnects and removes components by name.
  function add(parent: string, kind: 'stage' | 'sink', type: string) {
    const p = byName(parent)
    if (!p || !draft.value) return
    const n = kind === 'stage' ? branchStage(draft.value, catalog.value, p, type) : addSink(draft.value, catalog.value, p, type)
    selectedId.value = n.id
  }
  function insert(parent: string, child: string, type: string) {
    const p = byName(parent)
    const c = byName(child)
    if (p && c && draft.value) selectedId.value = insertBetween(draft.value, catalog.value, p, c, type).id
  }
  function rewire(child: string, parent: string) {
    const c = byName(child)
    const p = byName(parent)
    if (c && p && draft.value && !reconnect(draft.value, c, p)) message.warning(`${child} cannot read from ${parent}`)
  }
  function canConnect(child: string, parent: string) {
    const c = byName(child)
    return !!c && !!draft.value && upstream(draft.value, c).some((n) => n.name === parent)
  }
  // Removing can be undone for a while: what read from a removed stage now
  // reads from its parent, which is easy to miss.
  function removeNode(n: BuilderNode) {
    const d = draft.value
    if (!d || n.kind === 'source') return
    const before = JSON.stringify(d)
    const selectedBefore = selectedId.value
    remove(d, n)
    if (selectedId.value === n.id) selectedId.value = undefined
    const note = message.info(() => h('span', [
      `${n.name} removed `,
      h(NButton, {
        text: true, type: 'primary', size: 'small', style: 'margin-left: 6px',
        onClick: () => {
          draft.value = reactive({ ...JSON.parse(before), original: d.original }) as Draft
          selectedId.value = selectedBefore
          note.destroy()
        },
      }, { default: () => 'Undo' }),
    ]), { duration: 6000 })
  }
  function removeByName(name: string) {
    const n = byName(name)
    if (n) removeNode(n)
  }
  function select(name: string | undefined) {
    selectedId.value = name ? byName(name)?.id : undefined
  }

  return {
    creating, start, base, draft, display, selected, selectedId, marks, changed, localProblems, managedBy, stale, conflict, busy, error,
    check, checking, original, edited,
    apply, discard, keepMine, add, insert, rewire, canConnect, removeNode, removeByName, select,
  }
}
