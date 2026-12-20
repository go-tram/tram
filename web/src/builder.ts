// The model of a Line as the user edits it in the graph: a draft,
// with the spec of each component kept as YAML text, so a typo in one
// component does not lose the others.
import { fromYaml, toYaml } from './yaml'
import type { CatalogEntry, Line } from './types'
import type { GroupChoices, LineMetrics } from './metrics'

export type NodeKind = 'source' | 'stage' | 'sink'

export interface BuilderNode {
  // id stays the same when the user renames the component.
  id: number
  kind: NodeKind
  name: string
  type: string
  from?: string
  specText: string
  // metrics turns groups of the component's own metrics on or off; only the
  // choices that differ from the defaults.
  metrics?: GroupChoices
}

export interface Draft {
  namespace: string
  name: string
  depots: string[]
  suspended: boolean
  // The source is chosen first; a new Line starts without one.
  source?: BuilderNode
  stages: BuilderNode[]
  sinks: BuilderNode[]
  // metrics are the node metrics and labels of the Line.
  metrics?: LineMetrics
  // The resource the draft was opened from, for the fields the builder does
  // not show (labels, annotations) and the resourceVersion.
  original?: Line
}

let nextId = 1

export function node(
  kind: NodeKind, name: string, type: string, spec?: Record<string, unknown>, from?: string, metrics?: GroupChoices,
): BuilderNode {
  return { id: nextId++, kind, name, type, from, specText: specToText(spec), ...(metrics ? { metrics: { ...metrics } } : {}) }
}

function specToText(spec?: Record<string, unknown>) {
  return spec && Object.keys(spec).length ? toYaml(spec) : ''
}

export function example(catalog: CatalogEntry[], kind: NodeKind, type: string): Record<string, unknown> | undefined {
  const entry = catalog.find((c) => c.kind === kind && c.type === type)
  return entry?.example ? JSON.parse(JSON.stringify(entry.example)) : undefined
}

// newDraft starts a Line from nothing: the user picks the source first.
export function newDraft(namespace: string): Draft {
  return { namespace, name: 'my-line', depots: [], suspended: false, stages: [], sinks: [] }
}

// setSource gives the draft a source of type; the components that read from
// no existing component read from it.
export function setSource(d: Draft, catalog: CatalogEntry[], type: string): BuilderNode {
  const source = node('source', uniqueName(d, type), type, example(catalog, 'source', type))
  const known = new Set([...d.stages, ...d.sinks].map((n) => n.name))
  for (const n of [...d.stages, ...d.sinks]) if (!n.from || !known.has(n.from)) n.from = source.name
  d.source = source
  return source
}

export function sourceName(d: Draft): string {
  return d.source?.name ?? ''
}

export function fromLine(line: Line): Draft {
  const s = line.spec
  return {
    namespace: line.metadata.namespace,
    name: line.metadata.name,
    depots: (s.depotRefs ?? []).map((e) => e.name),
    suspended: !!s.suspended,
    source: node('source', s.source.name, s.source.type, s.source.spec, undefined, s.source.metrics),
    stages: (s.stages ?? []).map((c) => node('stage', c.name, c.type, c.spec, c.from, c.metrics)),
    sinks: s.sinks.map((c) => node('sink', c.name, c.type, c.spec, c.from, c.metrics)),
    ...(s.metrics ? { metrics: JSON.parse(JSON.stringify(s.metrics)) } : {}),
    original: line,
  }
}

export function nodes(d: Draft): BuilderNode[] {
  return [...(d.source ? [d.source] : []), ...d.stages, ...d.sinks]
}

export function parseSpec(n: BuilderNode): Record<string, any> | undefined {
  if (!n.specText.trim()) return undefined
  return fromYaml(n.specText)
}

// problems are what keeps the draft from becoming a resource, found in the
// browser: the TRAM and Kubernetes checks run on the server.
export function problems(d: Draft): string[] {
  const out: string[] = []
  if (!/^[a-z0-9]([-a-z0-9]*[a-z0-9])?$/.test(d.name)) out.push('The name of the Line must be a lowercase DNS label, e.g. my-line')
  if (!d.namespace) out.push('Choose a namespace')
  if (!d.source) out.push('Choose a source')
  if (!d.sinks.length) out.push('A line needs at least one sink')
  const read = new Set(nodes(d).filter((n) => n.kind !== 'source').map((n) => n.from || sourceName(d)))
  for (const s of d.stages) if (!read.has(s.name)) out.push(`Nothing reads from the stage ${s.name}: add a sink after it or remove it`)
  return [...out, ...nodeProblems(d)]
}

// nodeProblems are the problems of the source, stages and sinks: missing or
// repeated names and specs that do not parse.
function nodeProblems(d: Draft): string[] {
  const out: string[] = []
  const seen = new Set<string>()
  for (const n of nodes(d)) {
    if (!n.name) out.push(`A ${n.kind} has no name`)
    else if (seen.has(n.name)) out.push(`The name ${n.name} is used twice`)
    seen.add(n.name)
    try {
      parseSpec(n)
    } catch (e) {
      out.push(`${n.name}: the spec is no valid YAML object: ${e instanceof Error ? e.message : e}`)
    }
  }
  return out
}

// toLine builds the resource; a spec that does not parse is left out, so
// the graph and the preview still show the rest.
export function toLine(d: Draft): Line {
  const specOf = (n: BuilderNode) => {
    try {
      const spec = parseSpec(n)
      return spec ? { spec } : {}
    } catch {
      return {}
    }
  }
  const metricsOf = (n: BuilderNode) => (n.metrics && Object.keys(n.metrics).length ? { metrics: { ...n.metrics } } : {})
  const component = (n: BuilderNode) => ({ name: n.name, type: n.type, ...specOf(n), ...metricsOf(n) })
  const child = (n: BuilderNode) => ({ ...component(n), from: n.from || sourceName(d) })
  const original = d.original
  const metadata: Line['metadata'] = { name: d.name, namespace: d.namespace }
  if (original) {
    if (original.metadata.resourceVersion) metadata.resourceVersion = original.metadata.resourceVersion
    if (original.metadata.labels) metadata.labels = original.metadata.labels
    if (original.metadata.annotations) metadata.annotations = original.metadata.annotations
  }
  const spec: Line['spec'] = {
    ...(d.depots.length ? { depotRefs: d.depots.map((name) => ({ name })) } : {}),
    // Without a source, the preview shows the rest; problems() reports it.
    source: d.source ? component(d.source) : (undefined as unknown as ReturnType<typeof component>),
    ...(d.stages.length ? { stages: d.stages.map(child) } : {}),
    sinks: d.sinks.map(child),
  }
  if (d.metrics && Object.keys(d.metrics).length) spec.metrics = d.metrics
  if (d.suspended) spec.suspended = true
  return { apiVersion: 'io.tram.core/v1', kind: 'Line', metadata, spec }
}

export function uniqueName(d: Draft, base: string): string {
  const names = new Set(nodes(d).map((n) => n.name))
  if (!names.has(base)) return base
  for (let i = 2; ; i++) if (!names.has(`${base}-${i}`)) return `${base}-${i}`
}

// rename renames a component and the references of the others to it.
export function rename(d: Draft, n: BuilderNode, name: string) {
  for (const other of nodes(d)) if (other !== n && (other.from === n.name || (!other.from && n.kind === 'source'))) other.from = name
  n.name = name
}

export function addSink(d: Draft, catalog: CatalogEntry[], parent: BuilderNode, type: string): BuilderNode {
  const sink = node('sink', uniqueName(d, type), type, example(catalog, 'sink', type), parent.name)
  d.sinks.push(sink)
  return sink
}

// branchStage adds a stage that reads from parent, beside the components
// that read from it already.
export function branchStage(d: Draft, catalog: CatalogEntry[], parent: BuilderNode, type: string): BuilderNode {
  const stage = node('stage', uniqueName(d, type), type, example(catalog, 'stage', type), parent.name)
  const at = d.stages.indexOf(parent)
  d.stages.splice(at < 0 ? d.stages.length : at + 1, 0, stage)
  return stage
}

// insertBetween puts a new stage between parent and child.
export function insertBetween(d: Draft, catalog: CatalogEntry[], parent: BuilderNode, child: BuilderNode, type: string): BuilderNode {
  const stage = node('stage', uniqueName(d, type), type, example(catalog, 'stage', type), parent.name)
  child.from = stage.name
  const at = d.stages.indexOf(parent)
  d.stages.splice(at < 0 ? 0 : at + 1, 0, stage)
  return stage
}

// reconnect lets child read from parent, if that makes no cycle.
export function reconnect(d: Draft, child: BuilderNode, parent: BuilderNode): boolean {
  if (child.kind === 'source' || !upstream(d, child).includes(parent)) return false
  child.from = parent.name
  return true
}

// remove takes a stage or sink out; the components that read from a removed
// stage read from what it read from.
export function remove(d: Draft, n: BuilderNode) {
  if (n.kind === 'source') {
    d.source = undefined
    return
  }
  for (const other of nodes(d)) if (other.from === n.name) other.from = n.from
  d.stages = d.stages.filter((s) => s !== n)
  d.sinks = d.sinks.filter((s) => s !== n)
}

// changeType starts the component over with the example of its new type.
export function changeType(catalog: CatalogEntry[], n: BuilderNode, type: string) {
  // Another type has other metric groups, or none, but resetting the spec of
  // the same type keeps them.
  if (n.type !== type) n.metrics = undefined
  n.type = type
  n.specText = specToText(example(catalog, n.kind, type))
}

// changeDriver swaps the options under the driver's name for those of the
// new driver, and keeps the component's own fields.
export function changeDriver(catalog: CatalogEntry[], n: BuilderNode, driver: string) {
  const entry = catalog.find((c) => c.kind === n.kind && c.type === n.type)
  const spec = parseSpec(n) ?? {}
  if (typeof spec.driver === 'string') delete spec[spec.driver]
  spec.driver = driver
  spec[driver] = JSON.parse(JSON.stringify(entry?.driverOptions?.[driver] ?? {}))
  n.specText = toYaml(spec)
}

export function driverOf(n: BuilderNode): string | undefined {
  try {
    const d = parseSpec(n)?.driver
    return typeof d === 'string' ? d : undefined
  } catch {
    return undefined
  }
}

// upstream are the components n may read from: the source and the stages
// that do not read from n themselves.
export function upstream(d: Draft, n: BuilderNode): BuilderNode[] {
  const below = new Set<string>([n.name])
  let grown = true
  while (grown) {
    grown = false
    for (const s of d.stages) {
      if (!below.has(s.name) && below.has(s.from || sourceName(d))) {
        below.add(s.name)
        grown = true
      }
    }
  }
  return [...(d.source ? [d.source] : []), ...d.stages].filter((c) => n.kind === 'sink' || !below.has(c.name))
}

// managedElsewhere names the tool that rolls the resource out, if it has
// the marks of one: changes made here would be overwritten.
export function managedElsewhere(s?: Line): string | undefined {
  if (!s) return undefined
  const labels = s.metadata.labels ?? {}
  const annotations = s.metadata.annotations ?? {}
  const keys = [...Object.keys(labels), ...Object.keys(annotations)]
  if (keys.some((k) => k.startsWith('argocd.argoproj.io/'))) return 'Argo CD'
  if (keys.some((k) => k.includes('fluxcd.io/'))) return 'Flux'
  const managedBy = labels['app.kubernetes.io/managed-by']
  if (managedBy) return managedBy
  return undefined
}

// The draft of a new Line is kept in the browser, so a reload keeps it.
const draftKey = 'tram.builder.draft'

// worthKeeping: a draft is kept once it has more than its source; a source
// alone is quickly chosen again.
export function worthKeeping(d: Draft): boolean {
  return !!d.source && d.stages.length + d.sinks.length > 0
}

export function saveDraft(d: Draft) {
  if (d.original) return
  if (worthKeeping(d)) localStorage.setItem(draftKey, JSON.stringify(d))
  else clearDraft()
}

// draftSummary describes a draft in a few words, e.g. "the source otlp, a
// stage and 2 sinks".
export function draftSummary(d: Draft): string {
  const count = (n: number, one: string) => (n === 1 ? `a ${one}` : `${n} ${one}s`)
  const parts = [`the source ${d.source?.type}`]
  if (d.stages.length) parts.push(count(d.stages.length, 'stage'))
  if (d.sinks.length) parts.push(count(d.sinks.length, 'sink'))
  return parts.length > 1 ? `${parts.slice(0, -1).join(', ')} and ${parts.at(-1)}` : parts[0]
}

export function loadDraft(): Draft | undefined {
  try {
    const raw = localStorage.getItem(draftKey)
    if (!raw) return undefined
    const d = JSON.parse(raw) as Draft
    if (!worthKeeping(d)) return undefined
    for (const n of nodes(d)) nextId = Math.max(nextId, n.id + 1)
    return d
  } catch {
    return undefined
  }
}

export function clearDraft() {
  localStorage.removeItem(draftKey)
}

// docsUrl is the page of a component in the documentation.
export function docsUrl(kind: NodeKind, type: string): string {
  const base = `https://gotram.dev/components/${kind}s/`
  if (kind === 'sink' && type === 'noop') return base
  return base + type.replace('_', '-').replace(/^noop$/, 'no-op') + '/'
}
