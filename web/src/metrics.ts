// The metrics of a Line as the builder edits them: the node metrics the
// core records around every node, chosen per kind on the Line, and the
// groups of a component's own metrics, chosen on its node. Only choices
// that differ from the default are kept, so the resource holds what the
// user changed and nothing else.
import type { CatalogEntry, Line, MetricGroupDoc } from './types'

export type LineMetrics = NonNullable<Line['spec']['metrics']>
// GroupChoices turn groups of a component's own metrics on or off, by name.
export type GroupChoices = { [group: string]: boolean | undefined }
export type PerKind = 'source' | 'stages' | 'sinks'
type NodeMetricKey = 'records' | 'duration' | 'bytes'

// The node metrics a Line chooses per kind, with the defaults of the core.
export const nodeMetrics: { key: NodeMetricKey; label: string; description: string; defaults: Record<PerKind, boolean> }[] = [
  {
    key: 'records', label: 'Records',
    description: 'tram_node_records_total and tram_node_records_out_total: records each node received and passed on',
    defaults: { source: true, stages: false, sinks: true },
  },
  {
    key: 'duration', label: 'Duration',
    description: 'tram_node_duration_seconds: time each node took, by outcome',
    defaults: { source: true, stages: false, sinks: true },
  },
  {
    key: 'bytes', label: 'Bytes',
    description: 'tram_node_bytes_total: size of the OTLP data each node received',
    defaults: { source: false, stages: false, sinks: true },
  },
]
export const kinds: PerKind[] = ['source', 'stages', 'sinks']

export function nodeMetricOn(m: LineMetrics | undefined, key: NodeMetricKey, kind: PerKind): boolean {
  return m?.[key]?.[kind] ?? nodeMetrics.find((n) => n.key === key)!.defaults[kind]
}

// setNodeMetric chooses a node metric for a kind; the default removes the
// choice. It returns the metrics, undefined when none is left.
export function setNodeMetric(m: LineMetrics | undefined, key: NodeMetricKey, kind: PerKind, on: boolean): LineMetrics | undefined {
  const out: LineMetrics = JSON.parse(JSON.stringify(m ?? {}))
  const choice = { ...(out[key] ?? {}) }
  if (on === nodeMetrics.find((n) => n.key === key)!.defaults[kind]) delete choice[kind]
  else choice[kind] = on
  if (Object.keys(choice).length) out[key] = choice
  else delete out[key]
  return prune(out)
}

export function requestSizeOn(m: LineMetrics | undefined): boolean {
  return m?.request_size ?? true
}

export function setRequestSize(m: LineMetrics | undefined, on: boolean): LineMetrics | undefined {
  const out: LineMetrics = JSON.parse(JSON.stringify(m ?? {}))
  if (on) delete out.request_size
  else out.request_size = false
  return prune(out)
}

function prune(m: LineMetrics): LineMetrics | undefined {
  return Object.keys(m).length ? m : undefined
}

// groupsOf are the metric groups a component offers with spec: groups that
// need a field of the spec, like claim_check, only once it is set.
export function groupsOf(entry: CatalogEntry | undefined, spec: Record<string, unknown> | undefined): MetricGroupDoc[] {
  return (entry?.metricGroups ?? []).filter((g) => !g.requires || spec?.[g.requires] !== undefined)
}

export function groupOn(metrics: GroupChoices | undefined, g: MetricGroupDoc): boolean {
  return metrics?.[g.name] ?? g.default
}

// setGroup turns a group on or off; the default removes the choice. It
// returns the choices, undefined when none is left.
export function setGroup(metrics: GroupChoices | undefined, g: MetricGroupDoc, on: boolean): GroupChoices | undefined {
  const out = { ...(metrics ?? {}) }
  if (on === g.default) delete out[g.name]
  else out[g.name] = on
  return Object.values(out).some((v) => v !== undefined) ? out : undefined
}

// statefulTypes lose what they track when they are replaced: changing their
// node, its metrics included, starts them over.
export const statefulTypes: Record<string, string> = {
  sequence: 'A sequence stage starts new epochs, and ends the old ones with close markers if it sends them.',
  sequence_check: 'A sequence check forgets the numbers it is waiting for.',
  batch: 'A batch flushes the events it holds.',
}
