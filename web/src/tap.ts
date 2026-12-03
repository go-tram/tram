// Summaries of the events of a tap, like the text output of tram tap.

export interface TapEvent {
  component: string
  kind?: string
  time?: string
  logs?: { resourceLogs?: any[] }
  metrics?: { resourceMetrics?: any[] }
  traces?: { resourceSpans?: any[] }
  sink?: { duration?: string; error?: string }
  dropped?: string
}

export interface TapMessage {
  id: number
  pod: string
  dropped: number
  event: TapEvent
}

export function kindOf(e: TapEvent) {
  return (e.kind ?? '').replace('COMPONENT_KIND_', '').toLowerCase() || 'source'
}

export function value(v: any): string {
  if (!v) return ''
  if ('stringValue' in v) return v.stringValue
  if ('intValue' in v) return String(v.intValue)
  if ('doubleValue' in v) return String(v.doubleValue)
  if ('boolValue' in v) return String(v.boolValue)
  return JSON.stringify(v)
}

export function attributes(attrs?: any[]): string {
  return (attrs ?? []).map((a) => `${a.key}=${value(a.value)}`).join(' ')
}

export interface Line { label: string; text: string; attrs: string }

// Item is one log record, metric or span of an event, with the resource and
// scope it belongs to.
export interface Item {
  root: 'record' | 'metric' | 'span'
  item: any
  resource: any
  scope: any
}

export function items(e: TapEvent): Item[] {
  const out: Item[] = []
  for (const r of e.logs?.resourceLogs ?? [])
    for (const s of r.scopeLogs ?? [])
      for (const l of s.logRecords ?? []) out.push({ root: 'record', item: l, resource: r.resource, scope: s.scope })
  for (const r of e.metrics?.resourceMetrics ?? [])
    for (const s of r.scopeMetrics ?? [])
      for (const m of s.metrics ?? []) out.push({ root: 'metric', item: m, resource: r.resource, scope: s.scope })
  for (const r of e.traces?.resourceSpans ?? [])
    for (const s of r.scopeSpans ?? [])
      for (const sp of s.spans ?? []) out.push({ root: 'span', item: sp, resource: r.resource, scope: s.scope })
  return out
}

// lines lists the log records, metrics or spans of an event.
export function lines(e: TapEvent): Line[] {
  return items(e).map(({ root, item }) => {
    if (root === 'record') return { label: item.severityText || '-', text: value(item.body), attrs: attributes(item.attributes) }
    if (root === 'metric') return { label: 'metric', text: item.name, attrs: '' }
    return { label: 'span', text: item.name, attrs: attributes(item.attributes) }
  })
}

// Fields are named like the variables of CEL expressions in TRAM:
// record.body, record.attributes["http.route"], resource.attributes["service.name"],
// scope.name, span.name, metric.name.
const fieldPattern = /^(record|metric|span|resource|scope)\.([a-z_]+)(?:\["(.*)"\])?$/

// Fields of the OTLP messages that make sense in a one-line summary.
const knownFields: Record<Item['root'], string[]> = {
  record: ['record.severity_text', 'record.body', 'record.severity_number', 'record.trace_id', 'record.span_id', 'record.event_name'],
  metric: ['metric.name', 'metric.unit', 'metric.description'],
  span: ['span.name', 'span.kind', 'span.trace_id', 'span.span_id', 'span.parent_span_id', 'span.status'],
}

// podField is not part of an event: it shows the pod the event came from.
export const podField = 'pod'

export function validField(path: string) {
  return path.trim() === podField || fieldPattern.test(path.trim())
}

const camel = (s: string) => s.replace(/_([a-z])/g, (_, c) => c.toUpperCase())

// protojson writes bytes as base64; OTLP IDs read better as hex.
function hex(b64: string) {
  try {
    return Array.from(atob(b64), (c) => c.charCodeAt(0).toString(16).padStart(2, '0')).join('')
  } catch {
    return b64
  }
}

function text(field: string, v: any): string {
  if (v === undefined || v === null) return ''
  if (field.endsWith('_id') && typeof v === 'string') return hex(v)
  if (typeof v === 'object') {
    if ('stringValue' in v || 'intValue' in v || 'doubleValue' in v || 'boolValue' in v || 'kvlistValue' in v || 'arrayValue' in v) return value(v)
    if (field === 'status') return [v.code?.replace('STATUS_CODE_', ''), v.message].filter(Boolean).join(' ')
    return JSON.stringify(v)
  }
  return String(v).replace(/^(SEVERITY_NUMBER_|SPAN_KIND_)/, '')
}

// field is the value of a field of an item, or undefined if the item has no
// such field, e.g. record.body of a span.
export function field(it: Item, path: string): string | undefined {
  const m = fieldPattern.exec(path.trim())
  if (!m) return undefined
  const [, root, name, key] = m
  let obj: any
  if (root === 'resource') obj = it.resource
  else if (root === 'scope') obj = it.scope
  else if (root === it.root) obj = it.item
  else return undefined
  if (!obj) return ''
  const v = obj[camel(name)]
  if (key !== undefined) {
    if (!Array.isArray(v)) return ''
    return value(v.find((a: any) => a.key === key)?.value)
  }
  return text(name, v)
}

// fieldsOf lists the fields an event offers: the known fields of its items
// and the keys of their attributes.
export function fieldsOf(e: TapEvent): string[] {
  const out = new Set<string>()
  const attrs = (prefix: string, list?: any[]) => {
    for (const a of list ?? []) out.add(`${prefix}.attributes["${a.key}"]`)
  }
  for (const it of items(e)) {
    for (const f of knownFields[it.root]) out.add(f)
    attrs(it.root, it.item.attributes)
    attrs('resource', it.resource?.attributes)
    attrs('scope', it.scope?.attributes)
    out.add('scope.name')
  }
  return [...out]
}

export function summary(e: TapEvent): string {
  const n = lines(e).length
  if (e.metrics) return `${n} metrics`
  if (e.traces) return `${n} spans`
  return `${n} logs`
}

export function signalOf(e: TapEvent): 'logs' | 'metrics' | 'traces' {
  if (e.metrics) return 'metrics'
  if (e.traces) return 'traces'
  return 'logs'
}

// fieldLabels are short column headers for fields: the attribute key or the
// field name, with the root in front where two would read the same.
export function fieldLabels(paths: string[]): string[] {
  const parts = paths.map((p) => {
    const m = fieldPattern.exec(p.trim())
    if (!m) return { root: '', short: p }
    const [, root, name, key] = m
    if (key !== undefined) return { root, short: key }
    return { root, short: root === 'resource' || root === 'scope' ? `${root}.${name}` : name }
  })
  return parts.map(({ root, short }) =>
    root && parts.filter((o) => o.short === short).length > 1 && !short.startsWith(`${root}.`) ? `${root}.${short}` : short)
}
