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

// lines lists the log records, metrics or spans of an event.
export function lines(e: TapEvent): Line[] {
  const out: Line[] = []
  for (const r of e.logs?.resourceLogs ?? [])
    for (const s of r.scopeLogs ?? [])
      for (const l of s.logRecords ?? []) out.push({ label: l.severityText || '-', text: value(l.body), attrs: attributes(l.attributes) })
  for (const r of e.metrics?.resourceMetrics ?? [])
    for (const s of r.scopeMetrics ?? [])
      for (const m of s.metrics ?? []) out.push({ label: 'metric', text: m.name, attrs: '' })
  for (const r of e.traces?.resourceSpans ?? [])
    for (const s of r.scopeSpans ?? [])
      for (const sp of s.spans ?? []) out.push({ label: 'span', text: sp.name, attrs: attributes(sp.attributes) })
  return out
}

export function summary(e: TapEvent): string {
  const n = lines(e).length
  if (e.metrics) return `${n} metrics`
  if (e.traces) return `${n} spans`
  return `${n} logs`
}
