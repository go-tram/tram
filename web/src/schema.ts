// JSON Schemas for the YAML editors, from the component reference the
// manager generates from the Go specs (ADR 0023).
import type { CatalogEntry } from './types'

type Schema = Record<string, any>

// In a Stream resource, any value of a spec may come from a Secret or
// ConfigMaps instead (valueFrom), which the reference of the component does
// not know: the manager resolves it before the component sees it.
const valueFrom: Schema = {
  type: 'object',
  description: 'The value from a Secret (`secretKeyRef`) or ConfigMaps (`configMapSelector`) of the namespace',
  properties: { valueFrom: { type: 'object' } },
  required: ['valueFrom'],
  additionalProperties: false,
}

// allowRefs lets every value of a spec be a reference. A value is wrapped
// in anyOf with the reference; an object with fields instead gets valueFrom
// as a field of its own, so completion still reaches its fields.
function allowRefs(schema: Schema): Schema {
  if (!schema || typeof schema !== 'object') return schema
  const out: Schema = { ...schema }
  if (out.properties) {
    out.properties = Object.fromEntries(Object.entries(out.properties as Record<string, Schema>).map(([name, p]) => {
      const inner = allowRefs(p)
      if (inner.properties) {
        return [name, { ...inner, properties: { ...inner.properties, valueFrom: valueFrom.properties.valueFrom } }]
      }
      return [name, { description: inner.description, anyOf: [inner, valueFrom] }]
    }))
  }
  if (out.items) out.items = allowRefs(out.items)
  for (const key of ['allOf', 'anyOf'] as const) {
    if (Array.isArray(out[key])) out[key] = out[key].map(allowRefs)
  }
  if (out.then) out.then = allowRefs(out.then)
  return out
}

// specSchema is the schema of a component's spec, as the builder edits it.
export function specSchema(entry?: CatalogEntry): Schema | undefined {
  return entry?.schema ? allowRefs(entry.schema) : undefined
}

export type ComponentKind = 'source' | 'stage' | 'sink'

// componentSchema is the schema of one component of a Stream, as the
// detail view of a Stream edits it: its spec follows the schema of its type.
export function componentSchema(catalog: CatalogEntry[], kind: ComponentKind): Schema | undefined {
  if (!catalog.length) return undefined
  const entries = catalog.filter((c) => c.kind === kind)
  return {
    type: 'object',
    properties: {
      name: { type: 'string', description: `Name of the ${kind}, unique in the Stream` },
      type: { enum: entries.map((c) => c.type), description: `Type of the ${kind}` },
      ...(kind !== 'source' ? { from: { type: 'string', description: 'The component it reads from' } } : {}),
      spec: { type: 'object', description: 'The options of the component, see its type' },
    },
    required: kind === 'source' ? ['name', 'type'] : ['name', 'type', 'from'],
    additionalProperties: false,
    allOf: entries.filter((c) => c.schema).map((c) => ({
      if: { properties: { type: { const: c.type } }, required: ['type'] },
      then: { properties: { spec: specSchema(c) } },
    })),
  }
}

// streamSchema is the schema of a Stream resource: every component's spec
// follows the schema of its type.
export function streamSchema(catalog: CatalogEntry[]): Schema | undefined {
  if (!catalog.length) return undefined
  const component = (kind: ComponentKind) => componentSchema(catalog, kind)!
  return {
    type: 'object',
    properties: {
      apiVersion: { const: 'io.tram.core/v1' },
      kind: { const: 'Stream' },
      metadata: { type: 'object' },
      spec: {
        type: 'object',
        properties: {
          engineRefs: {
            type: 'array', description: 'The Engines that run the Stream',
            items: { type: 'object', properties: { name: { type: 'string' } }, required: ['name'] },
          },
          source: component('source'),
          stages: { type: 'array', items: component('stage') },
          sinks: { type: 'array', items: component('sink') },
          metrics: { type: 'object', description: 'Which metrics of the components are recorded' },
          suspended: { type: 'boolean', description: 'Stops the Stream without deleting it' },
        },
        required: ['source', 'sinks'],
      },
      status: { type: 'object' },
    },
  }
}
