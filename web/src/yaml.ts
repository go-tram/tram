import { parse, stringify } from 'yaml'

// Fields of the metadata that the API server owns; they are hidden in the
// editor, except the resourceVersion that detects conflicting changes.
const serverFields = ['uid', 'generation', 'creationTimestamp', 'managedFields', 'selfLink', 'deletionGracePeriodSeconds']

// editable returns the resource as the user edits it: without status and the
// server's metadata.
export function editable<T extends { metadata?: Record<string, unknown>; status?: unknown }>(obj: T): Record<string, unknown> {
  // Not structuredClone: it cannot copy Vue's reactive proxies.
  const copy = JSON.parse(JSON.stringify(obj)) as Record<string, any>
  delete copy.status
  if (copy.metadata) {
    for (const f of serverFields) delete copy.metadata[f]
    const annotations = copy.metadata.annotations
    if (annotations) {
      delete annotations['kubectl.kubernetes.io/last-applied-configuration']
      if (Object.keys(annotations).length === 0) delete copy.metadata.annotations
    }
  }
  return copy
}

export function toYaml(obj: unknown): string {
  return stringify(obj, { lineWidth: 0, aliasDuplicateObjects: false })
}

export function fromYaml(text: string): Record<string, any> {
  const value = parse(text)
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('the YAML is no object')
  }
  return value
}

// withoutVersion is the text of a resource without its resourceVersion, to
// compare what the user changed.
export function withoutVersion(text: string): string {
  try {
    const obj = fromYaml(text)
    if (obj.metadata) delete obj.metadata.resourceVersion
    return toYaml(obj)
  } catch {
    return text
  }
}
