// The component catalog of the manager, loaded once per page load.
import { parseDocument, isMap, isSeq, type Node as YamlNode } from 'yaml'
import { api } from './api'
import type { CatalogEntry } from './types'

let loading: Promise<CatalogEntry[]> | undefined

export function loadCatalog(): Promise<CatalogEntry[]> {
  loading ??= api.get<CatalogEntry[]>('/api/components').catch((e) => {
    loading = undefined
    throw e
  })
  return loading
}

export interface ComponentAt {
  kind: 'source' | 'stage' | 'sink'
  type: string
  driver?: string
}

// componentAt finds the component of a Stream resource in YAML whose block
// holds offset, e.g. the cursor of an editor.
export function componentAt(text: string, offset: number): ComponentAt | undefined {
  let doc
  try {
    doc = parseDocument(text)
  } catch {
    return undefined
  }
  const inside = (n: YamlNode | null | undefined) => !!n?.range && offset >= n.range[0] && offset <= n.range[2]
  const describe = (n: unknown, kind: ComponentAt['kind']): ComponentAt | undefined => {
    if (!isMap(n)) return undefined
    const type = n.get('type')
    if (typeof type !== 'string') return undefined
    const spec = n.get('spec')
    const driver = isMap(spec) ? spec.get('driver') : undefined
    return { kind, type, driver: typeof driver === 'string' ? driver : undefined }
  }
  const spec = doc.getIn(['spec'], true)
  if (!isMap(spec)) return undefined
  const source = spec.get('source', true) as YamlNode | undefined
  if (inside(source)) return describe(source, 'source')
  for (const [key, kind] of [['stages', 'stage'], ['sinks', 'sink']] as const) {
    const list = spec.get(key, true)
    if (!isSeq(list)) continue
    for (const item of list.items as YamlNode[]) if (inside(item)) return describe(item, kind)
  }
  return undefined
}
