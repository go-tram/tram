// The layout of a Line as a graph for Vue Flow: dagre places the source on
// the left and every stage and sink right of the component it reads from.
import { Graph, layout } from '@dagrejs/dagre'
import type { Edge, Node } from '@vue-flow/core'
import type { Line } from '../types'

export type FlowKind = 'source' | 'stage' | 'sink'

export interface LineNodeData {
  kind: FlowKind
  type: string
  // metrics are the component's choices of its own metric groups, and
  // fields the names of the fields its spec sets, which some groups need.
  metrics?: { [group: string]: boolean | undefined }
  fields?: string[]
}

export interface LineEdgeData {
  // child is the component the edge leads to; the edge carries what it
  // receives.
  child: string
}

export const NODE_WIDTH = 210
export const NODE_HEIGHT = 64

export function lineFlow(line: Line): { nodes: Node<LineNodeData>[]; edges: Edge<LineEdgeData>[] } {
  const spec = line.spec
  const components = [
    { ...spec.source, kind: 'source' as const, from: undefined as string | undefined },
    ...(spec.stages ?? []).map((c) => ({ ...c, kind: 'stage' as const, from: c.from || spec.source.name })),
    ...(spec.sinks ?? []).map((c) => ({ ...c, kind: 'sink' as const, from: c.from || spec.source.name })),
  ]
  const names = new Set(components.map((c) => c.name))

  const g = new Graph()
  g.setGraph({ rankdir: 'LR', nodesep: 28, ranksep: 120, marginx: 8, marginy: 8 })
  g.setDefaultEdgeLabel(() => ({}))
  for (const c of components) g.setNode(c.name, { width: NODE_WIDTH, height: NODE_HEIGHT })
  for (const c of components) if (c.from && names.has(c.from) && c.from !== c.name) g.setEdge(c.from, c.name)
  layout(g)

  const nodes = components.map((c): Node<LineNodeData> => {
    const p = g.node(c.name)
    return {
      id: c.name,
      type: 'line',
      position: { x: p.x - NODE_WIDTH / 2, y: p.y - NODE_HEIGHT / 2 },
      data: { kind: c.kind, type: c.type, metrics: c.metrics, fields: Object.keys(c.spec ?? {}) },
      draggable: false,
      connectable: true,
    }
  })
  const edges = components
    .filter((c) => c.from && names.has(c.from) && c.from !== c.name)
    .map((c): Edge<LineEdgeData> => ({
      id: `${c.from}->${c.name}`,
      source: c.from!,
      target: c.name,
      type: 'line',
      data: { child: c.name },
    }))
  return { nodes, edges }
}
