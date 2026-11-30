// The layout of a Stream as a graph for Vue Flow: dagre places the source on
// the left and every stage and sink right of the component it reads from.
import { Graph, layout } from '@dagrejs/dagre'
import type { Edge, Node } from '@vue-flow/core'
import type { Stream } from '../types'

export type FlowKind = 'source' | 'stage' | 'sink'

export interface StreamNodeData {
  kind: FlowKind
  type: string
}

export interface StreamEdgeData {
  // child is the component the edge leads to; the edge carries what it
  // receives.
  child: string
}

export const NODE_WIDTH = 210
export const NODE_HEIGHT = 64

export function streamFlow(stream: Stream): { nodes: Node<StreamNodeData>[]; edges: Edge<StreamEdgeData>[] } {
  const spec = stream.spec
  const components = [
    { name: spec.source.name, type: spec.source.type, kind: 'source' as const, from: undefined as string | undefined },
    ...(spec.stages ?? []).map((c) => ({ name: c.name, type: c.type, kind: 'stage' as const, from: c.from || spec.source.name })),
    ...(spec.sinks ?? []).map((c) => ({ name: c.name, type: c.type, kind: 'sink' as const, from: c.from || spec.source.name })),
  ]
  const names = new Set(components.map((c) => c.name))

  const g = new Graph()
  g.setGraph({ rankdir: 'LR', nodesep: 28, ranksep: 120, marginx: 8, marginy: 8 })
  g.setDefaultEdgeLabel(() => ({}))
  for (const c of components) g.setNode(c.name, { width: NODE_WIDTH, height: NODE_HEIGHT })
  for (const c of components) if (c.from && names.has(c.from) && c.from !== c.name) g.setEdge(c.from, c.name)
  layout(g)

  const nodes = components.map((c): Node<StreamNodeData> => {
    const p = g.node(c.name)
    return {
      id: c.name,
      type: 'stream',
      position: { x: p.x - NODE_WIDTH / 2, y: p.y - NODE_HEIGHT / 2 },
      data: { kind: c.kind, type: c.type },
      draggable: false,
      connectable: true,
    }
  })
  const edges = components
    .filter((c) => c.from && names.has(c.from) && c.from !== c.name)
    .map((c): Edge<StreamEdgeData> => ({
      id: `${c.from}->${c.name}`,
      source: c.from!,
      target: c.name,
      type: 'stream',
      data: { child: c.name },
    }))
  return { nodes, edges }
}
