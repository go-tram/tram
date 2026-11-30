// The layout of a stream's tree: the source on the left, every stage and
// sink right of the node its `from` names, leaves one per row.
import type { Stream } from './types'

export type GraphKind = 'source' | 'stage' | 'sink'

export interface GraphNode {
  name: string
  type: string
  kind: GraphKind
  children: GraphNode[]
  x: number
  y: number
}

export interface GraphEdge {
  from: GraphNode
  to: GraphNode
}

export interface GraphLayout {
  nodeH: number
  nodes: GraphNode[]
  edges: GraphEdge[]
  width: number
  height: number
}

export const NODE_W = 170
export const NODE_H = 46

export function layoutStream(stream: Stream, gapX = 60, gapY = 18, nodeH = NODE_H): GraphLayout {
  const spec = stream.spec
  const root: GraphNode = { name: spec.source.name, type: spec.source.type, kind: 'source', children: [], x: 0, y: 0 }
  const byName = new Map<string, GraphNode>([[root.name, root]])
  const pending = [
    ...(spec.stages ?? []).map((c) => ({ c, kind: 'stage' as const })),
    ...(spec.sinks ?? []).map((c) => ({ c, kind: 'sink' as const })),
  ]
  for (const { c, kind } of pending) byName.set(c.name, { name: c.name, type: c.type, kind, children: [], x: 0, y: 0 })
  const orphans: GraphNode[] = []
  for (const { c } of pending) {
    const parent = byName.get(c.from || root.name)
    const node = byName.get(c.name)!
    if (parent && parent !== node) parent.children.push(node)
    else orphans.push(node)
  }
  let row = 0
  const nodes: GraphNode[] = []
  const edges: GraphEdge[] = []
  const place = (n: GraphNode, depth: number, seen: Set<GraphNode>) => {
    if (seen.has(n)) return
    seen.add(n)
    n.x = depth * (NODE_W + gapX)
    nodes.push(n)
    if (n.children.length === 0) {
      n.y = row++ * (nodeH + gapY)
      return
    }
    for (const child of n.children) {
      edges.push({ from: n, to: child })
      place(child, depth + 1, seen)
    }
    const ys = n.children.map((c) => c.y)
    n.y = (Math.min(...ys) + Math.max(...ys)) / 2
  }
  const seen = new Set<GraphNode>()
  place(root, 0, seen)
  for (const o of orphans) place(o, 1, seen)
  const width = Math.max(...nodes.map((n) => n.x)) + NODE_W + 2
  const height = Math.max(row, 1) * (nodeH + gapY)
  return { nodeH, nodes, edges, width, height }
}

// edgePath is a curve from the right of one node to the left of another.
export function edgePath(x1: number, y1: number, x2: number, y2: number): string {
  const mx = (x1 + x2) / 2
  return `M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}`
}
