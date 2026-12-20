// Kubernetes objects as the UI receives them.
import type { DepotResource, LineResource } from './gen/crds'

export interface Condition {
  type: string
  status: 'True' | 'False' | 'Unknown'
  reason?: string
  message?: string
  lastTransitionTime?: string
}

export interface Metadata {
  name: string
  namespace: string
  resourceVersion?: string
  creationTimestamp?: string
  generation?: number
  labels?: Record<string, string>
  annotations?: Record<string, string>
  deletionTimestamp?: string
  finalizers?: string[]
  [key: string]: unknown
}

// A component of a Line: its source, a stage or a sink.
export type Component = Omit<LineResource['spec']['source'], 'spec'> & {
  from?: string
  spec?: Record<string, unknown>
}

// The resources as the API server returns them; their spec and status come
// from the CRDs (src/gen/crds.ts, `pnpm gen`).
export type Line = LineResource & { metadata: Metadata }
export type Depot = DepotResource & { metadata: Metadata }

export interface Part<T> {
  items: T[]
  error?: string
}

export interface PodInfo {
  name: string
  phase: string
  ready: boolean
  restarts: number
  node: string
  ip: string
  started?: string
  deleting: boolean
  image: string
  reason?: string
}

export interface VolumeInfo {
  name: string
  phase: string
  capacity: string
  storageClass: string
}

export interface JobInfo {
  name: string
  active: number
  succeeded: number
  failed: number
  started?: string
  completed?: string
}

export interface EventInfo {
  type: string
  reason: string
  message: string
  count: number
  last: string
}

export interface DepotDetail {
  depot: Depot
  pods: Part<PodInfo>
  volumes: Part<VolumeInfo>
  jobs: Part<JobInfo>
  lines: Part<Line>
  events: Part<EventInfo>
}

export interface LineDetail {
  line: Line
  events: Part<EventInfo>
}

export interface CatalogEntry {
  kind: 'source' | 'stage' | 'sink'
  type: string
  drivers?: string[]
  description: string
  // The spec the line builder starts the component with, and per driver
  // the options it puts under the driver's name.
  example?: Record<string, unknown>
  driverOptions?: Record<string, Record<string, unknown>>
  // The fields of the spec and of each driver's options, from COMPONENTS.md.
  fields?: FieldDoc[]
  driverFields?: Record<string, FieldDoc[]>
  // The JSON Schema of the spec, generated from the Go specs.
  schema?: Record<string, any>
  // The groups of the component's own metrics, which the metrics of its node
  // turn on or off.
  metricGroups?: MetricGroupDoc[]
}

export interface MetricGroupDoc {
  name: string
  default: boolean
  description: string
  // The spec field the group needs, e.g. claim_check.
  requires?: string
}

export interface FieldDoc {
  name: string
  type: string
  required?: string
  default?: string
  description: string
}

// NodeCounts are counters of a component, summed over the pods; a counter
// the Line's metrics turn off is missing.
export interface NodeCounts {
  in?: number
  out?: number
  events?: number
  failed?: number
}

export interface LineMetrics {
  pods: number
  nodes: Record<string, NodeCounts>
  problems?: string[]
}

// NodeRates are per second, from two readings of the counters.
export interface NodeRates {
  in?: number
  out?: number
  failed?: number
}

export interface Problem {
  source: 'tram' | 'kubernetes'
  message: string
}

export interface TestCase {
  name: string
  input: Record<string, unknown>
  expect: Record<string, unknown>
}

export interface TestResult {
  name: string
  passed: boolean
  problems?: string[]
}

export interface Session {
  user: string
  groups?: string[]
  auth: 'proxy' | 'none'
}
