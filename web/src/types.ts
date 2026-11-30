// Kubernetes objects as the UI receives them; only the fields it reads are
// typed.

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

export interface Component {
  name: string
  type: string
  from?: string
  spec?: Record<string, unknown>
}

export interface Stream {
  apiVersion: string
  kind: 'Stream'
  metadata: Metadata
  spec: {
    engineRefs?: { name: string }[]
    source: Component
    stages?: Component[]
    sinks: Component[]
    metrics?: Record<string, unknown>
    suspended?: boolean
  }
  status?: {
    mounted?: boolean
    engines?: { name: string; conditions?: Condition[] }[]
  }
}

export interface Engine {
  apiVersion: string
  kind: 'Engine'
  metadata: Metadata
  spec: {
    replicas?: number
    image?: string
    autoscaling?: { enabled?: boolean; minReplicas?: number; maxReplicas?: number; targetCPUUtilizationPercentage?: number }
    storage?: { size: string; storageClassName?: string; mountPath?: string }
    resources?: Record<string, unknown>
    runtime?: { logLevel?: string; api?: { httpPort?: number; grpcPort?: number; adminPort?: number } }
    ports?: { name: string; port: number }[]
    [key: string]: unknown
  }
  status?: {
    observedGeneration?: number
    replicas?: number
    readyReplicas?: number
    streams?: number
    workload?: string
    volumes?: number
    drainingVolumes?: number
    conditions?: Condition[]
  }
}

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

export interface EngineDetail {
  engine: Engine
  pods: Part<PodInfo>
  volumes: Part<VolumeInfo>
  jobs: Part<JobInfo>
  streams: Part<Stream>
  events: Part<EventInfo>
}

export interface StreamDetail {
  stream: Stream
  events: Part<EventInfo>
}

export interface CatalogEntry {
  kind: 'source' | 'stage' | 'sink'
  type: string
  drivers?: string[]
  description: string
  // The spec the stream builder starts the component with, and per driver
  // the options it puts under the driver's name.
  example?: Record<string, unknown>
  driverOptions?: Record<string, Record<string, unknown>>
  // The fields of the spec and of each driver's options, from COMPONENTS.md.
  fields?: FieldDoc[]
  driverFields?: Record<string, FieldDoc[]>
}

export interface FieldDoc {
  name: string
  type: string
  required?: string
  default?: string
  description: string
}

// NodeCounts are counters of a component, summed over the pods; a counter
// the Stream's metrics turn off is missing.
export interface NodeCounts {
  in?: number
  out?: number
  events?: number
  failed?: number
}

export interface StreamMetrics {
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
  auth: 'oidc' | 'none'
}
