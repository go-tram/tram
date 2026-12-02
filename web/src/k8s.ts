// The raw objects of the Kubernetes API, which the UI's proxy passes through,
// and what the views read out of them: lists, label selectors of the
// manager's resources, and the rows the tables show.
import type { EventInfo, JobInfo, Part, PodInfo, VolumeInfo } from './types'
import { errorText } from './api'

// List is a Kubernetes list as the API server writes it.
export interface List<T> {
  items: T[]
}

// Object is the metadata every Kubernetes object carries.
export interface ObjectMeta {
  name: string
  namespace?: string
  uid?: string
  labels?: Record<string, string>
  annotations?: Record<string, string>
  deletionTimestamp?: string
  creationTimestamp?: string
  // What the API server's field managers wrote; the UI drops it.
  managedFields?: unknown
}

// Pod is the core/v1 Pod, as much of it as the UI reads.
export interface Pod {
  metadata: ObjectMeta
  spec: { nodeName?: string; containers: { image: string }[] }
  status: {
    phase: string
    reason?: string
    podIP?: string
    startTime?: string
    conditions?: { type: string; status: string }[]
    containerStatuses?: { restartCount: number; image: string; state: { waiting?: { reason: string } } }[]
  }
}

// PersistentVolumeClaim is the core/v1 claim, as much as the UI reads.
export interface PersistentVolumeClaim {
  metadata: ObjectMeta
  spec: { storageClassName?: string }
  status: { phase: string; capacity?: Record<string, string> }
}

// Job is the batch/v1 drain Job, as much as the UI reads.
export interface Job {
  metadata: ObjectMeta
  status: {
    active?: number
    succeeded?: number
    failed?: number
    startTime?: string
    completionTime?: string
  }
}

// K8sEvent is the core/v1 event about an object, as much as the UI reads.
export interface K8sEvent {
  type: string
  reason: string
  message: string
  count?: number
  lastTimestamp?: string
  eventTime?: string
}

// Namespace is the cluster's own, by name only.
export interface Namespace {
  metadata: ObjectMeta
}

// StorageClass is the class of an Engine's volumes, by name and default.
export interface StorageClass {
  metadata: ObjectMeta
}

// The labels of the manager's generated resources: the label that names the
// Engine a resource belongs to, and the label that assigns a Stream to one.
export const engineLabel = 'tram.io/engine'
export const engineStreamLabel = (engine: string) => `engine.tram.io/${engine}`
// drainLabel names the Engine on its drain Jobs, which do not carry
// engineLabel: the Engine's Service and disruption budget select by it.
export const drainLabel = 'tram.io/drain'

// byEngine selects the resources the manager generated for an Engine, and
// streamsOf the Streams that name it.
export const byEngine = (engine: string) => encodeURIComponent(`${engineLabel}=${engine}`)
export const streamsOf = (engine: string) => encodeURIComponent(engineStreamLabel(engine))
// drainsOf selects the drain Jobs of an Engine.
export const drainsOf = (engine: string) => encodeURIComponent(`${drainLabel}=${engine}`)
// ofAnEngine selects the pods of every Engine at once: the engines page
// reads them for the version of each Engine's instances.
export const ofAnEngine = encodeURIComponent(engineLabel)

// about selects the events about an object of kind.
export const about = (kind: string, name: string) =>
  encodeURIComponent(`involvedObject.kind=${kind},involvedObject.name=${name}`)

// withoutManagedFields returns the object as the UI shows and edits it: the
// API server adds managedFields, which nobody wants to read.
export function withoutManagedFields<T extends { metadata: ObjectMeta }>(obj: T): T {
  const { managedFields: _drop, ...metadata } = obj.metadata
  return { ...obj, metadata }
}

// podRow is the pod as the Engine's table shows it, derived like the columns
// of the old API: ready from the PodReady condition, restarts summed over
// the containers, and the first waiting reason as the status to show.
export function podRow(pod: Pod): PodInfo {
  const row: PodInfo = {
    name: pod.metadata.name,
    phase: pod.status.phase,
    ready: pod.status.conditions?.some((c) => c.type === 'PodReady' && c.status === 'True') ?? false,
    restarts: 0,
    node: pod.spec.nodeName ?? '',
    ip: pod.status.podIP ?? '',
    started: pod.status.startTime,
    deleting: pod.metadata.deletionTimestamp !== undefined,
    image: pod.spec.containers[0]?.image ?? '',
  }
  for (const cs of pod.status.containerStatuses ?? []) {
    row.restarts += cs.restartCount
    if (!row.image) row.image = cs.image
    if (cs.state.waiting?.reason && !row.reason) row.reason = cs.state.waiting.reason
  }
  if (pod.status.reason) row.reason = pod.status.reason
  return row
}

export function volumeRow(claim: PersistentVolumeClaim): VolumeInfo {
  return {
    name: claim.metadata.name,
    phase: claim.status.phase,
    capacity: claim.status.capacity?.storage ?? '',
    storageClass: claim.spec.storageClassName ?? '',
  }
}

export function jobRow(job: Job): JobInfo {
  return {
    name: job.metadata.name,
    active: job.status.active ?? 0,
    succeeded: job.status.succeeded ?? 0,
    failed: job.status.failed ?? 0,
    started: job.status.startTime,
    completed: job.status.completionTime,
  }
}

// eventRows are the newest events first, like the old API sorted them.
export function eventRows(list: List<K8sEvent>): EventInfo[] {
  const rows = list.items.map((e) => ({
    type: e.type,
    reason: e.reason,
    message: e.message,
    count: e.count || 1,
    last: e.lastTimestamp || e.eventTime || '',
  }))
  rows.sort((a, b) => (a.last < b.last ? 1 : -1))
  return rows
}

// fetched reads what fn lists and maps into rows, with the error a failed
// read shows in the section's place.
export async function fetched<T, R>(fn: () => Promise<List<T>>, rows: (list: List<T>) => R[]): Promise<Part<R>> {
  try {
    const list = await fn()
    return { items: rows(list) }
  } catch (e) {
    return { items: [], error: errorText(e) }
  }
}
