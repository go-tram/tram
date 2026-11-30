import { api } from './api'
import type { Condition, Engine, Stream } from './types'

export async function listEngines(namespace: string) {
  return (await api.get<{ items: Engine[] }>(`/api/engines?namespace=${encodeURIComponent(namespace)}`)).items
}

export async function listStreams(namespace: string) {
  return (await api.get<{ items: Stream[] }>(`/api/streams?namespace=${encodeURIComponent(namespace)}`)).items
}

// streamProblems names what keeps a Stream from running.
export function streamProblems(s: Stream): string[] {
  const out: string[] = []
  if (s.spec.suspended) return out
  if (!s.spec.engineRefs?.length) out.push('names no Engine')
  else if (s.status && !s.status.mounted) out.push('not mounted')
  for (const e of s.status?.engines ?? []) {
    for (const c of e.conditions ?? []) if (c.status !== 'True') out.push(`${e.name}: ${c.type} ${c.reason ?? c.status}`)
  }
  return out
}

export function engineProblems(e: Engine): string[] {
  const out: string[] = []
  const want = e.spec.replicas ?? 1
  const ready = e.status?.readyReplicas ?? 0
  if (ready < Math.min(want, e.status?.replicas ?? want)) out.push(`${ready}/${want} ready`)
  for (const c of e.status?.conditions ?? []) if (badCondition(c)) out.push(`${c.type} ${c.reason ?? c.status}`)
  if (e.status?.drainingVolumes) out.push(`${e.status.drainingVolumes} volumes draining`)
  return out
}

// progressConditions are True while something is under way, e.g. the
// migration of an Engine's workload; False is their normal state.
export const progressConditions = ['Migrating', 'Draining']

// badCondition: Reconciled and Ready should be True; a progress condition
// that is True is reported too.
function badCondition(c: Condition) {
  return progressConditions.includes(c.type) ? c.status === 'True' : c.status !== 'True'
}
