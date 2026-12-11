import type { Condition, Depot, Line } from './types'

// lineProblems names what keeps a Line from running.
export function lineProblems(s: Line): string[] {
  const out: string[] = []
  if (s.spec.suspended) return out
  if (!s.spec.depotRefs?.length) out.push('names no Depot')
  else if (s.status && !s.status.mounted) out.push('not mounted')
  for (const e of s.status?.depots ?? []) {
    for (const c of e.conditions ?? []) if (c.status !== 'True') out.push(`${e.name}: ${c.type} ${c.reason ?? c.status}`)
  }
  return out
}

export function depotProblems(e: Depot): string[] {
  const out: string[] = []
  const want = e.spec.replicas ?? 1
  const ready = e.status?.readyReplicas ?? 0
  if (ready < Math.min(want, e.status?.replicas ?? want)) out.push(`${ready}/${want} ready`)
  for (const c of e.status?.conditions ?? []) if (badCondition(c)) out.push(`${c.type} ${c.reason ?? c.status}`)
  if (e.status?.drainingVolumes) out.push(`${e.status.drainingVolumes} volumes draining`)
  return out
}

// progressConditions are True while something is under way, e.g. the
// migration of a Depot's workload; False is their normal state.
export const progressConditions = ['Migrating', 'Draining']

// badCondition: Reconciled and Ready should be True; a progress condition
// that is True is reported too.
function badCondition(c: Condition) {
  return progressConditions.includes(c.type) ? c.status === 'True' : c.status !== 'True'
}
