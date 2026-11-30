export function age(ts?: string): string {
  if (!ts) return '–'
  const seconds = Math.max(0, (Date.now() - new Date(ts).getTime()) / 1000)
  if (seconds < 60) return `${Math.floor(seconds)}s`
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m`
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h`
  return `${Math.floor(seconds / 86400)}d`
}

export function time(ts?: string): string {
  return ts ? new Date(ts).toLocaleString() : '–'
}
