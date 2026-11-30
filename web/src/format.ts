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

// rate shows a rate per second compactly: 0, 0.4, 12, 1.2k, 3.4M.
export function rate(perSecond: number): string {
  if (perSecond === 0) return '0'
  if (perSecond < 10) return perSecond.toFixed(1).replace(/\.0$/, '')
  if (perSecond < 1000) return Math.round(perSecond).toString()
  if (perSecond < 1e6) return (perSecond / 1e3).toFixed(1).replace(/\.0$/, '') + 'k'
  return (perSecond / 1e6).toFixed(1).replace(/\.0$/, '') + 'M'
}
