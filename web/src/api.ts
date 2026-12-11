// The client of the dispatcher's API. Changes carry the CSRF header the server
// requires; a 401 sends the browser to the sign-in.

export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
    public reason?: string,
    public causes?: string[],
  ) {
    super(message)
  }
  get conflict() {
    return this.status === 409
  }
  get forbidden() {
    return this.status === 403
  }
}

function signIn(): never {
  const here = location.pathname + location.search
  // oauth2-proxy in front signs the user in and returns here (ADR 0022).
  location.href = '/oauth2/start?rd=' + encodeURIComponent(here)
  throw new ApiError(401, 'not signed in')
}

async function request<T>(method: string, path: string, body?: unknown, contentType = 'application/json'): Promise<T> {
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (method !== 'GET') headers['X-Tram-Ui'] = '1'
  if (body !== undefined) headers['Content-Type'] = contentType
  const resp = await fetch(path, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    credentials: 'same-origin',
  })
  if (resp.status === 401) signIn()
  if (resp.status === 204) return undefined as T
  const text = await resp.text()
  let data: any
  try {
    data = text ? JSON.parse(text) : undefined
  } catch {
    data = { error: text }
  }
  if (!resp.ok) {
    // The proxy passes the API server's Status through; the dispatcher's own
    // endpoints answer with { error, reason, causes }.
    const causes = (data?.causes ?? data?.details?.causes)?.map((c: unknown) =>
      typeof c === 'string' ? c : `${(c as { field: string }).field}: ${(c as { message: string }).message}`)
    throw new ApiError(resp.status, data?.message ?? data?.error ?? resp.statusText, data?.reason, causes)
  }
  return data as T
}

export const api = {
  get: <T>(path: string) => request<T>('GET', path),
  post: <T>(path: string, body: unknown) => request<T>('POST', path, body),
  put: <T>(path: string, body: unknown) => request<T>('PUT', path, body),
  patch: <T>(path: string, body: unknown) => request<T>('PATCH', path, body, 'application/merge-patch+json'),
  del: (path: string) => request<void>('DELETE', path),
}

export type Kind = 'depots' | 'lines'

export function resourcePath(kind: Kind, namespace: string, name?: string) {
  const base = `/api/namespaces/${encodeURIComponent(namespace)}/${kind}`
  return name ? `${base}/${encodeURIComponent(name)}` : base
}

export function errorText(e: unknown): string {
  if (e instanceof ApiError) {
    return e.causes?.length ? `${e.message}\n${e.causes.join('\n')}` : e.message
  }
  return e instanceof Error ? e.message : String(e)
}
