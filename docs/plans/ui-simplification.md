# Manager UI simplification

The manager web UI works, but too much of it is self-built. This plan replaces
hand-rolled code with maintained libraries and Kubernetes features, phase by
phase. After each phase, this file records what changed and what is next.

## Phases

1. **Frontend foundation.** TanStack Query for caching, polling and
   loading/error state; VueUse where it fits; TypeScript types generated from
   the CRDs; the stream graph on Vue Flow.
2. **Kubernetes API proxy.** An impersonating, allowlisted proxy to the
   Kubernetes API, including watch, replaces the CRUD and detail endpoints of
   the UI's own API. Needs an ADR and allowlist tests first.
3. **Authentication via oauth2-proxy.** A sidecar with `--ui-auth=proxy`, the
   UI on loopback only, replaces the UI's own OIDC code. Needs an ADR first;
   deprecates `--ui-auth=oidc`.
4. **Tap and metrics through the API server.** The `pods/proxy` subresource
   replaces port-forward and the SSE endpoints; spike first, the fallback is
   keeping what exists.
5. **JSON Schema per component.** Generated from the Go specs with
   invopop/jsonschema, validated by codemirror-json-schema, replaces the
   Markdown table parser of `internal/componentdoc`.

## Phase 1 (done)

The UI's reads are TanStack Query queries in `web/src/queries.ts`: caching,
polling and invalidation after a change live there, the views no longer poll
or track loading and error state themselves. `web/scripts/crd-types.mjs`
generates `web/src/gen/crds.ts` from the CRDs controller-gen writes; it is
committed, `task generate` regenerates it and the CI fails when it is stale.
The stream graph is Vue Flow (`web/src/flow/`), laid out with dagre, replacing
the self-built builder graph. VueUse is used where it fits.

Kept as-is on purpose: the draft in `web/src/builder.ts` uses localStorage
directly because it is saved, loaded and cleared at explicit moments, and the
tap of `web/src/components/TapView.vue` needs named events and to suppress
EventSource's reconnects; `useEventSource` supports neither. Phase 4 reworks
the tap's transport anyway.

## Phase 2 (done)

The UI's API became a proxy, decided in
[ADR 0021](../adr/0021-ui-proxies-the-kubernetes-api.md): an allowlisted,
impersonating pass-through to the Kubernetes API. The manager no longer
decodes resources; the API server's status and answer are the UI's. The
allowlist is the route table of `internal/adapters/k8scrd/internal/ui/proxy.go`
plus a verb check per entry, tested against a fake API server, and the
envtest tests prove impersonation, RBAC refusal, conflict detection and
strict field validation through it. `resources.go` is gone, the
`storageClasses` handler with it, and the detail views compose their reads
in the frontend: `web/src/k8s.ts` derives the pod, volume, job and event
rows the Go handlers used to build, `web/src/queries.ts` fetches the
sections as their own queries. The engines and streams lists follow the
cluster through watch streams (`web/src/watch.ts`), with an interval
fallback for users whom RBAC lets list but not watch; the detail views and
their sections still poll. The chart's UI role and the permission table in
the operator documentation carry the new reads.

## Phase 3 (done)

Decided in [ADR 0022](../adr/0022-oauth2-proxy-signs-in-to-the-ui.md): an
oauth2-proxy signs users in, the manager no longer does.

- **Manager:** `--ui-auth=proxy` is the default. The identity of a request
  is `X-Forwarded-User` and `X-Forwarded-Groups`
  (`internal/adapters/k8scrd/internal/ui/auth.go`). Groups are read from
  every header line, comma-separated or not. `proxy` and `none` both need a
  loopback `--ui-address`; that restriction is the security model.
  `--ui-auth=oidc` fails with a hint to `proxy` (`ErrAuthGone`).
  `session.go`, the OIDC flow, the `--ui-oidc-*` and `--ui-session-*` flags
  and `go-oidc` are gone. The CSRF header check stays: oauth2-proxy's
  session is a cookie as well.
- **Chart:**
  - `ui.auth: proxy` runs `quay.io/oauth2-proxy/oauth2-proxy:v7.15.6` (MIT)
    as a sidecar named `oauth2-proxy`, with port `ui`, the one the Service
    targets.
  - It is configured by an alpha-config ConfigMap
    (`<fullname>-oauth2-proxy`), built from the unchanged `ui.oidc` values.
    The claims and prefixes go into `injectRequestHeaders`, replacing the
    manager's former prefix flags. The upstream is
    `http://127.0.0.1:<ui.port>` with `flushInterval: 100ms`, for the tap
    and the watches.
  - The Secret now holds `client-secret` and `cookie-secret`; the cookie
    secret is generated and kept across upgrades.
  - `ui.auth: oidc` is accepted as the old name of `proxy`
    (`tram.uiAuth` helper); anything else fails the render.
  - New values are under `ui.oauth2Proxy` (image, port, cookieRefresh,
    emailDomains, trustedProxyIPs, extraArgs, resources).
- **Frontend:** a 401 sends the browser to `/oauth2/start?rd=<path>`;
  *Sign out* goes to `/oauth2/sign_out?rd=/`. `Session.auth` is
  `'proxy' | 'none'`.
- **Docs:** the operator README ("Signing In"), the chart README (Web UI
  and values), ADR 0020 (sign-in superseded), the ADR index and the docs
  navigation. The CLI reference is regenerated.

**Verified:**
- unit tests and envtest (impersonation, RBAC, conflicts) with the header
  identity;
- `golangci-lint`, `task chart:lint` with kubeconform for proxy, oidc and
  none, and the UI build;
- a real oauth2-proxy v7.15.6 accepts the chart-rendered alpha config and
  redirects an unsigned page straight to the provider with the right client,
  callback and scopes.

**Not verified, do before release:**
- A full sign-in against a real IdP, e.g. Dex or Keycloak in kind:
  - the headers arrive with the prefixes;
  - groups with several values arrive;
  - watches and the tap stream through the sidecar.
- That oauth2-proxy strips a client-sent `X-Forwarded-Groups` when the
  token has no groups claim. Its default `preserveRequestValue: false`
  should do this; the tests here cannot sign in, so this needs a real
  sign-in.

**Commit:** suggested `feat(manager)!: sign users in to the UI through an
oauth2-proxy sidecar` (breaking: the `--ui-oidc-*` and `--ui-session-*`
flags are gone). `task ci:chart` refuses uncommitted changes under
`charts/` and `internal/adapters/k8scrd`, so it passes only after the
commit.

## Phase 4 (dropped)

Tap and metrics stay on port forwards (`tap.go`, `metrics.go`). The spike was
settled by the code, without a cluster:

- **Tap:** the Engines' pods start the admin API, which serves the tap, on
  `127.0.0.1` (`internal/adapters/k8scrd/internal/engines/resources.go`). That
  is deliberate: TRAM has no authentication
  ([ADR 0009](../adr/0009-no-authentication-in-tram.md)), and whoever reaches
  the admin endpoint reads the data of every stream
  ([ADR 0019](../adr/0019-tap-running-streams.md)). The API server's pod
  proxy reaches the pod IP, never its loopback. Using it would mean opening
  the admin API to every pod in the cluster: a security regression, not a
  simplification. Port forwards reach the loopback through the kubelet,
  which is why the UI uses them.
- **Metrics:** they could use the pod proxy, as the HTTP port listens on
  `0.0.0.0`. But the tap keeps needing `pods/portforward`, so users would
  need `pods/proxy` as well. That is a broader permission: it reaches every
  HTTP port of the pods, including the OTLP ingestion. All that to remove
  about 200 lines. Not worth it.

Revisit only if the admin API gets authentication of its own.

## Phase 5 (done)

Decided in [ADR 0023](../adr/0023-component-reference-from-go.md): the Go
specs are the source of the component reference.

- **`internal/catalog`** registers every component and driver with the
  struct its options parse into; the doc comment of a field is its
  description, the `json` tag its name, the `validate` tags its
  required-ness and limits, and a `default` tag its default.
- **`go generate ./internal/catalog`** writes
  `internal/catalog/reference.json`, which the binary embeds and serves in
  the component catalog, and rewrites the field tables of COMPONENTS.md
  between `<!-- reference -->` markers; a test fails when either is stale.
- **The UI completes and validates with the schemas**: the catalog carries
  a JSON Schema per component; `web/src/schema.ts` wraps every value so a
  `valueFrom` reference is accepted next to it, and the YAML editors and
  the stream builder pass the result to codemirror-json-schema.
- **`internal/componentdoc` is gone**, with the Markdown table parser and
  the hand-maintained field tables; what a component is for, its behavior,
  examples and performance stay hand-written.

## Next

The plan is complete. What remains before a release of these phases:

- A full sign-in against a real IdP (Dex or Keycloak in kind): the identity
  headers arrive with the prefixes, groups with several values arrive, and
  watches and the tap stream through the sidecar.
- That oauth2-proxy strips a client-sent `X-Forwarded-Groups` when the
  token has no groups claim (`preserveRequestValue: false`).
- The AMQP broker tests fail on the local podman machine (the Artemis
  container vanishes on start), which is environmental: they pass in CI.
