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

## Next

Phase 3, the oauth2-proxy sidecar: an ADR first, then the sidecar with
`--ui-auth=proxy` and the UI on loopback, replacing `auth.go`, `session.go`
and go-oidc, and deprecating `--ui-auth=oidc`.
