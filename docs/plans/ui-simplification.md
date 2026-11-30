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

## Next

Phase 2, the Kubernetes API proxy, is decided in
[ADR 0021](../adr/0021-ui-proxies-the-kubernetes-api.md): an allowlisted,
impersonating proxy that passes watch streams through, with the detail views
composing their reads in the frontend. Next is its implementation: the proxy
handler, the allowlist tests, then the switch of `web/src/queries.ts`, then
the removal of the replaced handlers in `resources.go`.
