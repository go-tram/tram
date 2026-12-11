# Kubernetes Operator - AI Agent Guide

This adapter embeds a controller-runtime operator into Tram. It was scaffolded with Kubebuilder, but it is not a standalone Kubebuilder project: there is no `Makefile`, no `PROJECT` file, no `cmd/main.go` and no separate deployment. The operator starts inside `tram server --enable-k8s-operator` and passes `Line` resources to the core through `ports.Core`. The repository-wide rules in the root `AGENTS.md` apply as well.

## Project Structure

```
operator.go                                Creates and runs the controller dispatcher inside Tram; limits its cache to the selected namespaces and labels
dispatcher.go                                 Creates and runs the controller dispatcher of `tram dispatch` (leader election, runs no lines); adds the web UI with --ui-address
ui.go                                      Aliases of the UI's types for cmd/tram, which cannot import internal/ui
internal/ui/                               The web UI: OIDC sign-in, impersonated clients, HTTP API, tap as server-sent events, embedded frontend (dist/, gitignored)
podforward/                                Port forwards to pods through the API server, shared by the CLI's and the UI's tap
api/v1/groupversion_info.go                API group io.tram.core/v1
api/v1/line_types.go                     Line schema (+kubebuilder markers)
api/v1/zz_generated.deepcopy.go            Generated (DO NOT EDIT)
api/v1/depot_labels.go                    depot.tram.io/<name> labels derived from spec.depotRefs
api/v1alpha1/                              API group io.tram.core/v1alpha1: Depot schema (+kubebuilder markers)
internal/controller/line_controller.go   Reconciliation logic and RBAC markers
internal/controller/secrets.go             Resolves secret references in component specs
internal/depots/                          Controllers of `tram dispatch`: Depots as Deployments or, with storage, StatefulSets; drain Jobs for volumes without an instance; finalizers that keep buffered events until they are drained or expired; depot labels and status.depots of Lines
hack/boilerplate.go.txt                    Header for generated files
```

The generated CRDs and roles live in `manifests/` at the repository root (`crds/`, and `tram-dispatcher/rbac/depot/` and `tram-dispatcher/rbac/dispatcher/`), with kustomizations, and the same files in the Helm chart `charts/tram` (`crds/` and `templates/tram-dispatcher/rbac/`). Example resources live in `examples/k8s/`.

## Critical Rules

### Never Edit Generated Files

`api/v1/zz_generated.deepcopy.go` and the CRDs and roles in `manifests/crds/` and `manifests/tram-dispatcher/rbac/` are produced by controller-gen v0.22.0 from the `//go:generate` directives in `operator.go`, which write the CRDs and roles a second time into the chart's `charts/tram/crds/` and `charts/tram/templates/tram-dispatcher/rbac/`. After editing `*_types.go` or any marker, regenerate them:

```sh
go generate ./internal/adapters/k8scrd/...
```

Do not use `make manifests`, `make generate` or the `kubebuilder` CLI; they are not set up in this repository.

### Keep the Operator a Driver of the Core

- The reconciler only translates `Line` resources into `domain.LineSpec` and calls `ports.Core`. Building, running and stopping lines is the core's job
- Core line names are `<namespace>.<name>` (see `LineName`). Namespaces cannot contain dots, so this stays unambiguous
- Component specs are `*runtime.RawExtension` and are passed on unchanged as `map[string]any`, the same way the API and the file sync do

## Reconciliation Rules

- **Idempotent:** reconciling the same resource again must not restart its line. Compare the desired spec with `Core.GetLine` and only call `UpsertLine` when they differ, because an upsert restarts the line. A line that refers to secrets or config maps is always passed on with `UpsertResolvedLine`: the core compares the resolved values too and keeps the line if nothing changed
- **References (secrets, config maps):** resolve references only here, never in the core, so lines from the API cannot read secrets or config maps. Pass the resolved spec only as the second argument of `UpsertResolvedLine`; everything the core shows, including the file sync, gets the spec with the references. Read values through the API reader (`References`), not the cache; only the metadata of secrets and config maps is watched. Never write a resolved value back to a Kubernetes object: merged config map tables may exceed the size limit of one
- **Trigger on spec changes only:** the controller uses `GenerationChangedPredicate`, so status writes and resyncs do not reconcile. Keep it that way
- **Status:** only write it when it changes (`setMounted`)
- **Deletion:** when the resource is gone, delete the line and treat `domain.ErrLineNotFound` as success
- **Selection:** `--watch-namespace` and `--depot` only limit the dispatcher's cache (`cacheOptions`). Read `Line` resources through the dispatcher's client, never an uncached reader, so a resource that leaves the selection is reconciled as deleted
- **Permanent errors:** wrap errors that retrying cannot fix with `reconcile.TerminalError`; other errors are retried with backoff
- **RBAC:** declare permissions with `+kubebuilder:rbac` markers on the reconciler and regenerate
- **Dispatcher RBAC:** markers in `internal/controller/` end up in the role of Tram instances, markers in `internal/depots/` in the role of `tram dispatch` (`manifests/tram-dispatcher/rbac/dispatcher/role.yaml`); keep them apart
- **Depot labels:** only `tram dispatch` writes labels with the prefix `depot.tram.io/`, derived from `spec.depotRefs` with `tramv1.WithDepotLabels`. Tram instances only select them (`--depot`) and never write labels. The labels are just an index for the cache: the instances' reconciler checks `spec.depotRefs` (`Line.RefersToDepot`) before running a Line, so never rely on the label alone
- **Status ownership:** Tram instances write `Line.status.mounted`; `tram dispatch` writes `Line.status.depots` and the whole `Depot.status`
- **Depot resources:** apply them server-side with `client.Apply` and field owner `depots.FieldOwner`, built as apply configurations in `internal/depots/resources.go`. Every generated resource carries `depots.ManagedByLabel`, since the dispatcher's cache only holds resources with it
- **Buffered events:** never delete a volume claim of a Depot unless its drain Job completed, the drain deadline (largest buffer `max_age` + 1h) passed, or the discard annotation is set. Every claim either belongs to a running instance or has a drain Job (`DepotReconciler.drain`); keep that rule level-based
- **Replicas and autoscaling:** never drop `spec.replicas` from the Deployment's apply while the dispatcher owns it alone; `DepotReconciler.replicas` hands it over to a second field dispatcher first, or the API server resets it to 1

## API Design

Markers for `api/v1/*_types.go`:

```go
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced

// On fields:
// +kubebuilder:validation:Required
// +kubebuilder:validation:Minimum=1
// +kubebuilder:pruning:PreserveUnknownFields
```

- Follow the [Kubernetes API conventions](https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md): `spec`, `status`, `metadata`
- Prefer `metav1.Condition` for new status fields

## Web UI Rules

- **Changes only through the resources**: the UI writes `Depot` and `Line` resources, never the instances' API (`PutLine`); the operator would undo it. Updates carry the `resourceVersion` and use strict field validation
- **Always as the user**: every Kubernetes request goes through the clients of `kubeFactory.forIdentity`, which impersonate the signed-in user; never use the dispatcher's client for a user's request. Only `--ui-auth=none` uses the dispatcher's credentials, on loopback
- **Knows no components**: validation, tests, line files and the component catalog come in as `ui.Checks` from `cmd/tram`; do not import sources, stages, sinks or `configsync` into `internal/ui`
- **Frontend**: lives in `web/` (Vue, Naive UI, CodeMirror) and builds into `internal/ui/dist/` with `task ui:build`; the TRAM colors are in `web/src/theme.ts`, taken from `docs/content/stylesheets/extra.css`
- **Chart**: the UI's roles are hand-written in `charts/tram/templates/tram-dispatcher/ui.yaml`, not generated from markers: `impersonate` with OIDC, the users' permissions with `none`. A new request of the UI needs a permission there for `none` and a line in the README's table of user permissions

## Logging

Use the controller-runtime logger from the context, which Tram routes to `slog`:

```go
log := logf.FromContext(ctx)
log.Info("Upserted Line into core", "line", name)
log.Error(err, "Failed to update status", "line", name)
```

Follow the [Kubernetes logging message style](https://github.com/kubernetes/community/blob/master/contributors/devel/sig-instrumentation/logging.md#message-style-guidelines): start with a capital letter, no trailing period, past tense, name the object type (`"Deleted Line"`), balanced key-value pairs.

## Testing

Unit tests use the fake client from `sigs.k8s.io/controller-runtime/pkg/client/fake` with `WithStatusSubresource`, and a fake `ports.Core`; see `internal/controller/line_controller_test.go`.

`operator_envtest_test.go` runs the whole operator against a real API server from envtest, connected through a kubeconfig file like `--kubeconfig`. Use it for behavior the fake client does not have: cache selection, watch events and RBAC. Each test starts its own API server, so tests stay parallel and do not need globals. Run them with `task test:envtest`; without `KUBEBUILDER_ASSETS` they are skipped. Several operators in one test binary need `WithoutNameValidation`, since controller-runtime requires unique controller names per process.
