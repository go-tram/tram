# Kubernetes Operator

Lets TRAM run streams described by `Stream` custom resources (`io.tram.core/v1`). The operator is part of the TRAM binary and starts together with the server; it is not deployed separately.

## Running

1. Install the custom resource definition:

   ```sh
   kubectl apply -f manifests/crds/io.tram.core_streams.yaml
   ```

2. Start TRAM with the operator enabled:

   ```sh
   ./tram server --enable-k8s-operator
   ```

   TRAM connects with the in-cluster configuration when it runs in a pod, otherwise with the `KUBECONFIG` environment variable or `~/.kube/config`. `--kubeconfig <file>` selects a specific file.

3. Create a `Stream`, e.g. the example in `examples/k8s/`:

   ```sh
   kubectl apply -f examples/k8s/examples/otlp_basic.yaml
   ```

When TRAM runs in a cluster, its service account needs the permissions in [`manifests/tram-manager/rbac/engine/role.yaml`](../../../manifests/tram-manager/rbac/engine/role.yaml) (a `ClusterRole` named `manager-role`), bound with a `ClusterRoleBinding`. With `--watch-namespace`, a `RoleBinding` to that `ClusterRole` in each watched namespace is enough. The role includes reading `Secret` and `ConfigMap` resources, for [references to secrets](#secrets) and [config maps](#config-maps).

## Selecting Streams

By default every TRAM instance with the operator enabled runs every `Stream` resource in the cluster. Two flags limit an instance to some of them; when both are set, a resource has to match both:

| Flag | Description |
|------|-------------|
| `--watch-namespace` | Comma-separated namespaces whose `Stream` resources the instance runs, e.g. `tram-validation,tram-bridge` |
| `--engine` | [Engine](#engines) whose `Stream` resources the instance runs: those whose `spec.engineRefs` name it. `tram manager` sets it on the instances of each Engine |

- A resource that no instance selects runs nowhere, and its `status.mounted` is not set
- With `--engine`, the instance watches only the resources labeled `engine.tram.io/<engine>`, which `tram manager` derives from `spec.engineRefs`, and runs only those whose `spec.engineRefs` still name the engine. Removing the reference stops the stream on the engine's instances; adding it starts the stream
- `--engine` only assigns streams to instances, it is no access control. Anyone who can create a `Stream` in a watched namespace can name any engine. Use `--watch-namespace` and RBAC to restrict who can run streams on an instance

## Engines

An `Engine` (`io.tram.core/v1alpha1`) is a group of TRAM instances that `tram manager` runs as a Deployment, or as a StatefulSet if it has [storage for buffers](#storage-for-buffers). A `Stream` names the engines that run it in `spec.engineRefs`, and every instance of each of them runs it:

```yaml
apiVersion: io.tram.core/v1alpha1
kind: Engine
metadata:
  name: telemetry-hub-mapper
  namespace: tram-nats-13
spec:
  replicas: 3                       # used while autoscaling is disabled
  image: registry.example.com/tram:1.14.0   # optional, defaults to the manager's --engine-image
  imagePullPolicy: IfNotPresent
  resources:
    requests: { cpu: "4", memory: 8Gi }
    limits: { memory: 12Gi }        # sets GOMEMLIMIT to 90% of it
  autoscaling:                      # optional
    enabled: true                   # default false
    minReplicas: 3                  # required while enabled
    maxReplicas: 24                 # required while enabled, >= minReplicas
    targetCPUUtilizationPercentage: 70   # default 80
  disruptionBudget:                 # optional, one of minAvailable and maxUnavailable
    maxUnavailable: 1
  ports:                            # ports the HTTP sources of its Streams may listen on
    - name: otlp-http
      port: 4318
  service:
    type: ClusterIP                 # default
  runtime:                          # maps to flags of tram server
    logLevel: info                  # --log-level, default info
    api:
      httpPort: 8080                # --http-endpoint, also serves /metrics; default 8080
      grpcPort: 50051               # --grpc-endpoint; default 50051
      adminPort: 50052              # --admin-endpoint on the pod's localhost, e.g. for tram tap; default 50052
    pprof:                          # optional, --pprof-endpoint on the pod's localhost
      port: 6060
  podTemplate:                      # pod-level settings only
    metadata:
      labels: { team: telemetry }
      annotations: { prometheus.io/scrape: "true", prometheus.io/port: "8080" }
    spec:
      terminationGracePeriodSeconds: 30 # TRAM needs up to 25s to stop its streams; see Shutdown
      priorityClassName: telemetry-high
      nodeSelector: { node-pool: telemetry }
      tolerations: [...]
      affinity: {...}
      topologySpreadConstraints: [...]
      securityContext: {...}
      imagePullSecrets: [...]
  storage:                          # optional, see Storage for buffers
    size: 20Gi                      # cannot be changed
    storageClassName: fast-ssd      # optional, cannot be changed
    mountPath: /var/lib/tram        # default
    drainResources:                 # default: requests 50m CPU, 128Mi; the instances' limits
      requests: { cpu: 50m, memory: 128Mi }
```

```yaml
apiVersion: io.tram.core/v1
kind: Stream
metadata:
  name: resource-to-router-audit
  namespace: tram-nats-13
spec:
  engineRefs:
    - name: telemetry-hub-mapper
  source: ...
```

With a memory limit in `resources.limits.memory`, or in `storage.drainResources` for the drain Jobs, the manager sets `GOMEMLIMIT` of the `tram` container to 90% of it. The Go runtime then collects garbage harder as it nears the limit, instead of the container being killed for running out of memory; the remaining 10% are for memory the runtime does not count, e.g. of SQLite. Adding or changing the limit rolls the instances out, as any change of the pod template does.

The `tram` container of the instances, and of the drain Jobs, runs as non-root with a read-only root file system, without privilege escalation or capabilities, and with the `RuntimeDefault` seccomp profile; these settings cannot be changed. Temporary files, e.g. those of SQLite, go to an empty directory mounted at `/tmp`. `podTemplate.spec.securityContext` sets the pod-level context, e.g. another `fsGroup`.

The Helm chart [`charts/tram`](../../../charts/tram/) or the kustomization in [`manifests/`](../../../manifests/) deploys the manager with the CRDs and roles, and `examples/k8s/examples/` holds an Engine and Streams that run on it.

What the manager creates for an Engine, and how its instances find their Streams:

```mermaid
flowchart LR
    manager["tram manager"]
    subgraph ns["Engine's namespace"]
        engine[/"Engine blue-line"/]
        stream[/"Stream<br/>spec.engineRefs: blue-line"/]
        refs[/"Secrets and ConfigMaps<br/>the Stream refers to"/]
        workload["Deployment,<br/>or StatefulSet with storage"]
        others["Service, ServiceAccount, RoleBinding,<br/>PodDisruptionBudget, HorizontalPodAutoscaler"]
        instances["TRAM instances<br/>tram server<br/>--engine blue-line"]
    end
    manager -- watches --> engine
    manager -- creates --> workload
    manager -- creates --> others
    manager -- "labels engine.tram.io/blue-line" --> stream
    workload -- runs --> instances
    instances -- "watch Streams labeled for blue-line, run them" --> stream
    instances -. read .-> refs
```

### The Manager

`tram manager` runs no streams. It runs one Deployment or StatefulSet per `Engine`, and it labels every `Stream` `engine.tram.io/<name>` (with an empty value) for each engine its `spec.engineRefs` name; the instances of an engine select the key, e.g. `kubectl get streams -l engine.tram.io/engine-1`. Run it once per cluster, or as several replicas, of which one at a time works:

```sh
./tram manager --engine-image registry.example.com/tram:1.14.0
```

With `--ui-address`, every replica of the manager also serves a [web UI](#the-web-ui) for Engines and Streams.

### RBAC

| Role | File | Bound to |
|------|------|----------|
| `tram-manager` | `manifests/tram-manager/rbac/manager/role.yaml` | The manager's service account, with a `ClusterRoleBinding` (a `RoleBinding` per namespace with `--watch-namespace`). Engines, Streams, the generated resources including StatefulSets, drain Jobs and volume claims, reading pods, leader election, and `bind` on `manager-role` |
| `manager-role` | `manifests/tram-manager/rbac/engine/role.yaml` | Each Engine's service account, by the manager, in the Engine's namespace |

Both `ClusterRole`s have to exist. With another `--engine-cluster-role`, grant the manager `bind` on that role instead.

The [web UI](#the-web-ui) needs more: with OIDC, the manager impersonates the signed-in users, so it needs `impersonate` on `users` and `groups`, cluster-wide; without sign-in, it acts as itself and needs what a user of the UI needs. The Helm chart creates these roles with `ui.enabled`.

### Storage for buffers

The [buffer sink and source](../../../COMPONENTS.md#buffers) keep their queues on the instance's disk. With `spec.storage`, the manager runs the Engine as a StatefulSet in which every instance has a volume of its own (`ReadWriteOnce`, claim `data-tram-engine-<engine>-<ordinal>`) mounted as its data directory. Without it, the Engine runs as a Deployment, and Streams with a buffer sink or source do not run on it. Every such Stream reports per Engine in `status.engines[].conditions` whether it can: `StorageAvailable` is `True`, or `False` with reason `EngineHasNoStorage`, or `StorageMigrating` while the instances move to a StatefulSet.

**Rule: buffered events are never discarded before their `max_age` because of a change in Kubernetes.** The manager keeps every volume either with a running instance or with a drain Job, and deletes a volume only when its drain Job finished, or once everything on it has expired.

The life of a volume:

```mermaid
stateDiagram-v2
    direction LR
    state "Used by its instance" as used
    state "Drained by a Job" as draining
    state "Kept, drain failed" as failed
    [*] --> used: instance starts
    used --> draining: instance goes, by scale-down, removed storage or a deleted Engine
    draining --> used: scale-up stops the Job
    draining --> failed: Job fails after its retries
    failed --> draining: Job deleted by hand
    draining --> [*]: queues empty or expired, VolumeDrained
    draining --> [*]: Job older than largest max_age plus 1h, VolumeExpired
    used --> [*]: instance goes while the Engine has the discard annotation, VolumeDiscarded
    draining --> [*]: discard annotation set, VolumeDiscarded
```

| What happens | What the manager does |
|---|---|
| `storage` is added | Starts a StatefulSet with as many instances as the Deployment, next to it; both serve meanwhile. Once the StatefulSet is ready, the Service selects only its instances (label `tram.io/storage: "true"`), then the Deployment is deleted, so no request reaches an instance without storage. `Migrating` is `True` meanwhile |
| `storage` is removed | Waits while Streams still write to buffers on the Engine, i.e. have a buffer sink and are not suspended: `Reconciled` is `False` with reason `StorageInUse`, naming them. Once none writes any more, starts a Deployment, and when it is ready, deletes the StatefulSet; its volumes stay and are drained through the reading Streams, see [Removing storage](#removing-storage) |
| Scaling down, also by the autoscaler | The volume of an instance that goes stays and is drained |
| Scaling up while a volume is drained | Stops the drain Job; the instance continues with its volume |
| The Engine is deleted | Keeps it (finalizer `tram.io/drain-buffers`) until all its volumes are drained, after stopping its instances |

A **drain Job** (`tram-drain-<random>`, labels `tram.io/drain=<engine>` and `tram.io/ordinal=<n>`) runs `tram drain` with the volume mounted: it loads the Engine's Streams and runs only those that read from a buffer, also suspended ones, and treats all others as suspended, so nothing writes to the volume any more. It ends once every queue is empty or holds only expired events, also queues no Stream reads any more, so it takes at most about the largest `max_age` after the instance stopped. Its pod is not selected by the Engine's Service or disruption budget and uses `storage.drainResources`. When it is done, the volume is deleted, and the Job stays for an hour, so its logs show what it delivered (`kubectl logs -l tram.io/drain=<engine>`). Its finished pod still uses the volume, so the claim stays `Terminating` until the Job goes; if an instance needs a volume of the same name before, because storage was added back or the Engine scaled up, the manager deletes the Job, and with it its logs, right away. If a drain Job fails after its retries, the volume is kept and the Engine's `Draining` condition says so; delete the Job to try again. If a drain Job never finishes, e.g. because its volume cannot be attached, the volume is deleted once the Job is older than the largest `max_age` of the Engine's buffer sinks (at least 24 hours) plus one hour, since everything on it has expired by then.

Deleting or suspending a Stream discards nothing: what its buffer sink wrote waits in the queue until a reading Stream delivers it or it expires, like messages of a broker without a consumer.

#### Removing storage

Removing storage ends the buffers on the Engine, so the manager asks the Streams' authors to stop writing first, and delivers what the volumes still hold through the reading Streams:

1. Suspend the Streams that write to buffers (`spec.suspended: true`), or remove their buffer sinks. Their sources stop, so their clients can no longer send to them. Keep the Streams that read from the buffers
2. Remove `spec.storage` from the Engine. The manager starts a Deployment; once it is ready, it deletes the StatefulSet
3. A drain Job per volume runs the reading Streams against it and delivers through their sinks. A volume is deleted once its queues are empty, or their events expired because the destination stayed down
4. Delete the reading Streams, or keep them for when the Engine gets storage again

On instances without storage, Streams with a buffer sink or source do not run: they are not mounted (`status.mounted` is `false`), and report `StorageAvailable=False` per Engine.

The manager records events on the Engine (`kubectl describe engine <name>`): `VolumeDraining` when a drain Job starts, `VolumeDrained` when it is done, `VolumeExpired` when a volume was deleted after the drain deadline, and `VolumeDiscarded` when the discard annotation deleted it, and `VolumeReleased` when it deleted a kept drain Job early so an instance gets its volume.

The Engine's status shows the workload (`status.workload`), the number of volumes (`status.volumes`) and of volumes being drained (`status.drainingVolumes`), and the conditions `Migrating` and `Draining`.

To give up buffered events on purpose, annotate the Engine with `tram.io/discard-buffers: "true"` before or while deleting it; its volumes are deleted at once.

Limits:

- **Deleting a namespace discards buffered events.** Kubernetes deletes everything in it, and nothing can be created in it any more, so no drain Job can run. Delete the Streams and Engines first and wait until they are gone
- `size` and `storageClassName` cannot be changed; resize the volumes by hand if the storage class allows it
- When a node fails, the StatefulSet does not start its instance elsewhere until the pod is gone; the volume is delivered once the instance runs again
- PVCs need Kubernetes 1.32 or later for `persistentVolumeClaimRetentionPolicy`; older clusters ignore it, and the manager's drains still delete volumes only when they are done

## The Web UI

`tram manager --ui-address=127.0.0.1:8443` serves a web UI on every replica, also on those that wait for the leader election. It offers what the [CLI](../../../docs.md#the-tram-cli) does for streams, and the Engines on top:

- **Overview**: Engines, ready instances, mounted and suspended Streams, draining volumes, and the Engines and Streams whose conditions need attention
- **Engines**: their status and conditions, the version of their instances, pods, volumes and drain Jobs, the Streams that name them, events, and their YAML. Scale an Engine without autoscaling, add or remove its [storage](#storage-for-buffers), or set the [discard annotation](#removing-storage). Removing storage names the Streams that still write to buffers and suspends them on request
- **Streams**: the pipeline as a graph with the records per second of each component, read from the `/metrics` of the Engines' pods; a row of the list opens to it, too. The status per Engine, events, suspending and resuming, and the YAML. Validate a change like `tram validate` plus a dry run on the API server, look at the diff, apply it, or export the stream as a stream file. Next to the YAML, the fields of the component the cursor is in, as this document lists them, with a skeleton to copy
- **Editing in the graph**: on a Stream's page, add, insert, rewire and remove stages and sinks in the graph, choose the Engines above it, and edit a component's name, type, driver and spec in the panel below it. The changes stay a draft, marked in the graph, until *Apply* puts the whole Stream; the UI checks the draft as you type and shows its diff. **New Stream** builds one the same way from its source, with specs that start from a valid example, and creates it, suspended if you like; the browser keeps the draft until then. Secrets in the examples refer to a `Secret` of the namespace (see [Secrets](#secrets)). For Streams that a GitOps tool rolls out, take the YAML into their repository: the UI warns that the tool would overwrite a change made here
- **Tests**: run [test cases](../../../docs.md#testing-a-stream) against the Stream in the editor, before it is applied, like `tram test`
- **Tap**: the events passing a Stream, from every pod of its Engines, like `tram tap --kube`
- **Components**: the sources, stages and sinks of this TRAM version with their drivers, like `tram components`, and the fields of each

The bottom of the sidebar names the version of the manager's image, which its build bakes into the UI; the Engines page names the version of each Engine's instances, from the image of their pods.

It changes Engines and Streams only through their resources, never through the API of the instances, which would undo the change right away ([ADR 0018](../../../docs/adr/0018-resources-own-their-streams.md)). A change carries the `resourceVersion` it was made from, so a change by someone else in between is reported as a conflict, not overwritten; unknown fields are refused, not dropped. Stream resources hold no test cases, so the UI keeps them in the browser; load them from a stream file.

### Signing In

The UI does not sign users in itself ([ADR 0022](../../../docs/adr/0022-oauth2-proxy-signs-in-to-the-ui.md)): an [oauth2-proxy](https://oauth2-proxy.github.io/oauth2-proxy/) in front signs them in at an OpenID Connect provider and forwards to the UI with the user in `X-Forwarded-User` and the groups in `X-Forwarded-Groups`. With `--ui-auth=proxy`, the default, the UI sends every request to the Kubernetes API as that user, through [impersonation](https://kubernetes.io/docs/reference/access-authn-authz/authentication/#user-impersonation): the cluster's RBAC decides what each user sees and changes, not the manager's role.

The UI listens on a loopback address only, so only a proxy in the same pod reaches it, and that is what makes the headers trustworthy: the manager refuses `--ui-auth=proxy` on any other address. The [Helm chart](../../../charts/tram/README.md) runs oauth2-proxy as a sidecar of the manager and configures it from `ui.oidc`. Without the chart, run it next to the manager with an upstream of `http://127.0.0.1:8443` and inject the headers from the token's claims, e.g. with its alpha configuration:

```yaml
injectRequestHeaders:
  - name: X-Forwarded-User
    values: [{claimSource: {claim: email, prefix: "oidc:"}}]
  - name: X-Forwarded-Groups
    values: [{claimSource: {claim: groups, prefix: "oidc:"}}]
```

The user and groups must be the names RoleBindings use, so take the claims and prefixes of the API server's `--oidc-username-claim`, `--oidc-groups-claim`, `--oidc-username-prefix` and `--oidc-groups-prefix`. oauth2-proxy keeps the session in its cookie and refreshes the tokens; *Sign out* in the UI ends it at `/oauth2/sign_out`.

| Flag | Description |
|------|-------------|
| `--ui-address` | Loopback address of the UI, e.g. `127.0.0.1:8443`; off without it |
| `--ui-auth` | `proxy`, the default, or `none` (see below). `oidc`, the manager's own sign-in, is gone; it fails with a hint to `proxy` |

Serve the UI over HTTPS, e.g. behind an Ingress in front of oauth2-proxy. It streams the tap as server-sent events and the lists as watches, so turn off response buffering in the proxies and allow long reads.

A user of the UI needs these permissions in the namespaces they work in:

| What | Permission |
|------|------------|
| See Engines and Streams | `get`, `list`, `watch` on `engines` and `streams` of `io.tram.core`; without `watch`, the UI reads them on an interval instead of following the cluster |
| Change them | `create`, `update`, `patch`, `delete` on them |
| Pods, volumes, drain Jobs, events | `get`, `list`, `watch` on `pods`, `persistentvolumeclaims`, `jobs` (`batch`) and `events` |
| Validate and test Streams that refer to secrets or config maps | `get` on those `secrets`, `list` on `configmaps` |
| Tap, and the records per second of a Stream | `create` on `pods/portforward`, as for `kubectl tram tap`: the UI reads `/metrics` of the Engines' pods through a port forward |
| Offer the storage classes when adding storage | `get`, `list`, `watch` on `storageclasses` (`storage.k8s.io`), optional: without it, the user types the class |
| Choose a namespace | `get`, `list`, `watch` on `namespaces`, optional: without it, the UI offers the namespaces of the Engines and Streams the user sees |

The UI resolves the references of a Stream as the user, so a user who may not read a secret cannot validate or test a Stream that refers to it.

### Without Sign-In

`--ui-auth=none` has no sign-in, and the UI acts as the manager's service account, which then needs the permissions above on top of its role. Like `proxy`, it needs a loopback address, so it is reached through a port forward, and whoever may port-forward to the manager's pods uses the UI with these permissions. It is meant for development clusters:

```sh
kubectl -n tram-system port-forward deploy/tram 8443
```

## The Stream Resource

```yaml
apiVersion: io.tram.core/v1
kind: Stream
metadata:
  name: test-stream
  namespace: default
spec:
  engineRefs:              # the Engines that run the stream
    - name: engine-1
  source:
    name: generator
    type: generator
    spec:
      interval: 2s
  stages:
    - name: delay
      type: delay
      from: generator
      spec:
        delay: 1s
  sinks:
    - name: debug
      type: debug
      from: delay
  metrics:                 # optional, see Choosing the metrics of a stream
    records:
      stages: true
  suspended: false         # optional; true keeps the source from running
```

`spec` has the same structure as the `stream` object of the HTTP API, without `name`, plus `engineRefs`. Each component's `spec` is passed to the component as it is, so numbers, booleans and nested objects keep their types; see [COMPONENTS.md](../../../COMPONENTS.md) for the options of each component.

| Field | Required | Description |
|-------|----------|-------------|
| `engineRefs[].name` | No | The [Engines](#engines) in the Stream's namespace whose instances run it, up to 16. `tram manager` labels the Stream `engine.tram.io/<name>` for each of them. Without `engineRefs`, only instances without `--engine` run it, see [Selecting Streams](#selecting-streams) |
| `source` | Yes | The source: `name`, `type` and its `spec` |
| `stages[]` | No | The stages: `name`, `type`, `from` (the source or a stage) and `spec` |
| `sinks[]` | Yes | The sinks: `name`, `type`, `from` (the source or a stage) and `spec` |
| `metrics` | No | The metrics the stream records, per kind of node: `records` and `duration` (each with `source`, `stages`, `sinks`) and `request_size`; unset fields keep their defaults, see [Choosing the metrics of a stream](../../../docs.md#choosing-the-metrics-of-a-stream) |
| `suspended` | No | `true` keeps the stream defined but does not run its source: no ports are opened and no consumers are attached. Default `false` |

The status:

| Field | Description |
|-------|-------------|
| `status.mounted` | `true` once an instance loaded the stream, also while it is suspended; `false` if building it failed or the instance cannot run it. See [Behavior](#behavior) |
| `status.engines[].name` | An Engine of `spec.engineRefs` |
| `status.engines[].conditions` | Whether that Engine runs the Stream. `Accepted` is `True` (reason `EngineFound`), or `False` with `EngineNotFound` (no such Engine in the namespace) or `EngineDeleting`. A Stream with a buffer sink or source also has `StorageAvailable`, see [Storage for buffers](#storage-for-buffers) |

`kubectl get streams` shows `status.mounted` and `spec.suspended` as the columns `Mounted` and `Suspended`.

## Secrets

Any value in a component's `spec` can come from a `Secret` in the namespace of the `Stream`, like environment variables of a pod:

```yaml
  sinks:
    - name: otlp
      type: otlp
      from: in
      spec:
        url: https://collector.example.com:4318
        headers:
          Authorization:
            valueFrom:
              secretKeyRef:
                name: otlp-auth   # Secret in the namespace of the Stream
                key: token        # e.g. "Bearer ..."
```

- The value replaces the whole object as a string, so a header needs its complete value in the secret, e.g. `Bearer ...`
- The stream runs with the values, but TRAM shows only the references: the API and the files of the file sync never contain a secret's value. A component may still name a value in an error it logs, e.g. an invalid URL, so keep secrets out of values that components check, like URLs
- Changing a secret restarts the streams that refer to it with the new value. TRAM watches only the metadata of secrets and reads a value when it applies a stream, so values are not kept in its cache
- A missing secret or key keeps the stream from starting and sets `status.mounted` to `false`; the stream starts once the secret is there. A malformed reference, e.g. without `key`, fails for good until the resource is fixed
- References work only in `Stream` resources. Streams from the API or the file sync are passed on unchanged, so they cannot read secrets or config maps

## Config Maps

A value in a component's `spec` can also be the merged `data` of all `ConfigMap` resources in the namespace of the `Stream` that a label selector matches. This keeps large tables, e.g. the table of a [`value_map`](../../../COMPONENTS.md#value-map-stage) stage, out of the `Stream` resource and lets them grow beyond the size limit of a single Kubernetes object:

```yaml
  stages:
    - name: router
      type: value_map
      from: in
      spec:
        source_attr: tenant.id
        target_attr: router.id
        default: unassigned
        driver: static
        static:
          table:
            valueFrom:
              configMapSelector:      # like the selector of a Deployment
                matchLabels:
                  tram.io/table: tenant-routing
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: tenant-routing-router-1
  labels:
    tram.io/table: tenant-routing
data:
  tenant-a: router-1
  tenant-b: router-1
```

- The selector takes `matchLabels` and `matchExpressions`, at least one of them. The value is an object with the keys and values of `data` of every matching config map; `binaryData` is ignored
- Split a table over as many config maps as needed, e.g. one per router. A key may be in several of them only with the same value. Different values are a conflict: the error names the key and both config maps
- With `merge: union` next to `configMapSelector`, a key in several config maps is no conflict: its value is the sorted list of all their values, without duplicates. Since a `value_map` passes a record on once per value, one config map per router then sends a tenant listed in several of them to each of those routers:

  ```yaml
  table:
    valueFrom:
      configMapSelector:
        matchLabels:
          tram.io/table: tenant-routing
      merge: union          # unique (the default) or union
  ```

- Creating, changing or deleting a matching config map, or changing labels so that it starts or stops matching, applies the new table. Like with a changed spec, only stages and sinks are replaced; the source keeps running. As with secrets, TRAM watches only the metadata of config maps and reads their data when it applies a stream
- No matching config map, or a conflict, keeps the stream from starting and sets `status.mounted` to `false`. A stream that already runs keeps running with its last table until the config maps are fixed. A malformed selector, e.g. an empty one, which would match every config map of the namespace, fails for good until the resource is fixed
- The merged table exists only in TRAM's memory: it is never written to a Kubernetes object, so only each config map on its own is bound by the size limit. The API and the file sync show the selector, not the table
- Every TRAM instance that runs the stream holds the whole table, and every reconcile reads all matching config maps. Keep tables of hundreds of thousands of entries in mind when sizing memory

## Behavior

- **Names:** a resource runs as the TRAM stream `<namespace>.<name>`, e.g. `default.test-stream`, so resources with the same name in different namespaces do not collide. The stream can be read through the API under that name
- **Changes:** the stream is created or updated when the resource's `spec`, a secret it refers to, or a config map it selects changes. Status updates and periodic resyncs do not restart it. An instance builds up to 8 Streams at once, in no particular order, e.g. when it starts, so a new replica runs all its Streams sooner; one Stream is never reconciled twice at the same time
- **Status:** `status.mounted` is `true` once an instance loaded the stream, also while it is suspended (`spec.suspended`, which defaults to `false`), and `false` if building it failed, e.g. because of an invalid component spec, or if the instance cannot run it, e.g. a stream with a buffer on an Engine without storage. Failed builds are retried with increasing delays. If the stream's source stops later, TRAM restarts the stream on its own; `status.mounted` stays `true` meanwhile. `kubectl get streams` shows both as the columns `Mounted` and `Suspended`. Until version 0.0.19 the field was called `status.active`
- **Deletion:** deleting the resource deletes the stream
- **Debugging:** `kubectl tram tap <name> -n <namespace>` shows the events passing the stream on every pod of its Engines, and `kubectl tram stream get <name>` the stream as the instances run it; see [the tram CLI](../../../docs.md#the-tram-cli)
- **Ownership:** the operator reads `Stream` resources; it does not write streams back as resources. A resource owns its stream: a change or deletion of the stream through the API or the file sync is undone right away, so with the operator, manage streams through `Stream` resources and use the API to read them. File sync, in contrast, works in both directions
- **Scope:** the operator watches `Stream` resources in all namespaces, or in the namespaces from `--watch-namespace`, and with `--engine` only those whose `spec.engineRefs` name the engine; see [Selecting Streams](#selecting-streams). There is no leader election, so every TRAM instance with the operator enabled runs every `Stream` resource it selects
- **Access:** creating a `Stream` lets its author open ports on the TRAM pod and send data anywhere TRAM can reach, from any namespace. Its author can also have TRAM read any secret or config map in the `Stream`'s namespace and send the value along, e.g. as a header to their own URL. Grant `create` on `streams.io.tram.core` only to users you would also trust with the TRAM deployment and with the secrets and config maps of that namespace; see [Security](../../../docs.md#-security)
- **File sync:** with `--enable-file-sync`, streams created by the operator are also written to the configuration directory. Editing or deleting such a file is undone right away, like a change through the API; see [Conflicts Between Configuration Sources](../../../docs.md#conflicts-between-configuration-sources)

## Development

| Path | Content |
|------|---------|
| `api/v1/stream_types.go` | The `Stream` type and its kubebuilder markers |
| `api/v1/zz_generated.deepcopy.go` | Generated |
| `api/v1/engine_labels.go` | The engine labels derived from `spec.engineRefs` |
| `internal/controller/stream_controller.go` | Reconciliation and the RBAC markers |
| `api/v1alpha1/engine_types.go` | The `Engine` type and its kubebuilder markers |
| `internal/engines/` | The controllers of `tram manager`: `engine_controller.go` runs Engines, `resources.go` builds their resources, `stream_controller.go` derives engine labels and `status.engines`; with their RBAC markers |
| `operator.go` | Starts the controller manager inside TRAM |
| `manager.go` | Starts the controller manager of `tram manager`, with leader election; caches only the resources it generates |
| `ui.go`, `internal/ui/` | The web UI of `tram manager`: sign-in, impersonated clients, the HTTP API for the frontend, the tap, and the built frontend it embeds (`dist/`, gitignored) |
| `podforward/` | Port forwards to pods through the API server, for the tap of the CLI and the UI |
| `../../../web/` | The frontend of the UI, Vue and Vite; `task ui:build` builds it into `internal/ui/dist/`, `task ui:dev` serves it with hot reload against a manager with `--ui-address=127.0.0.1:8443 --ui-auth=none` |

After changing types or markers, regenerate the deepcopy code and the manifests with [controller-gen](https://book.kubebuilder.io/reference/controller-gen) v0.22.0. They write the CRDs to `manifests/crds/` and the roles to `manifests/tram-manager/rbac/` at the repository root, and the same files to the Helm chart `charts/tram`, the CRDs to its `crds/` directory and the roles to `templates/tram-manager/rbac/`:

```sh
go generate ./internal/adapters/k8scrd/...
```
