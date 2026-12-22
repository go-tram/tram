# Kubernetes Operator

Lets TRAM run lines described by `Line` custom resources (`io.tram.core/v1`). The operator is part of the TRAM binary and starts together with the server; it is not deployed separately.

## Running

1. Install the custom resource definition:

   ```sh
   kubectl apply -f manifests/crds/io.tram.core_lines.yaml
   ```

2. Start TRAM with the operator enabled:

   ```sh
   ./tram server --enable-k8s-operator
   ```

   TRAM connects with the in-cluster configuration when it runs in a pod, otherwise with the `KUBECONFIG` environment variable or `~/.kube/config`. `--kubeconfig <file>` selects a specific file.

3. Create a `Line`, e.g. the example in `examples/k8s/`:

   ```sh
   kubectl apply -f examples/k8s/examples/otlp_basic.yaml
   ```

When TRAM runs in a cluster, its service account needs the permissions in [`manifests/tram-dispatcher/rbac/depot/role.yaml`](../../../manifests/tram-dispatcher/rbac/depot/role.yaml) (a `ClusterRole` named `tram-depot`), bound with a `ClusterRoleBinding`. With `--watch-namespace`, a `RoleBinding` to that `ClusterRole` in each watched namespace is enough. The role includes reading `Secret` and `ConfigMap` resources, for [references to secrets](#secrets) and [config maps](#config-maps).

## Selecting Lines

By default every TRAM instance with the operator enabled runs every `Line` resource in the cluster. Two flags limit an instance to some of them; when both are set, a resource has to match both:

| Flag | Description |
|------|-------------|
| `--watch-namespace` | Comma-separated namespaces whose `Line` resources the instance runs, e.g. `tram-validation,tram-bridge` |
| `--depot` | [Depot](#depots) whose `Line` resources the instance runs: those whose `spec.depotRefs` name it. `tram dispatch` sets it on the instances of each Depot |

- A resource that no instance selects runs nowhere, and its `status.mounted` is not set
- With `--depot`, the instance watches only the resources labeled `depot.tram.io/<depot>`, which `tram dispatch` derives from `spec.depotRefs`, and runs only those whose `spec.depotRefs` still name the depot. Removing the reference stops the line on the depot's instances; adding it starts the line
- `--depot` only assigns lines to instances, it is no access control. Anyone who can create a `Line` in a watched namespace can name any depot. Use `--watch-namespace` and RBAC to restrict who can run lines on an instance

## Depots

A `Depot` (`io.tram.core/v1alpha1`) is a group of TRAM instances that `tram dispatch` runs as a Deployment, or as a StatefulSet if it has [storage for buffers](#storage-for-buffers). A `Line` names the depots that run it in `spec.depotRefs`, and every instance of each of them runs it:

```yaml
apiVersion: io.tram.core/v1alpha1
kind: Depot
metadata:
  name: telemetry-hub-mapper
  namespace: tram-nats-13
spec:
  replicas: 3                       # used while autoscaling is disabled
  image: registry.example.com/tram:1.14.0   # optional, defaults to the dispatcher's --depot-image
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
  ports:                            # ports the HTTP sources of its Lines may listen on
    - name: otlp-http
      port: 4318
  service:
    type: ClusterIP                 # default
  runtime:                          # maps to flags of tram server
    logLevel: info                  # --log-level, default info
    logFormat: text                 # --log-format: text or json, default the dispatcher's --depot-log-format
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
      terminationGracePeriodSeconds: 30 # TRAM needs up to 25s to stop its lines; see Shutdown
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
kind: Line
metadata:
  name: resource-to-line-audit
  namespace: tram-nats-13
spec:
  depotRefs:
    - name: telemetry-hub-mapper
  source: ...
```

With a memory limit in `resources.limits.memory`, or in `storage.drainResources` for the drain Jobs, the dispatcher sets `GOMEMLIMIT` of the `tram` container to 90% of it. The Go runtime then collects garbage harder as it nears the limit, instead of the container being killed for running out of memory; the remaining 10% are for memory the runtime does not count, e.g. of SQLite. Adding or changing the limit rolls the instances out, as any change of the pod template does.

The dispatcher copies `podTemplate.spec` into the pod template of the instances unchanged. As in a pod, two `topologySpreadConstraints` with the same `topologyKey` and `whenUnsatisfiable` are not allowed; the Depot is rejected when it is applied. To combine a zone spread of one Depot's instances with one of all Depots in the namespace, give them different `whenUnsatisfiable`, e.g. `DoNotSchedule` for the Depot's own.

The `tram` container of the instances, and of the drain Jobs, runs as non-root with a read-only root file system, without privilege escalation or capabilities, and with the `RuntimeDefault` seccomp profile; these settings cannot be changed. Temporary files, e.g. those of SQLite, go to an empty directory mounted at `/tmp`. `podTemplate.spec.securityContext` sets the pod-level context, e.g. another `fsGroup`.

The Helm chart [`charts/tram`](../../../charts/tram/) or the kustomization in [`manifests/`](../../../manifests/) deploys the dispatcher with the CRDs and roles, and `examples/k8s/examples/` holds a Depot and Lines that run on it.

What the dispatcher creates for a Depot, and how its instances find their Lines:

```mermaid
flowchart LR
    dispatcher["tram dispatch"]
    subgraph ns["Depot's namespace"]
        depot[/"Depot blue-line"/]
        line[/"Line<br/>spec.depotRefs: blue-line"/]
        refs[/"Secrets and ConfigMaps<br/>the Line refers to"/]
        workload["Deployment,<br/>or StatefulSet with storage"]
        others["Service, ServiceAccount, RoleBinding,<br/>PodDisruptionBudget, HorizontalPodAutoscaler"]
        instances["TRAM instances<br/>tram server<br/>--depot blue-line"]
    end
    dispatcher -- watches --> depot
    dispatcher -- creates --> workload
    dispatcher -- creates --> others
    dispatcher -- "labels depot.tram.io/blue-line" --> line
    workload -- runs --> instances
    instances -- "watch Lines labeled for blue-line, run them" --> line
    instances -. read .-> refs
```

### The Dispatcher

`tram dispatch` runs no lines. It runs one Deployment or StatefulSet per `Depot`, and it labels every `Line` `depot.tram.io/<name>` (with an empty value) for each depot its `spec.depotRefs` name; the instances of a depot select the key, e.g. `kubectl get lines -l depot.tram.io/depot-1`. Run it once per cluster, or as several replicas, of which one at a time works:

```sh
./tram dispatch --depot-image registry.example.com/tram:1.14.0
```

With `--ui-address`, every replica of the dispatcher also serves a [web UI](#the-web-ui) for Depots and Lines.

### RBAC

| Role | File | Bound to |
|------|------|----------|
| `tram-dispatcher` | `manifests/tram-dispatcher/rbac/dispatcher/role.yaml` | The dispatcher's service account, with a `ClusterRoleBinding` (a `RoleBinding` per namespace with `--watch-namespace`). Depots, Lines, the generated resources including StatefulSets, drain Jobs and volume claims, reading pods, leader election, and `bind` on `tram-depot` |
| `tram-depot` | `manifests/tram-dispatcher/rbac/depot/role.yaml` | Each Depot's service account, by the dispatcher, in the Depot's namespace |

Both `ClusterRole`s have to exist. With another `--depot-cluster-role`, grant the dispatcher `bind` on that role instead.

The [web UI](#the-web-ui) needs more: with OIDC, the dispatcher impersonates the signed-in users, so it needs `impersonate` on `users` and `groups`, cluster-wide; without sign-in, it acts as itself and needs what a user of the UI needs. The Helm chart creates these roles with `ui.enabled`.

### Storage for buffers

The [buffer sink and source](../../../COMPONENTS.md#buffers) keep their queues on the instance's disk. With `spec.storage`, the dispatcher runs the Depot as a StatefulSet in which every instance has a volume of its own (`ReadWriteOnce`, claim `data-tram-depot-<depot>-<ordinal>`) mounted as its data directory. Without it, the Depot runs as a Deployment, and Lines with a buffer sink or source do not run on it. Every such Line reports per Depot in `status.depots[].conditions` whether it can: `StorageAvailable` is `True`, or `False` with reason `DepotHasNoStorage`, or `StorageMigrating` while the instances move to a StatefulSet.

**Rule: buffered events are never discarded before their `max_age` because of a change in Kubernetes.** The dispatcher keeps every volume either with a running instance or with a drain Job, and deletes a volume only when its drain Job finished, or once everything on it has expired.

The life of a volume:

```mermaid
stateDiagram-v2
    direction LR
    state "Used by its instance" as used
    state "Drained by a Job" as draining
    state "Kept, drain failed" as failed
    [*] --> used: instance starts
    used --> draining: instance goes, by scale-down, removed storage or a deleted Depot
    draining --> used: scale-up stops the Job
    draining --> failed: Job fails after its retries
    failed --> draining: Job deleted by hand
    draining --> [*]: queues empty or expired, VolumeDrained
    draining --> [*]: Job older than largest max_age plus 1h, VolumeExpired
    used --> [*]: instance goes while the Depot has the discard annotation, VolumeDiscarded
    draining --> [*]: discard annotation set, VolumeDiscarded
```

| What happens | What the dispatcher does |
|---|---|
| `storage` is added | Starts a StatefulSet with as many instances as the Deployment, next to it; both serve meanwhile. Once the StatefulSet is ready, the Service selects only its instances (label `tram.io/storage: "true"`), then the Deployment is deleted, so no request reaches an instance without storage. `Migrating` is `True` meanwhile |
| `storage` is removed | Waits while Lines still write to buffers on the Depot, i.e. have a buffer sink and are not suspended: `Reconciled` is `False` with reason `StorageInUse`, naming them. Once none writes any more, starts a Deployment, and when it is ready, deletes the StatefulSet; its volumes stay and are drained through the reading Lines, see [Removing storage](#removing-storage) |
| Scaling down, also by the autoscaler | The volume of an instance that goes stays and is drained |
| Scaling up while a volume is drained | Stops the drain Job; the instance continues with its volume |
| The Depot is deleted | Keeps it (finalizer `tram.io/drain-buffers`) until all its volumes are drained, after stopping its instances |

A **drain Job** (`tram-drain-<hash>`, the same name for every attempt at one volume claim, so the dispatcher never starts two for one volume; labels `tram.io/drain=<depot>` and `tram.io/ordinal=<n>`) runs `tram drain` with the volume mounted: it loads the Depot's Lines and runs only those that read from a buffer, also suspended ones, and treats all others as suspended, so nothing writes to the volume any more. It ends once every queue is empty or holds only expired events, also queues no Line reads any more, so it takes at most about the largest `max_age` after the instance stopped. Its pod is not selected by the Depot's Service or disruption budget and uses `storage.drainResources`. When it is done, the volume is deleted, and the Job stays for an hour, so its logs show what it delivered (`kubectl logs -l tram.io/drain=<depot>`). Its finished pod still uses the volume, so the claim stays `Terminating` until the Job goes; if an instance needs a volume of the same name before, because storage was added back or the Depot scaled up, the dispatcher deletes the Job, and with it its logs, right away. If a drain Job fails after its retries, the volume is kept and the Depot's `Draining` condition says so; delete the Job to try again. If a drain Job never finishes, e.g. because its volume cannot be attached, the volume is deleted once the Job is older than the largest `max_age` of the Depot's buffer sinks (at least 24 hours) plus one hour, since everything on it has expired by then.

Deleting or suspending a Line discards nothing: what its buffer sink wrote waits in the queue until a reading Line delivers it or it expires, like messages of a broker without a consumer.

#### Removing storage

Removing storage ends the buffers on the Depot, so the dispatcher asks the Lines' authors to stop writing first, and delivers what the volumes still hold through the reading Lines:

1. Suspend the Lines that write to buffers (`spec.suspended: true`), or remove their buffer sinks. Their sources stop, so their clients can no longer send to them. Keep the Lines that read from the buffers
2. Remove `spec.storage` from the Depot. The dispatcher starts a Deployment; once it is ready, it deletes the StatefulSet
3. A drain Job per volume runs the reading Lines against it and delivers through their sinks. A volume is deleted once its queues are empty, or their events expired because downstream stayed down
4. Delete the reading Lines, or keep them for when the Depot gets storage again

On instances without storage, Lines with a buffer sink or source do not run: they are not mounted (`status.mounted` is `false`), and report `StorageAvailable=False` per Depot.

The dispatcher records events on the Depot (`kubectl describe depot <name>`): `VolumeDraining` when a drain Job starts, `VolumeDrained` when it is done, `VolumeExpired` when a volume was deleted after the drain deadline, and `VolumeDiscarded` when the discard annotation deleted it, and `VolumeReleased` when it deleted a kept drain Job early so an instance gets its volume.

The Depot's status shows the workload (`status.workload`), the number of volumes (`status.volumes`) and of volumes being drained (`status.drainingVolumes`), and the conditions `Migrating` and `Draining`.

To give up buffered events on purpose, annotate the Depot with `tram.io/discard-buffers: "true"` before or while deleting it; its volumes are deleted at once.

Limits:

- **Deleting a namespace discards buffered events.** Kubernetes deletes everything in it, and nothing can be created in it any more, so no drain Job can run. Delete the Lines and Depots first and wait until they are gone
- `size` and `storageClassName` cannot be changed; resize the volumes by hand if the storage class allows it
- When a node fails, the StatefulSet does not start its instance elsewhere until the pod is gone; the volume is delivered once the instance runs again
- PVCs need Kubernetes 1.32 or later for `persistentVolumeClaimRetentionPolicy`; older clusters ignore it, and the dispatcher's drains still delete volumes only when they are done

## The Web UI

`tram dispatch --ui-address=127.0.0.1:8443` serves a web UI on every replica, also on those that wait for the leader election. It offers what the [CLI](../../../docs.md#the-tram-cli) does for lines, and the Depots on top:

- **Overview**: Depots, ready instances, mounted and suspended Lines, draining volumes, and the Depots and Lines whose conditions need attention
- **Depots**: their status and conditions, the version of their instances, pods, volumes and drain Jobs, the Lines that name them, events, and their YAML. Scale a Depot without autoscaling, add or remove its [storage](#storage-for-buffers), or set the [discard annotation](#removing-storage). Removing storage names the Lines that still write to buffers and suspends them on request
- **Lines**: the pipeline as a graph with the records per second of each component, read from the `/metrics` of the Depots' pods; a row of the list opens to it, too. The status per Depot, events, suspending and resuming, and the YAML. Validate a change like `tram validate` plus a dry run on the API server, look at the diff, apply it, or export the line as a line file. Next to the YAML, the fields of the component the cursor is in, as this document lists them, with a skeleton to copy
- **Editing in the graph**: on a Line's page, add, insert, rewire and remove stages and sinks in the graph, choose the Depots above it, and edit a component's name, type, driver and spec in the panel below it. The changes stay a draft, marked in the graph, until *Apply* puts the whole Line; the UI checks the draft as you type and shows its diff. **New Line** builds one the same way from its source, with specs that start from a valid example, and creates it, suspended if you like; the browser keeps the draft until then. Secrets in the examples refer to a `Secret` of the namespace (see [Secrets](#secrets)). For Lines that a GitOps tool rolls out, take the YAML into their repository: the UI warns that the tool would overwrite a change made here
- **Tests**: run [test cases](../../../docs.md#testing-a-line) against the Line in the editor, before it is applied, like `tram test`
- **Tap**: the events passing a Line, from every pod of its Depots, like `tram tap --kube`
- **Components**: the sources, stages and sinks of this TRAM version with their drivers, like `tram components`, and the fields of each

The bottom of the sidebar names the version of the dispatcher's image, which its build bakes into the UI; the Depots page names the version of each Depot's instances, from the image of their pods.

It changes Depots and Lines only through their resources, never through the API of the instances, which would undo the change right away ([ADR 0018](../../../docs/adr/0018-resources-own-their-streams.md)). A change carries the `resourceVersion` it was made from, so a change by someone else in between is reported as a conflict, not overwritten; unknown fields are refused, not dropped. Line resources hold no test cases, so the UI keeps them in the browser; load them from a line file.

### Signing In

The UI does not sign users in itself ([ADR 0022](../../../docs/adr/0022-oauth2-proxy-signs-in-to-the-ui.md)): an [oauth2-proxy](https://oauth2-proxy.github.io/oauth2-proxy/) in front signs them in at an OpenID Connect provider and forwards to the UI with the user in `X-Forwarded-User` and the groups in `X-Forwarded-Groups`. With `--ui-auth=proxy`, the default, the UI sends every request to the Kubernetes API as that user, through [impersonation](https://kubernetes.io/docs/reference/access-authn-authz/authentication/#user-impersonation): the cluster's RBAC decides what each user sees and changes, not the dispatcher's role.

The UI listens on a loopback address only, so only a proxy in the same pod reaches it, and that is what makes the headers trustworthy: the dispatcher refuses `--ui-auth=proxy` on any other address. The [Helm chart](../../../charts/tram/README.md) runs oauth2-proxy as a sidecar of the dispatcher and configures it from `ui.oidc`. Without the chart, run it next to the dispatcher with an upstream of `http://127.0.0.1:8443` and inject the headers from the token's claims, e.g. with its alpha configuration:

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
| `--ui-auth` | `proxy`, the default, or `none` (see below). `oidc`, the dispatcher's own sign-in, is gone; it fails with a hint to `proxy` |

Serve the UI over HTTPS, e.g. behind an Ingress in front of oauth2-proxy. It streams the tap as server-sent events and the lists as watches, so turn off response buffering in the proxies and allow long reads.

A user of the UI needs these permissions in the namespaces they work in:

| What | Permission |
|------|------------|
| See Depots and Lines | `get`, `list`, `watch` on `depots` and `lines` of `io.tram.core`; without `watch`, the UI reads them on an interval instead of following the cluster |
| Change them | `create`, `update`, `patch`, `delete` on them |
| Pods, volumes, drain Jobs, events | `get`, `list`, `watch` on `pods`, `persistentvolumeclaims`, `jobs` (`batch`) and `events` |
| Validate and test Lines that refer to secrets or config maps | `get` on those `secrets`, `list` on `configmaps` |
| Tap, and the records per second of a Line | `create` on `pods/portforward`, as for `kubectl tram tap`: the UI reads `/metrics` of the Depots' pods through a port forward |
| Offer the storage classes when adding storage | `get`, `list`, `watch` on `storageclasses` (`storage.k8s.io`), optional: without it, the user types the class |
| Choose a namespace | `get`, `list`, `watch` on `namespaces`, optional: without it, the UI offers the namespaces of the Depots and Lines the user sees |

The UI resolves the references of a Line as the user, so a user who may not read a secret cannot validate or test a Line that refers to it.

### Without Sign-In

`--ui-auth=none` has no sign-in, and the UI acts as the dispatcher's service account, which then needs the permissions above on top of its role. Like `proxy`, it needs a loopback address, so it is reached through a port forward, and whoever may port-forward to the dispatcher's pods uses the UI with these permissions. It is meant for development clusters:

```sh
kubectl -n tram-system port-forward deploy/tram 8443
```

## The Line Resource

```yaml
apiVersion: io.tram.core/v1
kind: Line
metadata:
  name: test-line
  namespace: default
spec:
  depotRefs:              # the Depots that run the line
    - name: depot-1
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
  metrics:                 # optional, see Choosing the metrics of a line
    records:
      stages: true
  suspended: false         # optional; true keeps the source from running
```

`spec` has the same structure as the `line` object of the HTTP API, without `name`, plus `depotRefs`. Each component's `spec` is passed to the component as it is, so numbers, booleans and nested objects keep their types; see [COMPONENTS.md](../../../COMPONENTS.md) for the options of each component.

| Field | Required | Description |
|-------|----------|-------------|
| `depotRefs[].name` | No | The [Depots](#depots) in the Line's namespace whose instances run it, up to 16. `tram dispatch` labels the Line `depot.tram.io/<name>` for each of them. Without `depotRefs`, only instances without `--depot` run it, see [Selecting Lines](#selecting-lines) |
| `source` | Yes | The source: `name`, `type` and its `spec` |
| `stages[]` | No | The stages: `name`, `type`, `from` (the source or a stage) and `spec` |
| `sinks[]` | Yes | The sinks: `name`, `type`, `from` (the source or a stage) and `spec` |
| `metrics` | No | The metrics the line records, per kind of node: `records`, `duration` and `bytes` (each with `source`, `stages`, `sinks`), `request_size`, and `labels` added to all of them; unset fields keep their defaults, see [Choosing the metrics of a line](../../../docs.md#choosing-the-metrics-of-a-line) and [Labelling the metrics of a line](../../../docs.md#labelling-the-metrics-of-a-line) |
| `suspended` | No | `true` keeps the line defined but does not run its source: no ports are opened and no consumers are attached. Default `false` |

The status:

| Field | Description |
|-------|-------------|
| `status.mounted` | `true` once an instance loaded the line, also while it is suspended; `false` if building it failed or the instance cannot run it. See [Behavior](#behavior) |
| `status.depots[].name` | A Depot of `spec.depotRefs` |
| `status.depots[].conditions` | Whether that Depot runs the Line. `Accepted` is `True` (reason `DepotFound`), or `False` with `DepotNotFound` (no such Depot in the namespace) or `DepotDeleting`. A Line with a buffer sink or source also has `StorageAvailable`, see [Storage for buffers](#storage-for-buffers) |

`kubectl get lines` shows `status.mounted` and `spec.suspended` as the columns `Mounted` and `Suspended`.

### Migrating from Streams and Engines

Until 0.11, a `Line` was a `Stream`, a `Depot` an `Engine`, and `tram dispatch` was `tram manager`; see [0025](../../../docs/adr/0025-lines-depots-and-the-dispatcher.md). The old kinds are not served any more, so moving to 0.12 replaces the resources:

1. **Empty the buffers.** A Depot's volumes are new ones (`data-tram-depot-<name>-<n>` instead of `data-tram-engine-<name>-<n>`), so events still queued on an Engine's volumes are not carried over. Suspend the Streams that write to buffers and wait until the reading Streams have emptied the queues, or accept losing them
2. **Rewrite the manifests:** `kind: Stream` becomes `kind: Line`, `kind: Engine` becomes `kind: Depot`, `spec.engineRefs` becomes `spec.depotRefs`. Selectors on `tram.io/engine` or `engine.tram.io/<name>` become `tram.io/depot` and `depot.tram.io/<name>`
3. **Point clients at the new Services:** a Depot's Service is `tram-depot-<name>` instead of `tram-engine-<name>`; update Ingresses, the OTLP exporters that send to it and sinks of other Lines
4. **Delete the old resources:** delete the Streams, then the Engines; an Engine with storage that still holds data waits for its drain Jobs unless it carries the annotation `tram.io/discard-buffers: "true"`. Then delete the old CRDs, which the chart keeps: `kubectl delete crd streams.io.tram.core engines.io.tram.core`
5. **Upgrade the chart** with the new CRDs (`kubectl apply --server-side -f charts/tram/crds/`, Helm does not update CRDs). Its values `manager` and `engineMetrics` are now `dispatcher` (with `depotImage` instead of `engineImage`) and `depotMetrics`
6. **Apply the Depots, then the Lines**

Outside Kubernetes, the same names changed: the HTTP API serves `/v1/lines` instead of `/v1/streams` (gRPC `LineService`), files of the file sync wrap a line in `{"line": {...}}` instead of `{"stream": {...}}`, the CLI has `tram line` instead of `tram stream`, and `--engine` is `--depot`. Every metric's `stream` label is now `line`, so dashboards and alerts need the new label.

## Secrets

Any value in a component's `spec` can come from a `Secret` in the namespace of the `Line`, like environment variables of a pod:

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
                name: otlp-auth   # Secret in the namespace of the Line
                key: token        # e.g. "Bearer ..."
```

- The value replaces the whole object as a string, so a header needs its complete value in the secret, e.g. `Bearer ...`
- The line runs with the values, but TRAM shows only the references: the API and the files of the file sync never contain a secret's value. A component may still name a value in an error it logs, e.g. an invalid URL, so keep secrets out of values that components check, like URLs
- Changing a secret restarts the lines that refer to it with the new value. TRAM watches only the metadata of secrets and reads a value when it applies a line, so values are not kept in its cache
- A missing secret or key keeps the line from starting and sets `status.mounted` to `false`; the line starts once the secret is there. A malformed reference, e.g. without `key`, fails for good until the resource is fixed
- References work only in `Line` resources. Lines from the API or the file sync are passed on unchanged, so they cannot read secrets or config maps

## Config Maps

A value in a component's `spec` can also be the merged `data` of all `ConfigMap` resources in the namespace of the `Line` that a label selector matches. This keeps large tables, e.g. the table of a [`value_map`](../../../COMPONENTS.md#value-map-stage) stage, out of the `Line` resource and lets them grow beyond the size limit of a single Kubernetes object:

```yaml
  stages:
    - name: line
      type: value_map
      from: in
      spec:
        source_attr: tenant.id
        target_attr: line.id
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
  name: tenant-routing-line-1
  labels:
    tram.io/table: tenant-routing
data:
  tenant-a: line-1
  tenant-b: line-1
```

- The selector takes `matchLabels` and `matchExpressions`, at least one of them. The value is an object with the keys and values of `data` of every matching config map; `binaryData` is ignored
- Split a table over as many config maps as needed, e.g. one per line. A key may be in several of them only with the same value. Different values are a conflict: the error names the key and both config maps
- With `merge: union` next to `configMapSelector`, a key in several config maps is no conflict: its value is the sorted list of all their values, without duplicates. Since a `value_map` passes a record on once per value, one config map per line then sends a tenant listed in several of them to each of those lines:

  ```yaml
  table:
    valueFrom:
      configMapSelector:
        matchLabels:
          tram.io/table: tenant-routing
      merge: union          # unique (the default) or union
  ```

- Creating, changing or deleting a matching config map, or changing labels so that it starts or stops matching, applies the new table. Like with a changed spec, only stages and sinks are replaced; the source keeps running. As with secrets, TRAM watches only the metadata of config maps and reads their data when it applies a line
- No matching config map, or a conflict, keeps the line from starting and sets `status.mounted` to `false`. A line that already runs keeps running with its last table until the config maps are fixed. A malformed selector, e.g. an empty one, which would match every config map of the namespace, fails for good until the resource is fixed
- The merged table exists only in TRAM's memory: it is never written to a Kubernetes object, so only each config map on its own is bound by the size limit. The API and the file sync show the selector, not the table
- Every TRAM instance that runs the line holds the whole table, and every reconcile reads all matching config maps. Keep tables of hundreds of thousands of entries in mind when sizing memory

## Behavior

- **Names:** a resource runs as the TRAM line `<namespace>.<name>`, e.g. `default.test-line`, so resources with the same name in different namespaces do not collide. The line can be read through the API under that name
- **Changes:** the line is created or updated when the resource's `spec`, a secret it refers to, or a config map it selects changes. Status updates and periodic resyncs do not restart it. An instance builds up to 8 Lines at once, in no particular order, e.g. when it starts, so a new replica runs all its Lines sooner; one Line is never reconciled twice at the same time
- **Status:** `status.mounted` is `true` once an instance loaded the line, also while it is suspended (`spec.suspended`, which defaults to `false`), and `false` if building it failed, e.g. because of an invalid component spec, or if the instance cannot run it, e.g. a line with a buffer on a Depot without storage. Failed builds are retried with increasing delays. If the line's source stops later, TRAM restarts the line on its own; `status.mounted` stays `true` meanwhile. `kubectl get lines` shows both as the columns `Mounted` and `Suspended`. Until version 0.0.19 the field was called `status.active`
- **Deletion:** deleting the resource deletes the line
- **Debugging:** `kubectl tram tap <name> -n <namespace>` shows the events passing the line on every pod of its Depots, and `kubectl tram line get <name>` the line as the instances run it; see [the tram CLI](../../../docs.md#the-tram-cli)
- **Ownership:** the operator reads `Line` resources; it does not write lines back as resources. A resource owns its line: a change or deletion of the line through the API or the file sync is undone right away, so with the operator, manage lines through `Line` resources and use the API to read them. File sync, in contrast, works in both directions
- **Scope:** the operator watches `Line` resources in all namespaces, or in the namespaces from `--watch-namespace`, and with `--depot` only those whose `spec.depotRefs` name the depot; see [Selecting Lines](#selecting-lines). There is no leader election, so every TRAM instance with the operator enabled runs every `Line` resource it selects
- **Access:** creating a `Line` lets its author open ports on the TRAM pod and send data anywhere TRAM can reach, from any namespace. Its author can also have TRAM read any secret or config map in the `Line`'s namespace and send the value along, e.g. as a header to their own URL. Grant `create` on `lines.io.tram.core` only to users you would also trust with the TRAM deployment and with the secrets and config maps of that namespace; see [Security](../../../docs.md#-security)
- **File sync:** with `--enable-file-sync`, lines created by the operator are also written to the configuration directory. Editing or deleting such a file is undone right away, like a change through the API; see [Conflicts Between Configuration Sources](../../../docs.md#conflicts-between-configuration-sources)

## Development

| Path | Content |
|------|---------|
| `api/v1/line_types.go` | The `Line` type and its kubebuilder markers |
| `api/v1/zz_generated.deepcopy.go` | Generated |
| `api/v1/depot_labels.go` | The depot labels derived from `spec.depotRefs` |
| `internal/controller/line_controller.go` | Reconciliation and the RBAC markers |
| `api/v1alpha1/depot_types.go` | The `Depot` type and its kubebuilder markers |
| `internal/depots/` | The controllers of `tram dispatch`: `depot_controller.go` runs Depots, `resources.go` builds their resources, `line_controller.go` derives depot labels and `status.depots`; with their RBAC markers |
| `operator.go` | Starts the controller dispatcher inside TRAM |
| `dispatcher.go` | Starts the controller dispatcher of `tram dispatch`, with leader election; caches only the resources it generates |
| `ui.go`, `internal/ui/` | The web UI of `tram dispatch`: sign-in, impersonated clients, the HTTP API for the frontend, the tap, and the built frontend it embeds (`dist/`, gitignored) |
| `podforward/` | Port forwards to pods through the API server, for the tap of the CLI and the UI |
| `../../../web/` | The frontend of the UI, Vue and Vite; `task ui:build` builds it into `internal/ui/dist/`, `task ui:dev` serves it with hot reload against a dispatcher with `--ui-address=127.0.0.1:8443 --ui-auth=none` |

After changing types or markers, regenerate the deepcopy code and the manifests with [controller-gen](https://book.kubebuilder.io/reference/controller-gen) v0.22.0. They write the CRDs to `manifests/crds/` and the roles to `manifests/tram-dispatcher/rbac/` at the repository root, and the same files to the Helm chart `charts/tram`, the CRDs to its `crds/` directory and the roles to `templates/tram-dispatcher/rbac/`:

```sh
go generate ./internal/adapters/k8scrd/...
```
