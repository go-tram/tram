# Try TRAM in Kubernetes

One script sets up TRAM in a local [kind](https://kind.sigs.k8s.io) cluster: the manager with its web UI, an Engine and a first Stream. Then build your own Streams in the UI, send data to them and watch it pass, in a few minutes and without an account anywhere.

## What You Need

- [Task](https://taskfile.dev/installation/), [ctlptl](https://github.com/tilt-dev/ctlptl#how-do-i-install-it), [kind](https://kind.sigs.k8s.io/docs/user/quick-start/#installation), [kubectl](https://kubernetes.io/docs/tasks/tools/) and [Helm](https://helm.sh/docs/intro/install/); on macOS all with `brew install go-task tilt-dev/tap/ctlptl kind kubectl helm`
- Docker or Podman; with Podman, the scripts run kind with `KIND_EXPERIMENTAL_PROVIDER=podman`. Set `CONTAINER_TOOL=docker` to use Docker when both are installed
- A clone of the repository: the scripts build TRAM's image from it

## Start

From the root of the repository:

```bash
task quickstart:up
```

It creates the kind cluster `tram-quickstart` with a local registry on `localhost:5005` through [ctlptl](https://github.com/tilt-dev/ctlptl), builds the image of the repository and pushes it there, installs the [Helm chart](../../charts/tram/) with the web UI and no sign-in, and creates the Engine `quickstart` and the Stream `hello`. The first run takes a few minutes, most of it for the image; later runs reuse the cluster and update TRAM, e.g. after a change to the code. To try a [released version](https://github.com/go-tram/tram/releases) instead of building one, set it without the `v`, e.g. `TRAM_VERSION=1.2.3 task quickstart:up`. It needs a release with the web UI, which 0.4.0 and earlier do not have.

At the end it forwards the web UI and the Stream's port to your machine and prints what to open: <http://localhost:8443>. It keeps forwarding until Ctrl-C; to forward again later, e.g. after closing the terminal:

```bash
task quickstart:open
```

## Send Data

The Stream `hello` receives OTLP over HTTP on port 4318, sets the attribute `processed.by` with a [transform stage](../../COMPONENTS.md#transform-stage) and logs every record with the [debug sink](../../COMPONENTS.md#debug-sink). In a second terminal, send it a log record:

```bash
task quickstart:send
```

It posts [`log.json`](log.json) and shows the last line the Engine logged; by hand, that is:

```bash
curl -X POST localhost:4318/v1/logs -H 'Content-Type: application/json' -d @examples/quickstart/log.json
kubectl --context kind-tram-quickstart logs deployment/tram-engine-quickstart --tail=1
```

The log shows the record with `processed.by: tram`. To watch records in the UI instead, open the Stream `hello`, click a component in its graph, choose **Tap** in the panel below and send again. For a steady flow, e.g. to watch the tap and the records per second on the graph, send a record every second until Ctrl-C:

```bash
task quickstart:stream               # INTERVAL=0.2 task quickstart:stream sends five per second
```

The records differ in a counter, severity and `service.name`, so a filter or transform has something to tell apart. Any OTLP exporter works too, e.g. an OpenTelemetry SDK or Collector that exports to `http://localhost:4318`.

## Build a Stream

In the UI, open **New Stream**:

1. Choose the source `otlp`; in the panel below the graph, set its `http_port` to `4319`: the Engine has the ports 4319 and 4320 free for your Streams
2. Above the graph, give the Stream a name and choose the Engine `quickstart`
3. Add stages and sinks with the **+** right of a component, e.g. a `filter` that keeps only errors before a `debug` sink. Each component starts with a valid example spec
4. The tag next to **Create** shows what TRAM and Kubernetes think of the Stream as you type; **Test** runs test cases against it without creating it
5. **Create**, then tap it on its page

Existing Streams change the same way on their page: the changes are kept as a draft until **Apply**.

To send to the new Stream, forward its port in another terminal and send to `localhost:4319`:

```bash
kubectl --context kind-tram-quickstart port-forward deployment/tram-engine-quickstart 4319
```

Sinks that send elsewhere need a destination in the cluster, e.g. an OpenTelemetry Collector or NATS; the [Kubernetes examples](../k8s/) have Streams for them. Secrets go into a `Secret` in the namespace `default`, see [Secrets](../../internal/adapters/k8scrd/README.md#secrets).

## Clean Up

```bash
task quickstart:down
```

It deletes the kind cluster with everything in it, and the registry.

## Files

| File | What it is |
|------|------------|
| [`Taskfile.yml`](Taskfile.yml) | The tasks `up` (which ends with `open`), `open`, `send`, `stream` and `down`; the Taskfile of the repository includes them as `quickstart:…` |
| [`forward.sh`](forward.sh) | Forwards a port to a ready pod and follows the pods when a rollout replaces them; `open` runs it |
| [`ctlptl.yaml`](ctlptl.yaml) | The kind cluster and its registry on localhost:5005 |
| [`values.yaml`](values.yaml) | Helm values: one manager replica, the web UI without sign-in |
| [`engine.yaml`](engine.yaml) | The Engine `quickstart` with the ports 4318 to 4320 |
| [`stream.yaml`](stream.yaml) | The Stream `hello`: OTLP, transform, debug |
| [`log.json`](log.json) | A log record in OTLP JSON |

The UI without sign-in uses the manager's own permissions, which is fine for a local cluster only. For a real cluster, sign in with OIDC, see [The Web UI](../../internal/adapters/k8scrd/README.md#the-web-ui).
