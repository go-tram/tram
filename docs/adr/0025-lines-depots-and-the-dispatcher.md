# 0025: Streams Become Lines, Engines Depots, and the Manager the Dispatcher

- **Status:** Accepted
- **Date:** 2026-12-11

## Context

TRAM is named after the tram: it carries data as reliably as a tram carries people through a city. Its platform objects had generic names that carried none of that, and collided with the systems around it:

- **Stream** is also a NATS JetStream stream, a Kafka stream, an OpenObserve stream and a gRPC stream. A routing setup runs TRAM Streams and JetStream streams side by side, and `kubectl get streams` or "the stream of the broker source" needs a second look to tell them apart
- **Engine** and **Manager** say nothing about what they do in TRAM; "manager" is also controller-runtime's manager, which the operator runs

## Decision

- **Stream → Line.** A tram line runs from its first stop through stops to its ends and can branch, like a pipeline from its source through stages to its sinks. The `Line` resource, the core, the HTTP and gRPC API (`/v1/lines`, `LineService`), the file sync (`{"line": {...}}`), the CLI (`tram line`, `tram tap <line>`), the UI and the metric label `line` all use it
- **Engine → Depot.** A depot houses the trams and runs the lines assigned to it, as a Depot runs the Lines that name it in `spec.depotRefs`. Its workloads, Service and labels follow: `tram-depot-<name>`, `tram.io/depot`, `depot.tram.io/<name>`, `--depot`
- **Manager → Dispatcher.** The control center that assigns lines to depots and keeps them running: the command is `tram dispatch`, the deployment and its role `tram-dispatcher`, the chart's values `dispatcher`. The Depots' ClusterRole, until now kubebuilder's default `manager-role`, is `tram-depot`
- **Sources, stages and sinks keep their names**, like the component types: they are the terms of Vector, Flink and Kafka Connect, and OpenTelemetry's receivers, processors and exporters map onto them one to one. Metaphors like stops or termini would make every spec and error message harder to read for little gain
- **A hard break, no transition.** The old kinds are not served next to the new ones; serving both would mean two sets of types, controllers, CRDs and roles to keep in sync. Moving from 0.11 is a migration, described in the operator's README
- **External names stay:** a JetStream stream, the NATS option `stream`, an OpenObserve stream and controller-runtime's manager keep their names

## Consequences

- Breaking for every user: manifests, API clients, file sync files, CLI scripts, Helm values, Services that clients send to, and dashboards and alerts on the `stream` label. Before 1.0 that is a minor version
- A Depot's volumes are new ones, so buffers have to be emptied before migrating
- The upgrade test skips releases before the rename, which it cannot upgrade from
- Earlier decision records keep their wording; "stream" there means a line, "engine" a depot and "manager" the dispatcher

## Alternatives

- **Rename the Kubernetes resources only.** Smallest change, but the code, API and docs would speak of streams while the resources speak of lines
- **Serve the old kinds for a release.** Gentler, but every user would still migrate, a release later, and the transition costs duplicate controllers
- **Keep the metric label `stream`.** Would keep dashboards working, but leave the old name in every query
- **Metaphors for sources, stages and sinks** (boarding, stops, termini): rejected, see above
