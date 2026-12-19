# 0032: Line Labels and Bytes in Metrics

- **Status:** Accepted
- **Date:** 2026-12-19

## Context

A setup with many tenants often builds one line per tenant and destination: a router of a customer, say, with a line each for its logs, metrics and traces, and one for each internal destination. The lines of many routers share one instance, so neither the pod nor the namespace says which router a series belongs to. The `line` label names the line, and the router only shows in it by a naming convention that queries have to parse with `label_replace`.

What a router costs is mostly what it delivers, in bytes as much as in records. TRAM counted records, but no bytes: the network counters of a pod mix every line it runs, and the request sizes of sources say nothing about what sinks send.

## Decision

- **A line may label its metrics.** `metrics.labels` is a map of label names to values. TRAM adds them to every metric of the line: the core's (`tram_node_*`, `tram_source_request_size_bytes`) and the components' (`sequence`, `sequence_check`, `transform`, `value_map`). The labels reach the components through the `LineContext` the factories already pass on, so a component that builds its labels with `metrics.WithNode` carries them without code of its own
- **The labels are checked.** At most 16, names as Prometheus allows them without a leading `__`, values of at most 256 bytes, and none of TRAM's own labels (`line`, `node`, `kind`, `signal`, `outcome`, `encoding`, `body`, `op`), which a line label would otherwise replace. The core refuses a line with invalid labels; the `Line` CRD checks the same rules with CEL, so `kubectl apply` already refuses them
- **`tram_node_bytes_total` counts the bytes a node received.** It is the size of the event's OTLP data encoded as protobuf without compression, per signal, measured by the core around every node like the records. It is on for sinks by default and off for sources, whose sizes `tram_source_request_size_bytes` already has, and stages; `metrics.bytes` switches it per kind of node like `records`
- **Labels are part of the metrics settings.** They are compared like the other settings, so changing them rewires the stages and sinks and keeps the source running

## Consequences

- What a router delivered over all its lines is `sum by (router_id) (rate(tram_node_bytes_total{kind="sink"}[5m]))`, the same query for lines in a shared instance and in an instance of their own
- Labels add no series, since a line has one value per label; they add bytes to each series
- The bytes are the data's volume, not what went over the network: a sink's compression, its protocol and its retries are not in them. They stay the same when a sink's compression changes, so they compare destinations and customers fairly
- `proto.Size` costs about a quarter of encoding the data and allocates nothing, roughly 1 GB/s per sink on one core
- The series with the old labels of a line whose labels changed stay at their last value until TRAM restarts, like series of nodes that stop being measured

## Alternatives

- **Copy the labels of the `Line` resource.** The dispatcher could copy selected labels of the resource, e.g. everything under a prefix. Rejected: it only works with Kubernetes, not with the API or the file sync, and Kubernetes label names (`tram.io/router.id`) are no Prometheus label names, so they would need a mapping of their own
- **An info metric per line.** `tram_line_info{line, router_id}` joined in queries with `group_left`. Rejected: every query needs the join, some Prometheus-compatible stores handle joins poorly, and component metrics would still lack the labels
- **Bytes as sent, per sink.** Each sink driver could count what it writes after compression. Rejected for now: every driver needs code of its own, and the number changes with compression and protocol. It can come later as a metric of its own if network costs matter
