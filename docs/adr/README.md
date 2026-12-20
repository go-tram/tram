# Architecture Decisions

This directory records the decisions that shape TRAM, as Architecture Decision Records (ADRs): what was decided, why, and what follows from it. The documentation describes how TRAM behaves; the records explain why it behaves that way and which alternatives were turned down, so a later change can tell a deliberate trade-off from an oversight.

| ADR | Decision | Status |
|-----|----------|--------|
| [0001](0001-record-architecture-decisions.md) | Record architecture decisions | Accepted |
| [0002](0002-otlp-as-the-data-model.md) | OTLP as the data model of the core | Accepted |
| [0003](0003-ports-and-adapters.md) | Ports and adapters | Accepted |
| [0004](0004-components-as-concept-and-driver.md) | Components as concept and driver | Accepted |
| [0005](0005-events-are-read-only.md) | Events are shared and read-only | Accepted |
| [0006](0006-at-least-once-delivery.md) | At-least-once delivery without deduplication | Accepted |
| [0007](0007-synchronous-delivery-and-backpressure.md) | Synchronous delivery and backpressure | Accepted |
| [0008](0008-requests-accepted-or-refused-as-a-whole.md) | Requests are accepted or refused as a whole | Accepted |
| [0009](0009-no-authentication-in-tram.md) | No authentication or authorization in TRAM | Accepted |
| [0010](0010-one-stream-state-last-write-wins.md) | One set of streams, the last write wins | Superseded by 0018 |
| [0011](0011-transform-stage.md) | Transform stage with a CEL driver, attributes only | Accepted |
| [0012](0012-object-storage-sink.md) | Object storage sink with S3 as its first driver | Accepted, partly built |
| [0013](0013-value-map-driver.md) | A driver for value_map only when needed | Superseded by 0024 |
| [0014](0014-releases-from-conventional-commits.md) | Releases from Conventional Commits | Accepted |
| [0015](0015-persistence-between-streams.md) | Streams keep nothing on disk; buffers connect two streams | Accepted |
| [0016](0016-request-size-limit-at-the-source.md) | Limit the request size at the source, decompressed | Accepted |
| [0017](0017-parallel-stream-operations.md) | Operations on different streams run in parallel | Accepted |
| [0018](0018-resources-own-their-streams.md) | Stream resources own their streams | Accepted |
| [0019](0019-tap-running-streams.md) | Tap running streams in the core, outside their spec | Accepted |
| [0020](0020-manager-web-ui.md) | A web UI in the manager that acts as its user | Accepted, sign-in superseded by [0022](0022-oauth2-proxy-signs-in-to-the-ui.md) |
| [0021](0021-ui-proxies-the-kubernetes-api.md) | The UI reads and writes through a proxied Kubernetes API | Accepted |
| [0022](0022-oauth2-proxy-signs-in-to-the-ui.md) | An oauth2-proxy signs users in to the UI | Accepted |
| [0023](0023-component-reference-from-go.md) | The Go specs are the source of the component reference | Accepted |
| [0024](0024-value-map-drivers-and-fan-out.md) | value_map gets drivers and maps a key to a list of values | Accepted; metrics part superseded by 0034 |
| [0025](0025-lines-depots-and-the-dispatcher.md) | Streams become Lines, Engines Depots, and the Manager the Dispatcher | Accepted |
| [0026](0026-encrypt-fields-as-one-sealed-attribute.md) | Encryption seals the listed fields into one attribute | Accepted |
| [0027](0027-claim-check-in-the-broker-source-and-sink.md) | Claim check in the broker source and sink | Accepted, claim format superseded by [0028](0028-claims-are-cloudevents.md) |
| [0028](0028-claims-are-cloudevents.md) | Claims are CloudEvents | Accepted |
| [0029](0029-sequence-numbers-per-key-and-epoch.md) | Sequence numbers per key and epoch | Accepted |
| [0030](0030-close-markers-end-an-epoch.md) | Close markers end an epoch | Superseded by 0031 |
| [0031](0031-close-markers-take-the-next-number.md) | Close markers take the next number | Accepted |
| [0032](0032-line-labels-and-bytes-in-metrics.md) | Line labels and bytes in metrics | Accepted |
| [0033](0033-brokers-fail-fast-while-unreachable.md) | Brokers fail fast while unreachable | Accepted |
| [0034](0034-component-metrics-are-chosen-per-component.md) | Component metrics are chosen per component | Accepted |
| [0035](0035-markers-are-retried-until-sent.md) | Markers are retried until sent | Accepted |
| [0036](0036-failed-markers-are-sent-in-batches.md) | Failed markers are sent in batches | Accepted |
| [0037](0037-a-hot-swap-replaces-only-changed-nodes.md) | A hot swap replaces only changed nodes | Accepted |

## Writing a Record

Add a decision that is hard to reverse, changes a contract (configuration, API, delivery semantics, metrics) or turns down an obvious alternative. Smaller choices belong in the pull request.

- Copy the structure of an existing record into `NNNN-short-title.md`, with the next free number, and add it to the table above and to the navigation in `docs/zensical.toml`
- **Status:** `Proposed` while it is discussed, `Accepted` once decided (`Accepted, not built` until it is implemented), `Superseded by NNNN` when a later record replaces it. Records are not deleted or rewritten; a changed decision gets a new record
- **Date:** when the decision was made. Records 0002 to 0015 were written down on 2026-11-23 for decisions made before; their dates are those of the decision where it is known
- Keep them short: context, decision, consequences, and the alternatives that were turned down
