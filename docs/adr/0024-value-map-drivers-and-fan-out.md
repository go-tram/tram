# 0024: value_map Gets Drivers and Maps a Key to a List of Values

- **Status:** Accepted; the metrics part is superseded by [0034](0034-component-metrics-are-chosen-per-component.md)
- **Date:** 2026-12-09

## Context

[0013](0013-value-map-driver.md) left `value_map` without a driver until an external store was needed. Two needs have come up together:

- **External tables:** the tenant-to-line table of a routing setup changes often and is written by systems outside Kubernetes. Keeping it in config maps means every link is a Kubernetes object; a key-value store such as NATS KV, which these setups run anyway, suits it better.
- **Several values per key:** a tenant may have several interested lines. Today a key maps to one value; two config maps with different values for one key are refused as a conflict.

A lookup runs per record, ~50,000 times per second in a preprocessing stream at 10,000 requests per second, so a network round trip per lookup is ruled out.

## Decision

- **Concept and driver** ([0004](0004-components-as-concept-and-driver.md)): `driver` is required. `static` holds today's tables (`table`, `table_ref`, config maps); `nats_kv` reads a NATS JetStream key-value bucket. The contract is `valuemap/table`, the drivers are known only to `valuemap/drivers`
- **A key maps to a list; the record is copied per value.** The stage passes a record on once per value, each copy with one value in `target_attr` as a plain string. A single string in a table is a list of one; an empty list is a miss. Everything after the stage works per record and stays unchanged: a second `value_map` keyed by the result, filters, and the sinks, whose routing expressions return one string per record
- **A local copy, never a lookup over the network.** A driver keeps the whole table in memory. `nats_kv` loads the bucket with a key watcher and applies every change as it comes, deletions included; it reloads completely at an interval (`resync`) and after every reconnect. One key per pair, `<prefix>.<source>.<target>`, so adding or removing a link touches one key without read-modify-write
- **Unreachable store: keep the last copy**, report it in metrics, reconnect
- **Ready before the source runs.** Stages may implement `domain.Readier`; the core waits for them before it runs the stream's source and stops waiting when the stream is stopped. `value_map` is ready once its first copy is complete, at most `ready_timeout`; an event that reaches it earlier waits as well. Creating a stage does no I/O, since stages are also created only to validate a stream
- **Config maps merge into a union on request:** `merge: union` next to a `configMapSelector` collects the values of a key over all selected config maps into a sorted list, so a table can keep one config map per link. Without it, a conflict is still an error
- **Metrics are chosen per stream:** the stream's `metrics` gets `lookups` (outcomes and values written, counted per record; off by default) and `tables` (keys, values, staleness, connection and updates of the table; on by default). The factories pass the stream's name and metrics settings to the components

## Consequences

- Breaking: every `value_map` needs `driver` and its options under the driver's name, and the lookup counters need `metrics.lookups: true`. Before 1.0 that is a minor version
- A fanned-out record costs a copy per value in the stage, and its sinks send it once per value. Since a source acknowledges a message only after all sinks, a failure downstream of one copy makes the source redeliver the other copies as well ([0006](0006-at-least-once-delivery.md))
- A table in `nats_kv` is eventually consistent: a change applies when the watcher delivers it, after a reconnect at the latest with the next reload
- Metric data points are copied per data point, so one metric can be split between addresses

## Alternatives

- **An array attribute on the record instead of copies:** every consumer would have to make the copies itself. `get_attr` reads an array as an empty string without an error, the sinks partition a record by one key, and a filter cannot split one record between a shared and a dedicated line
- **A cache filled on a miss, with a TTL (0013):** a lookup on a miss blocks the record on the network, deletions apply only after the TTL, and unknown keys need negative caching. With the whole table in memory and pushed changes, none of this applies; tables of millions of keys would need it again
- **A list per key in the store:** removing one value is a read-modify-write that needs revision checks against concurrent writers
- **Redis first:** NATS is already part of the routing setups; a Redis driver can follow on the same contract
