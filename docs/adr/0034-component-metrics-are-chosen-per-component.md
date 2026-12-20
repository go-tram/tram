# 0034: Component Metrics Are Chosen per Component

- **Status:** Accepted
- **Date:** 2026-12-20
- **Supersedes:** the metrics part of [0024](0024-value-map-drivers-and-fan-out.md)

## Context

TRAM records two kinds of metrics. Node metrics are what the core measures around every node, whatever its type: records, bytes and durations. Component metrics are what a component measures itself, like the outcomes of a `sequence_check` stage or the table state of a `value_map` stage.

[0024](0024-value-map-drivers-and-fan-out.md) put the switches for component metrics into the line's `metrics`, next to the node metrics: `lookups` and `tables` for `value_map`. Only `value_map` used them; `sequence`, `sequence_check` and `transform` recorded their metrics always. Fields on the line for every component scale badly: a line can set them without having the component, two stages of one type cannot differ, and every new component adds a field to the line.

Setups with many lines pay for every series: a test setup with about 1,600 lines per instance exported about 180,000 samples per minute, most of them series nobody looked at.

## Decision

- **Node metrics stay on the line,** per kind of node: `records`, `duration`, `bytes`, `request_size` and `labels`
- **Component metrics are chosen at the component:** the source, every stage and every sink get an optional `metrics` object that turns groups of the component's own metrics on or off by name. Groups left out keep the component's default
- **Groups, not metric names:** a component bundles its metrics into groups, like `markers` of the `sequence` stage or `tables` of the `value_map` stage. Names in the configuration stay stable when a metric is renamed, and one switch covers what is read together
- **Off by default,** so a line records only what it asks for. The `sequence_check` stage is the exception: its `outcomes` and `waiting` are the evidence the stage exists for, and a check that records nothing unless asked would look like one that sees nothing
- **Unknown groups are refused,** like unknown fields of `spec`: a group the component does not have, or any group for a component without metrics of its own
- **A group that is off gets a meter that records nothing.** The component builds its instruments the same either way; it declares its groups with their defaults, and the stage factory lists them to check the configuration
- **Hard break:** `lookups` and `tables` leave the line's `metrics` and become groups of the `value_map` stage; `tables` is off by default now

Groups at the start: `sequence` has `numbers`, `markers` and `keys`; `sequence_check` has `outcomes` and `waiting`; `transform` has `failures`; `value_map` has `lookups` and `tables`.

## Consequences

- Lines that relied on the metrics of `sequence` or `transform` stages or on the table metrics of `value_map` stages need the groups set on those stages. A line that still sets `metrics.lookups` or `metrics.tables` is refused by the API; the file sync ignores the fields and the Kubernetes API server prunes them with a warning, so those lines run without the metrics until the fields move to the stage
- Changing a component's `metrics` changes only that component's spec, so only the parts of the line built from it are rewired
- The documentation separates the two: node metrics in the metrics guide, component metrics with each component, and one table of all groups
- A new component with metrics of its own declares its groups and is listed in its factory. The object storage metrics follow the same pattern: the `object_storage` sink and the `broker` source and sink with `claim_check` have `operations`, `durations` and `sizes`, all off, as the histograms add a series per bucket

## Alternatives

- **Fields on the line per component** (0024). Simple for one component, but allows switches without the component and cannot tell two stages of one type apart
- **One switch per component, without groups.** Simpler, but a `sequence` stage whose markers are worth watching would also record a series per key signal and the key gauge
- **Metric names as keys.** Precise, but ties the configuration to names that differ between OpenTelemetry and Prometheus and may change
