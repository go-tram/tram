# 0036: Failed Markers Are Sent in Batches

- **Status:** Accepted
- **Date:** 2026-12-20
- **Amends:** [0035](0035-markers-are-retried-until-sent.md)

## Context

With [0035](0035-markers-are-retried-until-sent.md), markers survive an outage of their path, but after it they were sent one by one, each waiting for the stages and sinks after the sequence stage. Behind a batch stage, every marker waits for its batch to be flushed. In a chaos test with Solace unreachable for five minutes, each hub pod held about 1,700 markers and sent about three per second afterwards: draining took eight minutes, and the numbers of about 530 markers counted as `late` instead of `burned`, as they arrived after the check's `gap_timeout`. The data itself had recovered after two minutes.

## Decision

- **Alone while the path works:** a marker is sent on its own as soon as it is queued, as before
- **Together after a failure:** a marker that fails, and every marker queued while the path is down, waits in a pending list. Each retry sends the list as events of up to `marker_batch_bytes` (default 1 MiB), so a batch stays below the limits further down, like the `max_bytes` of a batch stage or a broker's message size
- **Split on rejection:** a rejected batch is split in halves until the marker that cannot pass is alone; only that one counts as failed
- **Bounds in events and bytes:** `marker_queue` bounds the events of markers queued and pending together, `marker_queue_bytes` optionally their encoded size; whichever is reached first drops further markers. Bytes let the bound follow the memory of the pod, whatever size a marker has. The gauge `tram_stage_sequence_markers_queued` counts queued and pending markers
- **Encoded bytes:** both bytes options count the encoded size, like `max_bytes` of a batch stage; in memory the markers take about two to three times as much

## Consequences

- After an outage the waiting markers arrive in a few events within seconds, so their numbers count as `burned`, and the check settles as soon as the data recovered
- If a stage further down splits a batch and only parts of it pass, the whole batch is sent again: the check counts the markers that arrived twice as `duplicate`, within at-least-once
- Markers of different keys share an event; the stages and sinks after the sequence stage route and split it like any event with several resources
