# 0035: Markers Are Retried Until Sent

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

Burn markers ([0029](0029-sequence-numbers-per-key-and-epoch.md)) and close markers ([0030](0030-close-markers-end-an-epoch.md)) travel the same path as the data: the stages and sinks after the sequence stage, a broker, and with a claim check an object storage. When an event fails because that path is down, its burn marker fails for the same reason.

The stage sent a marker up to three times, one, two and four seconds apart, and then gave up on it. Every outage longer than a few seconds turned burned numbers into lost ones. In a chaos test with the object storage of a claim check unreachable, 3,085 burn markers were sent, 24 failed after their attempts and 1,723 were dropped because the queue filled while each marker took its attempts; the numbers of the 1,747 counted as lost, although every event behind them had been refused to its client and sent again.

## Decision

- **Retried until sent:** a marker that fails is retried, with a wait growing from one to ten seconds, until it is sent or the stage stops. A rejected marker is not retried; retrying cannot change a rejection
- **In order:** the markers behind the one retried wait. While the path is down every marker would fail, and the check sees them in the order of their failures
- **Bounded queue, `marker_queue`:** events of markers waiting to be sent, 1,024 by default. Beyond it markers are dropped and their numbers stay gaps, as before. Size it as failed events per second times the outage to bridge, at about 2 to 4 KB per marker
- **Visible:** the gauge `tram_stage_sequence_markers_queued` in the `markers` group shows the queue filling during an outage and draining after it
- **Stopping stays bounded:** a stopping stage sends the marker it was retrying and the queued ones once each, and its close markers up to three times, within the ten seconds it waits for events in flight
- **One marker per event,** no ranges: each marker carries the attributes of its event, so routing and queries treat it like the event

## Consequences

- An outage of the path no longer turns burned numbers into lost ones, as long as the queue holds the markers of the outage
- Markers arrive after the path is back, up to ten seconds later, and before the check's `gap_timeout` only if the outage is shorter; a marker arriving later counts its number as `late` instead of `burned`. A `gap_timeout` longer than the outages to bridge keeps them `burned`
- `failed` now means rejected, or not sent before the stage stopped; `dropped` means the queue was full
- Memory grows with the queue during an outage, bounded by `marker_queue`

## Alternatives

- **More attempts or a longer backoff:** still a limit an outage can exceed, and the right limit depends on the setup
- **Ranges of burned numbers in one marker:** fewer markers, but a marker would no longer carry the attributes of one event, and queries per event get harder
- **Persisting markers:** survives restarts too, but needs storage in every line with a sequence stage; a restart starts new epochs anyway
