# 0030: Close Markers End an Epoch

- **Status:** Superseded by [0031](0031-close-markers-take-the-next-number.md)
- **Date:** 2026-12-19

## Context

A sequence check sees a gap only once a higher number of its epoch arrives ([0029](0029-sequence-numbers-per-key-and-epoch.md)). Numbers lost at the end of an epoch stay invisible: when a key goes quiet, the instance that numbered it stops, or the stage forgets its counter, no higher number ever follows. The same holds for an epoch none of whose numbers arrived. A new epoch of the same key does not end the old one either: several instances number a key at the same time, each in an epoch of its own.

Only the sequence stage knows where an epoch ends, and it knows it at three moments: when it stops (the line stops, or its stages are replaced), when `idle_ttl` forgets a counter, and when `max_keys` does.

## Decision

- **A close marker per epoch, when it ends.** With `close_markers`, the sequence stage sends one log record per key at each of the three moments above. It carries the epoch and `tram.seq.last`, the last number of the epoch, but no number of its own, no count and no body. Its other attributes, its resource and its scope are those of the first record of the epoch's first event, so routing and validation further down treat it like the key's data. Its time is the time it is sent, a nanosecond apart from the other markers sent with it, since backends like Loki keep only one of several records with the same time and body in a stream
- **No periodic heartbeat.** A gap at the end of an epoch is hidden only as long as no later number of the epoch follows, and none follows once the epoch ends. A periodic marker would only report a quiet key earlier, at a cost per key and interval; `idle_ttl` ends the epochs of quiet keys, and with them sends their close markers, after a time of the user's choosing
- **One event at a stop.** The markers of all epochs go out in one event; batch stages and sinks split it by size and destination as they do with data. Nodes stop top-down, so the stage's children still run when it stops. It first waits, up to ten seconds, for the events it is still passing on, and sends the burn markers still queued, so the last numbers are numbered, burned or delivered before the epoch is closed. Markers of forgotten counters go through the queue of the burn markers
- **Only logs**, as with burn markers: a marker data point or span would change the data of receivers that do not know it. `close_markers` needs `key.logs`
- **The check expects every number up to the last.** A close marker marks the numbers after the highest seen, up to `tram.seq.last`, missing; they count as lost after `gap_timeout`, as any other gap. A close marker arriving again changes nothing
- **The check knows when an epoch began.** The epoch is a UUIDv7, so its time says when the sequence stage created it. If that is later than the check's own start, the check saw the epoch from its beginning: its first number is 1, and numbers below the first that arrived are missing, not `before_start`. This makes a lost first number visible, and a close marker of an epoch of which no number arrived reports all its numbers as lost. A minute of margin covers clocks that differ between instances. With an `idle_ttl` of its own, the check applies this only to epochs created within that TTL: an older epoch it does not know may be one it forgot, whose numbers it already counted. An epoch that is no UUIDv7 is checked from the first number seen, as before
- **Counted.** The sequence stage counts close markers by outcome (`sent`, `failed`, `dropped`), the check counts the close markers it saw

## Consequences

- Losses at the end of an epoch and whole lost epochs become visible, as long as their close marker arrives
- A hard stop (a killed process, a lost node) sends no close markers; the epochs it ends stay open. The events in flight at that moment were not accepted and are sent again, so this hides only losses further down that happened right before
- A quiet key is checked to its end only when its epoch ends: with `idle_ttl: 0s`, at the next stop of the instance
- The stage keeps a copy of a record's attributes, resource and scope per counter, without the body
- Close markers reach every destination of the line, like burn markers; a consumer that checks numbers on its own reads `tram.seq.last` the same way
- A failed event whose burn marker cannot be sent before a close marker now counts as lost instead of staying invisible

## Alternatives

- **A periodic heartbeat per key with the highest number:** detects gaps at the end of a quiet key sooner, but sends a record per key and interval; `idle_ttl` gives the same per key when wanted
- **A marker when a key has been quiet for a while, without ending the epoch:** the same detection as `idle_ttl` with a marker, but a second timer per key and a second meaning next to the end of an epoch
- **The highest number in a shared store, read by the check:** sees whole lost sequences even when their markers are lost too, and survives a hard stop, but needs shared state, and the check would have to know which keys its destination should receive
- **A new epoch of a key closes its previous one:** wrong with several instances, whose epochs of a key run at the same time
- **Closing with the number attribute:** a close marker carrying `tram.seq.number` would count that number as arrived, though it may be the one that was lost
