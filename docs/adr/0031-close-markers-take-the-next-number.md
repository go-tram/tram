# 0031: Close Markers Take the Next Number

- **Status:** Accepted
- **Date:** 2026-12-19
- **Supersedes:** [0030](0030-close-markers-end-an-epoch.md)

## Context

[0030](0030-close-markers-end-an-epoch.md) introduced close markers: when an epoch ends, the sequence stage sends one log record per key, so numbers lost at the end of an epoch become visible. The marker carried `tram.seq.last`, the last number of the epoch, and no number of its own.

That made the marker a third kind of record. The sequence check needed logic of its own for it, and every query that looks for gaps in a destination had to learn it too: the SQL query had to add `last + 1` as a number, LogQL needed a query of its own for the end of an epoch, and the existing gap queries had to leave the markers out. A customer's gap query that worked before did not see the end of an epoch without changes.

0030 rejected closing with the number attribute, because a marker carrying the last number would count that number as arrived, though it may be the one that was lost. A marker that takes the next number has no such problem.

## Decision

- **The close marker takes the epoch's next number.** It carries the epoch, `tram.seq.number`, the number after the last of the epoch, and `tram.seq.closed: true` (`closed_attr`), but no count and no body. Since the epoch ends, the number is never given to an event. As the highest number of its epoch, it reveals the numbers lost before it like any later number does, to the sequence check and to any query that looks for gaps
- **The check counts it as `closed`.** The marker's number is an outcome of its own, like `burned`, not `ok`; a marker sent again is a `duplicate`, one arriving after its number counted as lost is `late`. The check needs no other logic for it, and no metric of its own: `tram_stage_sequence_check_closes_total` and `last_attr` are gone
- **Everything else stays as in 0030:** when the markers are sent, what they copy, one event at a stop, logs only, the epoch's UUIDv7 time telling the check whether it saw the epoch begin, and `tram_stage_sequence_close_markers_total` in the sequence stage

## Consequences

- Gap queries in a destination find losses at the end of an epoch without changes; only queries for duplicates and incomplete numbers leave markers out, by `tram.seq.count`, as they do for burn markers
- A burn marker and a close marker are the same shape: a number and a flag
- Every ended epoch adds one number, counted as `closed` by the check and not in `tram_stage_sequence_numbers_total`
- A close marker sent twice, e.g. after a sink failed part of an event and it was sent again, counts as a `duplicate`
- A hard break against 0.17.0: `last_attr` and `tram.seq.last` are replaced by `closed_attr` and `tram.seq.closed`, and `tram_stage_sequence_check_closes_total` is removed

## Alternatives

- **Keep `tram.seq.last` (0030):** works, but every consumer that checks numbers has to learn a third kind of record
- **The last number with a flag:** counts the last number as arrived, though it may be the one that was lost
