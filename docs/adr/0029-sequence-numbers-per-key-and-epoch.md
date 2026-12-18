# 0029: Sequence Numbers per Key and Epoch

- **Status:** Accepted
- **Date:** 2026-12-18

## Context

A long-running test of a tenant routing setup can check that every router receives only the data of its tenants: a validation stage rejects records of other tenants. It cannot check that a router receives *all* of them. Node metrics count records per line, not per tenant, and comparing counts across lines breaks as soon as one line fans out, filters or batches. What is missing is a way to see, per tenant, that an event was lost, delivered twice or out of order somewhere between two points of a setup, across lines, brokers and restarts.

## Decision

- **Two stages.** `sequence` numbers the events, `sequence_check` checks the numbers. The check is a stage of its own so it can sit at the end of another line, after brokers, and report through metrics like everything else
- **A number per event and key, not per record.** A CEL expression per signal returns the key of a record, e.g. the tenant. Every event gets one number per signal and key it holds; all its records of the key carry the number, the epoch and `tram.seq.count`, how many records of the key the event holds. Numbers per record would cost a counter step per record and detect the same losses; the count lets the check add up the records of a number that a sink split over several events, and recognise records that arrived twice
- **Every signal counts on its own**, since the signals of one tenant usually go to different destinations
- **The epoch is a UUIDv7 per key**, created with the key's counter: when the key is seen first, after a restart, or after the stage forgot the counter. A number never repeats within an epoch, so the epoch alone identifies a sequence, the check needs no key, and forgetting a counter is safe. UUIDv7 needs no coordination between instances and sorts by creation time
- **Counters stay in memory.** A restart starts every key in a new epoch, which the check sees as a new sequence. Persisting counters would only help against losses right before a restart
- **Several instances count independently.** A key has one epoch per instance at a time. The numbers order the events of one instance, not of a key across instances
- **Forgetting counters is optional.** `idle_ttl` and `max_keys` are off by default: a tenant with one audit log a day keeps its counter. They exist for keys from untrusted data
- **The check records after the event passed.** It passes the event on first and records the numbers only once its subscribers accepted it, so a redelivery after a failed sink is no duplicate. A number missing for longer than `gap_timeout` is lost; an epoch is checked from the first number the check sees of it, so a check that starts amid a sequence reports nothing before it as lost
- **Failed events burn their numbers.** An event that fails after the sequence stage is sent again by its client or broker and numbered anew; the check sees the old numbers as lost. The stage logs and counts such numbers, so they can be told apart from losses
- **`celentry` moves to `internal/adapters/celentry`**, since stages now evaluate CEL per record like the sinks do, and stages must not import sinks. The shallow copies of records with attributes of their own go to `internal/adapters/otlpcopy`

## Consequences

- A setup can measure losses, duplicates and reordering per tenant end to end, with one stage at the start and one at the end
- Three attributes are added to every keyed record; they travel to the destination unless a transform stage removes them
- The check has to see every event of an epoch: a line with several instances needs the events of a key routed to one instance, e.g. by broker partitions
- Losses at the end of an epoch, right before a restart, stay undetected
- A client retry before the sequence stage is a new event to it, not a duplicate
- The check's memory grows with the epochs it tracks; every restart of the sequence stage adds one per key unless `idle_ttl` forgets idle ones

## Alternatives

- **One epoch per instance instead of per key:** forgetting a counter would restart a key at 1 within the same epoch, indistinguishable from a duplicate
- **Epoch as a timestamp or an integer from a lease:** a timestamp needs the instance to be unique, a lease needs shared state; a UUIDv7 needs neither
- **Numbers per record:** exact per record, but a counter step per record, and the same losses become visible per event
- **Deterministic numbers from the broker, e.g. the JetStream sequence:** stable across retries, but per stream or partition, not per tenant, and only behind a broker source
- **Count comparison per key and time window instead of numbers:** robust against retries, but says nothing about duplicates or order and needs aligned windows on both ends
- **A global order per key:** needs coordination between instances, e.g. a single writer per key; out of scope
