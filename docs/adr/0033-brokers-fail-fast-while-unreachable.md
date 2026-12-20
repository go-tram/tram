# 0033: Brokers Fail Fast While Unreachable

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

A Broker Sink holds each event in memory until the broker has acknowledged its messages. While the broker cannot be reached, that time is what the driver spends finding out, and the memory a Depot needs grows with it: events per second times how long each one waits.

The AMQP driver opened a lost connection on the next message, under a lock that ignored the callers' deadlines, with a connect timeout of 10 seconds. In a network partition, where packets are dropped instead of refused, every message tried again in turn: each held its slot of `max_pending`, its batch and the request behind it for up to 10 seconds, and the next waited behind it. A chaos test that cut a Depot off from its AMQP broker for five minutes ran every replica of the ingest Line out of memory within two minutes, and the restarted replicas again within seconds, as clients retried. A shorter `delivery_timeout` at the OTLP source did not help: it ended the requests, not the sends waiting behind the lock.

The NATS driver already failed at once while disconnected, as it buffers nothing then. The Kafka driver bounds what it buffers with `max_pending`, and its client reconnects on its own.

## Decision

- **One attempt at a time, independent of the callers.** The AMQP driver opens a connection in the background; callers wait for the attempt only as long as their context allows, and never behind a lock
- **Fail fast after a failed attempt.** Once an attempt failed, every publish and attach fails at once with `broker.ErrUnavailable` until the next attempt: 1 second later at first, doubled after each further failure up to 30 seconds. Callers do not wait for a retry attempt at all
- **A short wait after a lost connection.** After a connection that worked is lost, callers wait up to half a second for the attempt to open it again, so a broker that restarts costs no errors; while a Line starts, the first attempt is waited for as long as the caller's deadline allows
- **A silent connection counts as lost.** When the broker settles no message within the send timeout of 10 seconds, the connection is closed and opened again: a partition leaves it open on both sides, and without this every send would wait out its timeout on it
- **One error for an unreachable broker.** `broker.ErrUnavailable` marks a failure where a later publish may succeed. The NATS driver wraps its disconnected errors in it too

## Consequences

- While an AMQP broker is unreachable, events fail in milliseconds and the OTLP source answers `503` with `Retry-After` at once; the memory of a Depot stays at its level without traffic, and the clients hold the data until the broker is back
- The first seconds of a partition still cost up to one send timeout for the messages in flight, at most `max_pending` per sink
- A broker that comes back is found within the current backoff, at most 30 seconds later
- A single message the broker takes longer than 10 seconds to settle now also reopens the connection, which fails the other messages in flight on it; their events are retried
- NATS keeps its behaviour; a connection cut without either side noticing is still found only by its pings. Kafka keeps its client's reconnects, bounded by `max_pending`

## Alternatives

- **Only a shorter `delivery_timeout`.** Tested in the cluster: the requests ended sooner, the sends behind the lock did not, and the Depots ran out of memory as before
- **A lower `max_pending`.** Bounds the memory, but per Line and only by tuning each one, while the cause, waiting for a broker known to be gone, stays
- **A limit of bytes in flight at the source.** Still useful as a second guard, but it would turn a broker outage into `503`s only once memory is already high. Left for later
