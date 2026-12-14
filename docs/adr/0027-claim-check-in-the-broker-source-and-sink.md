# 0027: Claim Check in the Broker Source and Sink

- **Status:** Accepted; the claim format and the bucket left out of the claim are superseded by [0028](0028-claims-are-cloudevents.md)
- **Date:** 2026-12-12

## Context

The broker sink publishes the records of one signal and destination as one message. Brokers bound the size of a message (NATS `max_payload`, 1 MB by default; Kafka `message.max.bytes`; AMQP brokers their own) and keep every message on their disk until it is consumed. Large batches, e.g. audit logs with big bodies, either have to be split into many messages (`oversize: split`) or need a broker sized for the data rather than for the messages. The load tests showed NATS disk as the bottleneck long before CPU.

The claim check pattern moves the payload into object storage and sends only a reference through the broker. TRAM already writes object storage through the drivers of the object storage sink.

## Decision

- **An option of the broker source and sink, not a component of its own.** `claim_check` on the sink stores bodies; on the source it fetches them. A separate component pair between TRAM and the broker would need its own wire format, its own delivery semantics and a second hop; inside the broker components, the claim check uses the sink's grouping, compression and acknowledgement and the source's redelivery and rejection as they are
- **Every broker.** The claim lives in the message body, not in headers or properties, which the broker contract does not have (see the broker abstraction). The drivers do not change
- **Per signal and key.** `claim_check.key` holds a CEL expression per signal that returns the key prefix of a record's object, e.g. its tenant. Records are grouped by signal, destination and prefix, so tenants are separated in the bucket and one destination may publish several claims. A signal without an expression stays in the message; there is no default key, so storing data in a bucket is always configured explicitly
- **The object is the body.** OTLP protobuf, compressed with the sink's `compression`, named `<prefix><UUIDv7>.otlp.pb[.gz|.zst]` with content type and encoding set. A consumer reads it exactly like a message body
- **The claim is JSON**, `{"tram.claim":{"key","size","sha256"}}`. It cannot be mistaken for an inline body: OTLP protobuf, gzip and zstd never start with `{`. The source accepts claims and inline bodies on the same subject, so `threshold_bytes` can keep small bodies inline and a claim check can be switched on without draining first. The claim names no bucket or endpoint: the source reads only from the store in its own options
- **Store first, then publish.** All objects of an event are stored, up to 8 at once, before any message of it is published; a failed upload fails the event, which is retried, and nothing is published. A key the store refuses rejects the event
- **The source verifies.** It fetches the object before decompressing and decoding, checks size and SHA-256 against the claim and refuses objects above 256 MiB unread. A missing or corrupt object rejects the message, so the broker's dead-letter handling applies; a store that fails has it redelivered
- **No deletion by TRAM.** A claim may be delivered again and read by several sources, so no single acknowledgement means the object is no longer needed. A bucket lifecycle rule removes objects after the longest time a message can stay in the broker; it also removes objects of events whose publish failed
- **Shared code in the broker layer.** The envelope, the writer and the reader live in `broker/claimcheck`, used by the source and the sink, which do not import each other. The consumer loop the broker source shares with the buffer source gets an optional hook to resolve a body before it is decoded. The object storage contract gets `Reader`, a store that can also `Get`; the `s3` driver implements it

## Consequences

- Message size and broker disk scale with the number of messages, not the data; object storage carries the data. Each message costs an upload and a fetch more, tens of milliseconds against a remote store, so the claim check pays off for large bodies; `threshold_bytes` keeps small ones inline
- A claim is only as durable as its object: a lifecycle rule shorter than the broker's retention turns messages into rejected ones. Documented
- Objects of events that failed after their upload stay until the lifecycle rule removes them
- Consumers other than TRAM need the bucket and have to read the claim; the format is documented
- The object storage sink is unchanged; `Reader` is optional for drivers, and a driver without it cannot serve a source's claim check

## Alternatives

- **A claim check component between TRAM and the broker:** a second hop with its own delivery semantics, and the sink's grouping and the source's redelivery would have to be rebuilt
- **The claim in a header or property:** not every driver has them, and the broker contract deliberately has none
- **Delete on acknowledgement:** loses data when a claim is delivered again or read by several sources
- **One object per message by default, without a key:** simpler, but mixes tenants in the bucket, and a default would store data in object storage without anyone asking for it
- **Objects as OTLP JSON:** readable without tools, but several times larger and different from the message body
- **The bucket in the claim:** lets a producer on the broker make the source read any bucket its credentials reach
