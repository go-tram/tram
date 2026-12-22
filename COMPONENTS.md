# Components Documentation

This document provides detailed documentation for all implemented sources, stages, and sinks in TRAM.

## 🗺️ How Components Fit Together

A line is a tree of components: exactly one **source** at the root, which receives or produces events, any number of **stages**, which filter, check, change or merge them, and **sinks** as the leaves, which deliver them. Every component names the one it receives from in `from`, so a line can branch: each branch gets the same events and handles them on its own. See [Lines](docs.md#core-concepts) for how a line runs.

```mermaid
flowchart LR
    src(["source<br/>otlp, broker, buffer, generator"]) --> s1["stage<br/>validation"]
    s1 --> s2["stage<br/>filter"] --> s3["stage<br/>value_map, encryption"] --> s4["stage<br/>batch"] --> k1(["sink<br/>broker"])
    s1 --> k2(["sink<br/>otlp"])
    src --> k3(["sink<br/>buffer, debug"])
```

## 📋 All Components

| Component | Kind | Drivers | Signals | Holds events back | State on disk | Performance |
|-----------|------|---------|---------|-------------------|---------------|-------------|
| [`broker`](#broker-source) | source | `nats`, `kafka`, `amqp` | one per source (`signal`) | – | – | ✓ |
| [`buffer`](#buffer-source) | source | `sqlite` | all | – | reads the queue | ✓ |
| [`generator`](#generator-source) | source | – | empty events | – | – | – |
| [`otlp`](#otlp-source) | source | – | all | – | – | ✓ |
| [`batch`](#batch-stage) | stage | – | all | up to `timeout` | – | ✓ |
| [`decryption`](#decryption-stage) | stage | `local`, `stackit-kms` | all | – | – | ✓ `local` |
| [`delay`](#delay-stage) | stage | – | all | for `delay` | – | – |
| [`encryption`](#encryption-stage) | stage | `local`, `stackit-kms` | per signal (`fields`) | – | – | ✓ `local` |
| [`filter`](#filter-stage) | stage | `cel` | per signal | – | – | ✓ |
| [`noop`](#no-op-stage) | stage | – | all | – | – | ✓ |
| [`sequence`](#sequence-stage) | stage | – | per signal (`key`) | – | – | ✓ |
| [`sequence_check`](#sequence-check-stage) | stage | – | all | – | – | ✓ |
| [`transform`](#transform-stage) | stage | `cel` | per signal | – | – | ✓ |
| [`validation`](#validation-stage) | stage | `cel` | per signal | – | – | ✓ |
| [`value_map`](#value-map-stage) | stage | `static`, `nats_kv` | all | – | – | ✓ |
| [`broker`](#broker-sink) | sink | `nats`, `kafka`, `amqp` | per signal (`destination`) | – | – | ✓ |
| [`buffer`](#buffer-sink) | sink | `sqlite` | all | – | writes the queue | ✓ |
| [`debug`](#debug-sink) | sink | – | all | – | – | – |
| [`noop`](#no-op-sink) | sink | – | all | – | – | – |
| [`object_storage`](#object-storage-sink) | sink | `s3` | per signal (`object_key`) | – | – | – |
| [`otlp`](#otlp-sink) | sink | – | all | – | – | ✓ |

- **Holds events back:** the caller waits while the stage holds an event, which counts toward the [Hold Times](#hold-times) a line may add up.
- **State on disk:** everything else works in memory; only a buffer keeps events on the instance's disk, between two lines. See [Buffers](#buffers).
- **Performance:** the component's page shows its measured costs; see [Benchmarks](BENCHMARK.md) for complete lines.

## 🧭 Which Component for What

| To … | Use |
|------|-----|
| receive OTLP from SDKs, agents or a Collector | [`otlp` source](#otlp-source), with `header_attributes` for what a proxy in front knows, e.g. the tenant |
| read from or write to NATS, Kafka or AMQP | [`broker` source](#broker-source) and [`broker` sink](#broker-sink) |
| ride out an outage downstream | a [`buffer` sink](#buffer-sink) in one line and a [`buffer` source](#buffer-source) in another; see [Buffers](#buffers) |
| accept or refuse whole requests | [`validation`](#validation-stage), with `on_mismatch: reject` before a batch |
| keep only some records | [`filter`](#filter-stage) |
| change attributes: derive them from others, rename, truncate or delete them | [`transform`](#transform-stage) |
| set an attribute from a table, e.g. tenant → team, or send a copy of a record per value, e.g. to the subjects of several Lines | [`value_map`](#value-map-stage) |
| keep values secret on their way | [`encryption`](#encryption-stage) before the sinks, [`decryption`](#decryption-stage) where they may be read |
| send fewer, larger requests or messages | [`batch`](#batch-stage) before the sink |
| route each record on its own, e.g. per tenant | the `destination` expressions of the [`broker` sink](#broker-sink), or `url_expression` of the [`otlp` sink](#otlp-sink) |
| see what a line does | [`debug` sink](#debug-sink), or `tram test` with test cases; see [Testing a Line](docs.md#testing-a-line) |
| try out how a line is wired | [`generator` source](#generator-source) and [`noop` stage](#no-op-stage) |

## 🔌 Drivers

Some components are a concept with exchangeable technologies: the broker source and sink with NATS, Kafka or AMQP, the buffer with SQLite, encryption and decryption with a local key or a KMS, filter, transform and validation with CEL, value_map with a table in the spec or in NATS KV. Such a component names its technology in `driver` and holds the driver's options under the driver's name; the fields beside them are the component's own and apply to every driver:

```yaml
type: broker
spec:
  driver: nats                  # the technology
  nats:                         # the options of that driver
    url: nats://nats:4222
  destination:                  # the component's own fields, the same for every driver
    logs: "'logs.' + resource.attributes.get_attr('service.name')"
```

Switching the technology changes `driver` and its options; what the component does stays the same. Options of a driver other than the one `driver` names are refused, so a spec cannot name one driver and configure another.

## 🧮 CEL Expressions

The filter, validation and transform stages and the routing expressions of the OTLP and broker sinks are written in [CEL](https://cel.dev). Every one of them has the same functions and reads the data as OTLP protobuf messages, with the field names of the OTLP definitions, e.g. `record.severity_text`, `record.attributes`, `span.name`, `resource.attributes`.

**Functions**, besides standard CEL:

| Function | Returns | Example |
|----------|---------|---------|
| `attr(attributes, 'key')` | the value of the attribute as what it is: a string, bool, int, double or bytes; arrays and key-value lists as their OTLP `AnyValue`; `null` if it is missing | `attr(record.attributes, 'http.status_code') >= 500` |
| `attributes.get_attr('key')` | the string value of the attribute; `""` if it is missing or no string | `'logs.' + resource.attributes.get_attr('service.name')` |
| `is_uuid(value)` | `true` if the string is a UUID in lowercase hex with hyphens, e.g. `0b5e1d2c-3f4a-4b6c-8d9e-0a1b2c3d4e5f`; uppercase, braces or a missing hyphen are `false` | `is_uuid(record.attributes.get_attr('tenant.id'))` |
| `is_identifier(value)` | `true` if the string is at least one character of ASCII letters, digits, `_` and `-`; dots, whitespace and wildcards are `false` | `is_identifier(resource.attributes.get_attr('service.name'))` |
| [string functions](https://github.com/cel-expr/cel-go/blob/master/ext/README.md#strings) | e.g. `lowerAscii`, `upperAscii`, `split`, `replace`, `substring`, `trim`, `indexOf` | `attr(resource.attributes, 'env').lowerAscii() == 'prod'` |

`attr` is the general one: it keeps the type and tells a missing attribute (`null`) from an empty one. `get_attr` suits routing expressions, which build a string anyway.

`is_uuid` and `is_identifier` check a value before it is used, e.g. in a NATS subject, an object key or a URL, where a dot, whitespace or wildcard would change the meaning. They take a string: with `get_attr`, a missing attribute is `""` and so `false`; with `attr`, a missing attribute is `null`, and the expression fails, which rejects the event. They do the same as `matches` with an anchored pattern, e.g. `'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'`, without a regular expression, so they are shorter and cannot be left unanchored by mistake.

**Variables** depend on what an expression looks at:

| Component | Evaluated | `logs` | `metrics` | `traces` |
|-----------|-----------|--------|-----------|----------|
| [Filter](#filter-stage), [Transform](#transform-stage) | per record, data point or span | `resource`, `scope`, `record` | `resource`, `scope`, `metric`, `datapoint` | `resource`, `scope`, `span` |
| [OTLP sink](#routing-by-url), [Broker sink](#broker-sink) | per record, data point or span | as the filter, and `logs` | as the filter, and `metrics` | as the filter, and `traces` |
| [Validation](#validation-stage) | once per event | `logs` (LogsData) | `metrics` (MetricsData) | `traces` (TracesData) |

- `resource` and `scope` are empty messages when the payload has none, so their fields can be read without checks
- `datapoint`'s type depends on the metric's type; a metric without data points has none, and an expression that reads it fails
- Transform statements on `resource.attributes[...]` see only `resource`, those on `scope.attributes[...]` only `resource` and `scope`, see [Transform Stage](#transform-stage)
- The broker sink's `destination` expressions have `partition` (int) as well when it partitions

---

## 📡 Sources

Sources are the entry points of a line that produce or receive data events.

### Available Sources

| Type | Description |
|------|-------------|
| [`broker`](#broker-source) | Receives OTLP data from a message broker through a driver (NATS JetStream, Kafka, AMQP 1.0) |
| [`buffer`](#buffer-source) | Reads a queue on the instance's disk that a Buffer Sink writes, through a driver (SQLite), and delivers it with retries; see [Buffers](#buffers) |
| [`generator`](#generator-source) | Emits empty events at a fixed interval, for testing lines |
| [`otlp`](#otlp-source) | Receives OpenTelemetry Protocol (OTLP) data over HTTP and gRPC, optionally with request headers as resource attributes |

### Broker Source

Receives OTLP data from a message broker chosen by `driver` (driver options under `nats:`, `kafka:`, `amqp:`). Every message is one serialized OTLP `LogsData`, `MetricsData` or `TracesData` — the body the [Broker Sink](#broker-sink) writes, so any producer can feed the source. Bodies compressed with gzip or zstd, e.g. by a sink with [`compression`](#broker-compression), are decompressed first. The broker is set up outside TRAM; the source creates or updates only its consumer.

**Type:** `broker`

<!-- reference: source/broker -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The broker: `nats` (NATS JetStream), `kafka` (Apache Kafka and compatible brokers) or `amqp` (AMQP 1.0, e.g. ActiveMQ Artemis, RabbitMQ 4, Solace, Azure Service Bus) |
| `signal` | string | Yes | - | What every message holds: `logs`, `metrics` or `traces`. Messages name no signal themselves, so a source reads one signal; read several with one source each |
| `workers` | int | No | `1` | Number of messages processed concurrently (1-10000) |
| `partition` | object | No | - | Reads the partition of a key from data a Broker Sink spread over partitions, see its fields below |
| `claim_check` | object | No | - | Fetches the objects that claims of a Broker Sink's claim check point to. Messages without a claim are read as before |
| `amqp` | object | With `driver: amqp` | - | Options of the `amqp` driver, see below |
| `kafka` | object | With `driver: kafka` | - | Options of the `kafka` driver, see below |
| `nats` | object | With `driver: nats` | - | Options of the `nats` driver, see below |

**Fields of `partition`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `count` | int | Yes | - | Number of partitions, from 1 to 1024, as in the Broker Sink that wrote the data |
| `key` | string | Yes | - | The key whose partition the source reads, e.g. a tenant. `{partition}` in the options of the driver is replaced by its partition |

**Fields of `claim_check`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The object storage: `s3` (AWS and S3-compatible stores). Its options go under its name, as in the Object Storage Sink, and name the bucket the sink stores into |
| `timeout` | string | No | `5s` | Timeout for each fetch as a Go duration. Use 0s for no timeout |

**Options of the `amqp` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `url` | string | Yes | - | Broker URL, `amqp://host:5672` or `amqps://host:5671` |
| `username` | string | With `password` | - | User name for SASL PLAIN, together with `password`; without both, the connection uses SASL ANONYMOUS. In a `Line` resource, take it from a secret with `valueFrom.secretKeyRef` |
| `password` | string | With `username` | - | Password for SASL PLAIN, together with `username`. In a `Line` resource, take it from a secret with `valueFrom.secretKeyRef` |
| `insecure_skip_verify` | bool | No | `false` | Skip the verification of the broker's certificate with `amqps`, for tests only |
| `address` | string | Yes | - | Address to read, e.g. a queue. Its form depends on the broker: a queue name on ActiveMQ Artemis and Solace, `/queues/<name>` on RabbitMQ 4 |

**Options of the `kafka` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `brokers` | []string | Yes | - | Seed brokers, `host:port` |
| `tls` | object | No | - | Connect with TLS and the system's certificate authorities; `insecure_skip_verify: true` skips the verification, for tests only |
| `sasl` | object | No | - | Authenticate with SASL, see its fields below |
| `topic` | string | Yes | - | Topic to read, from all its partitions |
| `group` | string | Yes | - | Consumer group. Sources that share it split the partitions; the group's committed offsets are where a source continues |

**Fields of `tls`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `insecure_skip_verify` | bool | No | - | Skip the verification of the broker's certificate, for tests only |

**Fields of `sasl`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `mechanism` | string | Yes | - | The SASL mechanism: `plain`, `scram-sha-256` or `scram-sha-512` |
| `username` | string | Yes | - | User name. In a `Line` resource, take it from a secret with `valueFrom.secretKeyRef` |
| `password` | string | Yes | - | Password. In a `Line` resource, take it from a secret with `valueFrom.secretKeyRef` |

**Options of the `nats` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `url` | string | Yes | - | NATS server URL, e.g. `nats://localhost:4222` |
| `subject` | string | Yes | - | Subject filter of the consumer; wildcards like `logs.*` are allowed |
| `stream` | string | No | - | Stream that holds `subject`. Without it, the stream is looked up by `subject` when the source starts |
| `durable` | string | No | - | Name of a durable consumer. Without it, a temporary consumer is created whenever the source is created |
<!-- /reference -->

??? note "Solace with the AMQP driver"

    Solace PubSub+ brokers speak AMQP 1.0, so they are used through `driver: amqp`; TRAM has no Solace driver of its own, because Solace's Go API needs cgo and TRAM's image is a static binary.

    - Enable the AMQP service of the message VPN. Solace gives each message VPN its own AMQP port, plain text and TLS (`amqps://`); use that port in `url`
    - `username` and `password` are a client username of the message VPN; it needs permission to publish to the addresses of a sink and to consume from the queue of a source
    - A source's `address` is the name of a queue, set up outside TRAM with consume permission for the client username. A retried message is returned as a failed delivery, so the queue's maximum redelivery count and its dead message queue apply. A sink's addresses are queue names, or topics in Solace's AMQP address syntax (e.g. `topic://...`). When publishing to many dynamic topics, set `anonymous_relay: true` so the sink uses one anonymous sender link instead of attaching a link per topic.
    - This combination is not covered by TRAM's automated tests: the Solace container needs a user ID that rootless Podman with the default subordinate ID range cannot map. The AMQP driver is tested against ActiveMQ Artemis; verify against your Solace version before relying on it

**Example:**

```json
{
  "name": "audit-in",
  "type": "broker",
  "spec": {
    "driver": "nats",
    "signal": "logs",
    "workers": 64,
    "nats": {
      "url": "nats://localhost:4222",
      "subject": "audit.logs",
      "durable": "audit"
    }
  }
}
```

??? note "Behavior"

    - A message that is not valid OTLP data of `signal` is rejected and not redelivered. Protobuf does not name its type, so data of another signal may decode without error; keep one signal per subject
    - A body starting with the magic bytes of gzip (`1f 8b`) or zstd (`28 b5 2f fd`) is decompressed before it is decoded; one that does not decompress, or would unpack to more than 256 MiB, is rejected like other invalid data
    - Each message becomes one event. A message is acknowledged once all sinks have accepted it. If passing it on fails, it is redelivered after 5 seconds; data rejected by a stage or sink is rejected for good
    - Delivery is at-least-once, and messages are not processed in order unless `workers` is 1
    - Up to `workers` messages are processed at the same time. The driver buffers only as many messages as there are workers, so no message waits long for a worker while its acknowledgement deadline runs
    - A `batch` stage after the source holds up to `workers` messages, since every message waits for its batch to be delivered before it is acknowledged. To let batches fill up to `max_records` before their `timeout`, set `workers` to at least `max_records` divided by the records per message
    - Stopping or updating the source interrupts waiting for new messages right away; messages being processed are still delivered and acknowledged
    - With `claim_check`, a message holding a claim of the [Broker Sink](#broker-claim-check) is replaced by the object it names, from the bucket in the source's own options, before it is decompressed and decoded; messages without a claim are read as before. An object that is missing, e.g. removed by the bucket's lifecycle rule, or whose size or SHA-256 differs from the claim is rejected, so the broker's dead-letter handling applies; an object above 256 MiB is rejected unread. A store that fails or does not answer within `timeout` has the message redelivered after 5 seconds. Without `claim_check`, a claim is not valid OTLP data and is rejected
    - With `partition`, the source computes the partition of `key` like the [Broker Sink](#broker-partitioning) and replaces `{partition}` in every option of the driver. Without `partition`, the options must not contain it; with it, at least one must
    - **NATS:** the consumer starts at the beginning of the stream. A durable consumer continues where it stopped. Its `MaxAckPending` is twice `workers`, at least 1,000, the JetStream default; the limit applies across all TRAM replicas that share a durable consumer
    - **NATS:** with large messages and many workers, NATS can have a lot of data to send to the source at once. If that exceeds what the server buffers for one connection (`max_pending`, 64 MB by default), the server disconnects the source as a slow consumer, and the messages it had sent come again after their acknowledgement deadline. Lower `workers`, or raise `max_pending` above `workers` × message size
    - **NATS:** a lost connection is retried every 2 seconds, with up to 1 second of jitter, for as long as the source runs. A stream that does not exist when the source starts fails the TRAM line, which is retried
    - **NATS:** a consumer deleted while the source runs, e.g. by an operator, is created again within about 10 seconds, with the same name and settings; until then the source waits. NATS does not tell a waiting source that its consumer is gone, so the source finds out from missing heartbeats, which NATS sends every 5 seconds while there is nothing to deliver. On a stream with interest retention, messages published while the consumer is gone are not kept, so they are lost; with work queue retention they are kept and delivered once the consumer is back. With limits retention, the new consumer starts at the beginning of the stream and delivers what the old one had already acknowledged again
    - **Kafka:** offsets are committed per partition, every second and when the source stops, and only up to the first message that is not done yet, so messages finished out of order are never skipped by a restart. A message that is retried comes again after the delay from the same source; its offset stays uncommitted until it is done, so a restart reads it again. A rejected message counts as done; TRAM writes no dead-letter topic
    - **Kafka:** a topic that does not exist when the source starts fails the TRAM line, which is retried. A group rebalance hands partitions to other sources; messages of those partitions that were not done yet are read again by their new owner
    - **AMQP:** the source has credit for twice `workers` messages. AMQP 1.0 has no delayed redelivery: a retried message is held for the delay and then returned as a failed delivery, which counts towards the broker's limit of attempts before it dead-letters the message; it keeps its credit while held. A rejected message is settled as rejected, and the broker's policy decides what happens to it, usually a dead-letter address
    - **AMQP:** a lost connection is opened again with growing delays, up to 5 seconds; messages not settled on the lost connection are delivered again by the broker. An address the broker does not have fails the TRAM line when it starts, unless the broker creates addresses on demand

#### Performance

Workers process messages in parallel; more `workers` lower the cost per record until the broker or the stages below become the limit.

<!-- BEGIN benchreport:component:broker-source -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| Broker source (NATS), 1 worker | 1.75 µs | 2.54 µs | 34.2 | 570 k | ±3% |
| Broker source (NATS), 8 workers | 267.5 ns | 2.44 µs | 34.2 | 3.74 M | ±1% |
| Broker source (Kafka), 8 workers | 261.6 ns | 2.13 µs | 34.2 | 3.82 M | ±2% |
| Broker source (AMQP), 8 workers | 280.6 ns | 2.63 µs | 34.3 | 3.56 M | ±1% |

| Component | Per event | CPU per event | Allocs per event | Spread |
|---|---|---|---|---|
| Broker source (NATS), 8 workers: 64 KiB body in the message | 58.87 µs | 143.05 µs | 34 | ±3% |
| Broker source (NATS), 8 workers: 64 KiB body with claim check (SeaweedFS) | 119.26 µs | 473.13 µs | 429 | ±1% |
| Broker source (NATS), 8 workers: 512 KiB body in the message | 268.96 µs | 691.43 µs | 35 | ±14% ⚠️ |
| Broker source (NATS), 8 workers: 512 KiB body with claim check (SeaweedFS) | 250.13 µs | 1.2 ms | 436 | ±4% |
| Broker source (NATS), 8 workers: 1 MiB body with claim check (SeaweedFS) | 369.12 µs | 1.9 ms | 439 | ±2% |
| Broker source (NATS), 8 workers: 8 MiB body with claim check (SeaweedFS) | 2.3 ms | 12.0 ms | 442 | ±7% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:broker-source -->

### Buffer Source

Reads the queue a [Buffer Sink](#buffer-sink) of the same instance writes and delivers its events to the stages and sinks of its line. A delivery that fails is retried with exponential backoff until the queue's `max_age`; see [Buffers](#buffers) for how the two lines work together. Payloads the sink [compressed](#compression) are decompressed first.

**Type:** `buffer`

<!-- reference: source/buffer -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The storage of the queue: `sqlite` |
| `queue` | string | Yes | - | The queue to read: letters, digits and `. _ -`, starting with a letter or digit. The same name as in the Buffer Sink |
| `signal` | string | No | - | Only for drivers whose queues do not record the signal; SQLite does, so a source reads logs, metrics and traces alike |
| `workers` | int | No | `1` | Number of events delivered at once (1-10000) |
| `retry_initial` | string | No | `1s` | Delay before the first retry of a failed delivery, as a Go duration; it doubles with every failure |
| `retry_max` | string | No | `5m` | Longest delay between retries |
| `sqlite` | object | With `driver: sqlite` | - | Options of the `sqlite` driver, see below |
<!-- /reference -->

**Example:**

```json
{
  "name": "outbox",
  "type": "buffer",
  "spec": {
    "driver": "sqlite",
    "sqlite": {},
    "queue": "outbox",
    "workers": 4,
    "retry_initial": "1s",
    "retry_max": "5m"
  }
}
```

??? note "Behavior"

    - An event that a node below rejects for good, e.g. a `422` from downstream, is removed at once; an event older than the queue's `max_age` is removed after its next failed delivery, or by the cleanup every minute. Both are logged as warnings
    - Delivery is at-least-once: an event is delivered again if the instance stops during its delivery. The order of deliveries is not guaranteed
    - Retries keep their schedule across restarts. An event whose delivery was interrupted by a restart is delivered again right away
    - Like the Broker Source, it waits for nothing: its stages and sinks get each event as soon as it is due, and their hold times do not count against any timeout of the source
    - Without a data directory (`tram server --data-dir`), the line fails to build

#### Performance

Every delivered event is removed from the queue, which writes to disk too, so single-record events are bound by the disk like the sink; more `workers` deliver large events in parallel.

<!-- BEGIN benchreport:component:buffer-source -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| Buffer source (SQLite), 1 worker | 1.72 µs | 3.42 µs | 34.3 | 583 k | ±8% |
| Buffer source (SQLite), 8 workers | 355.8 ns | 2.85 µs | 34.3 | 2.81 M | ±0% |

| Component | Per event | CPU per event | Allocs per event | Spread |
|---|---|---|---|---|
| Buffer source (SQLite): one record, 1 worker | 65.16 µs | 77.90 µs | 106 | ±23% ⚠️ |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:buffer-source -->

### Generator Source

Emits an empty event at a fixed interval, for testing how a line is wired. Stages that count or inspect records, like `batch` or `filter`, ignore the events.

**Type:** `generator`

<!-- reference: source/generator -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `interval` | string | Yes | - | Time interval between events (e.g., `"5s"`, `"1m"`) |
<!-- /reference -->

**Example:**

```json
{
  "name": "event-generator",
  "type": "generator",
  "spec": {
    "interval": "5s"
  }
}
```

### OTLP Source

Receives OpenTelemetry Protocol data over HTTP (OTLP/HTTP), over gRPC (OTLP/gRPC), or both. Set `http_port`, `grpc_port` or both; a line that uses both gets the data of either protocol.

**Type:** `otlp`

<!-- reference: source/otlp -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `http_port` | int | One of `http_port`, `grpc_port` | - | Port for OTLP/HTTP, on all network interfaces; usually `4318` |
| `grpc_port` | int | One of `grpc_port`, `http_port` | - | Port for OTLP/gRPC, on all network interfaces; usually `4317`. Must differ from `http_port` |
| `delivery_timeout` | string | No | `8s` | Maximum time to pass a request on to the stages and sinks, as a Go duration. A request that takes longer is cancelled and answered with `503`, which clients retry |
| `retry_after` | string | No | `5s` | How long clients should wait before retrying a `503`, as a Go duration. Sent as the `Retry-After` header in whole seconds, rounded up |
| `header_attributes` | map of string | No | - | Request headers to copy into resource attributes, as header name → attribute key, e.g. `{"X-Tram-Tenant": "tram.tenant.id"}`. Over gRPC, the metadata of the same name. See below |
| `max_request_bytes` | int | No | `20971520 (20 MiB)` | Largest request accepted, in bytes, from 1024 to 1073741824 (1 GiB). Applies to the body as sent and after decompression; larger requests are refused with `413` (`ResourceExhausted` over gRPC) before they are decoded. See below |
<!-- /reference -->

**Example:**

```json
{
  "name": "otlp-receiver",
  "type": "otlp",
  "spec": {
    "http_port": 4318,
    "grpc_port": 4317
  }
}
```

**Header attributes:** a proxy in front of TRAM, e.g. one ingress per tenant, can tell TRAM something about a request that the client must not choose, such as the tenant its data belongs to, by setting a header. `header_attributes` makes that part of the data: the source sets the attribute on every resource of the request, where stages and sinks read it, e.g. a broker sink's subject `'tenant.' + resource.attributes.get_attr('tram.tenant.id') + '.logs'`, and where it survives a broker between lines, since broker messages carry no headers.

```json
{
  "name": "customer-in",
  "type": "otlp",
  "spec": {
    "http_port": 4318,
    "grpc_port": 4317,
    "header_attributes": { "X-Tram-Tenant": "tram.tenant.id" }
  }
}
```

The header decides the attribute alone: a value the client put into the attribute itself is replaced, and removed when the header is missing or empty. A header with several values is refused (`422`, `InvalidArgument` over gRPC), since it is unclear which one the proxy meant, e.g. when it appended its value to a header the client sent instead of replacing it. The header is only as trustworthy as the way to TRAM: let only the proxy reach the source's port, e.g. with a network policy, and have it replace the header rather than add to it.

**Request size:** `max_request_bytes` keeps requests below what the line can pass on. A [Broker Sink](#broker-sink) rejects an event with a message larger than the broker accepts (NATS: `max_payload`, 1 MB by default), but only after it has sent the event's other messages (with `oversize: split`, it splits such a message instead, see Oversize under the Broker Sink), and a [Buffer Sink](#buffer-sink) rejects an event larger than its `max_bytes`. Refusing such requests at the source answers the client with `413` before anything is decoded or sent, so nothing is delivered in part. The limit counts the request's encoding, protobuf or JSON; JSON is larger than the protobuf a sink sends, so without a [Batch Stage](#batch-stage) in between, every message a sink builds from the request stays below it. A batch stage merges requests, so keep its `max_bytes` below the limit downstream as well:

```json
{
  "name": "otlp-receiver",
  "type": "otlp",
  "spec": {
    "http_port": 4318,
    "max_request_bytes": 1000000
  }
}
```

**Responses** (OTLP/HTTP status, OTLP/gRPC code):

| HTTP | gRPC | When |
|------|------|------|
| `200` | `OK` | Empty response message in the request's encoding, once all sinks have accepted the data |
| `422` | `InvalidArgument` | Body cannot be read or parsed, contains a duplicate key, or holds data rejected by a stage or sink (e.g. `validation` with `on_mismatch: reject`) |
| `413` | `ResourceExhausted` | Body larger than `max_request_bytes` (20 MiB by default), also after decompression |
| `415` | - | Other content types or encodings |
| `503` | `Unavailable` | Passing the data on failed or took longer than `delivery_timeout`; sent with a `Retry-After` header over HTTP and a `RetryInfo` detail over gRPC, both from `retry_after`. The only status OTLP clients retry — the only answer the request itself did not cause |

??? note "Behavior"

    - Accepts `POST` requests on `/v1/logs`, `/v1/metrics` and `/v1/traces` with a protobuf (`application/x-protobuf`) or JSON (`application/json`) body. Requests without a content type are read as protobuf
    - Bodies may be compressed with `Content-Encoding: gzip` or `zstd`, see [Compression](#compression)
    - Each request becomes one event and is passed on as a whole
    - A request in which a key appears twice in the same key-value list is refused with `422`: the attributes of a resource, scope, log record, span, span event, span link, data point or exemplar, a metric's metadata, and key-value lists nested in values or log bodies. OTLP requires unique keys; with a key twice, a stage could check one value while a sink routes by the other. The same key in different lists, e.g. on the resource and on a record, is allowed
    - A rejection is answered with `422` wherever it comes from, including a sink whose downstream system refuses the data permanently, e.g. an [OTLP Sink](#otlp-sink) whose downstream system answers `401`, `403` or `404` because of its own configuration. The client then drops data it did not cause to be refused
    - The default `delivery_timeout` is below the 10s that OpenTelemetry SDK exporters wait by default, so they get the `503` before they give up. `batch` and `delay` stages have to leave time for it, see [Hold Times](#hold-times). Raise it for lines that take longer, e.g. with a `delay` stage or slow sinks, and for clients that wait longer, like the OpenTelemetry Collector (30s by default). A batch that is already being sent when the timeout expires is still awaited, since it holds data of other requests too
    - A request may take up to 1 minute to send, which leaves time for large bodies on slow connections
    - The ports are opened when the line is created, so a port that is already in use fails the line creation. An update that keeps the source keeps its ports open
    - Over gRPC, it serves the OTLP `LogsService`, `MetricsService` and `TraceService`, without TLS. Messages may be compressed with gzip or zstd; `max_request_bytes` applies to the decompressed message
    - Partial success is not used: a request is accepted or refused as a whole, over both protocols
    - Header names in `header_attributes` are matched regardless of case. Two headers may not set the same attribute

#### Performance

Each request costs a fixed amount on top of its records, so small requests are expensive per record: let senders batch, e.g. with the batch processor of an OpenTelemetry SDK or Collector, rather than sending every record on its own. The gRPC rows include the client's encoding, measured in the same process, so they are not directly comparable with the HTTP rows, which start from an encoded body.

<!-- BEGIN benchreport:component:otlp-source -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| OTLP source: decoding a request | 1.57 µs | 2.00 µs | 34.3 | 636 k | ±5% |
| OTLP source over gRPC: request with the client's encoding | 2.54 µs | 2.94 µs | 34.4 | 394 k | ±1% |

| Component | Per event | CPU per event | Allocs per event | Spread |
|---|---|---|---|---|
| OTLP source: request with one record | 6.80 µs | 10.21 µs | 87 | ±8% |
| OTLP source over gRPC: request with one record | 31.83 µs | 42.20 µs | 235 | ±2% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:otlp-source -->

## 🔧 Stages

Stages process, transform, or filter data between sources and sinks.

### Available Stages

| Type | Description |
|------|-------------|
| [`batch`](#batch-stage) | Merges concurrently arriving events into larger batches |
| [`decryption`](#decryption-stage) | Decrypts what the encryption stage encrypted and puts the fields back |
| [`delay`](#delay-stage) | Holds every event back for a fixed duration |
| [`encryption`](#encryption-stage) | Encrypts the listed fields of log records, spans and data points into one attribute |
| [`filter`](#filter-stage) | Keeps only the records that match the rules of its driver, e.g. CEL |
| [`noop`](#no-op-stage) | Pass-through stage that does no processing (useful for testing) |
| [`sequence`](#sequence-stage) | Numbers the events per key and epoch, so losses, duplicates and reordering can be detected |
| [`sequence_check`](#sequence-check-stage) | Checks the numbers of the sequence stage for lost, duplicated and reordered events |
| [`transform`](#transform-stage) | Sets, deletes, renames and truncates attributes with the statements of its driver, e.g. CEL |
| [`validation`](#validation-stage) | Accepts, drops or rejects whole events by the rules of its driver, e.g. CEL |
| [`value_map`](#value-map-stage) | Copies an attribute value to another attribute by looking it up in a table |

### Batch Stage

Merges events that arrive concurrently into one event, so downstream components handle fewer, larger batches. It batches whatever it receives; use a filter stage before it to batch only some of the data.

**Type:** `batch`

<!-- reference: stage/batch -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `max_records` | int | No | `8192` | Flushes once the batch holds at least this many records (log records, metric data points and spans). Events are never split, so a batch can exceed it by the size of the last event |
| `max_bytes` | int | No | - | Flushes a batch before the next event would take it over this many bytes of encoded OTLP data. Without it, the size is not limited |
| `timeout` | string | No | `200ms` | Flushes a batch this long after its first event arrived |
<!-- /reference -->

**Example:**

```json
{
  "name": "batch",
  "type": "batch",
  "from": "otlp-in",
  "spec": {
    "max_records": 1000,
    "timeout": "500ms"
  }
}
```

??? note "Behavior"

    - Batching happens in memory only. Each caller waits until its batch has been delivered and receives the delivery result, so sources keep acknowledging or rejecting exactly what was delivered, and a slow downstream slows the sources down instead of growing the buffer
    - Batching only helps when events arrive concurrently, e.g. parallel OTLP requests or a Broker Source with several `workers`. A source that sends one event at a time only adds `timeout` to its latency
    - Behind an OTLP source, `timeout` has to stay below the source's `delivery_timeout` (8s by default), together with the other `batch` and `delay` stages on the way to a sink; otherwise the line is rejected, see [Hold Times](#hold-times)
    - If a caller's context is cancelled (e.g. the OTLP client disconnects or the OTLP source's `delivery_timeout` expires) before the batch flushes, its event is withdrawn and not delivered. Once the flush has started, the event is delivered and the caller waits for the result
    - A delivery error, including a rejection by a later stage, applies to every event in the batch. Place `validation` stages with `on_mismatch: reject` before the batch, so one invalid event does not reject the others
    - `max_bytes` keeps batches below a limit downstream, e.g. the NATS server's `max_payload` (1 MB by default) or the request size the downstream system accepts. It counts the protobuf encoding of the data, which is what the NATS and OTLP sinks send uncompressed. An event that is larger by itself is sent alone, since events are never split, so the limit downstream can still be exceeded by single large requests. Measuring costs a pass over every event, so it is only done with `max_bytes` set
    - Events are merged by concatenating their resource entries. Resources and scopes that appear in several events are kept as separate entries, which OTLP allows
    - On shutdown, the open batch is delivered before downstream stages and sinks stop

#### Performance

Batching costs little per record and lowers the fixed costs per event of everything below it, e.g. one broker message instead of many.

<!-- BEGIN benchreport:component:batch -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| batch, 8 concurrent callers | 0.5 ns | 2.7 ns | 0.0 | 2.07 G | ±3% |

| Component | Per event | CPU per event | Allocs per event | Spread |
|---|---|---|---|---|
| batch, one caller | 1.61 µs | 2.47 µs | 15 | ±6% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:batch -->

### Decryption Stage

Reverses the [Encryption Stage](#encryption-stage): decrypts the `target` attribute of every log record, span and data point, removes it and puts the fields it held back where they were, with their types. Which fields those are is part of what is encrypted, so the stage lists none. Entries without the target pass through unchanged, so the stage is idempotent and can sit in a branch that also receives plaintext. The `driver` and key have to match the key that encrypted the entries, no matter which line or producer encrypted them: `local` (the raw AES-256 key, in a Kubernetes `Line` resource via `secretKeyRef`) or `stackit-kms` (the STACKIT KMS key that wrapped the data key, which the stage unwraps).

**Type:** `decryption`

<!-- reference: stage/decryption -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | Key source: `local` or `stackit-kms`; its options go under a key of the same name |
| `target` | string | No | `tram.encrypted` | Attribute that holds the encrypted fields as a JWE; has to match the `target` of the encryption stage. Which fields it holds is part of what is encrypted, so they need not be listed here |
| `local` | object | With `driver: local` | - | Options of the `local` driver, see below |
| `stackit-kms` | object | With `driver: stackit-kms` | - | Options of the `stackit-kms` driver, see below |

**Options of the `local` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `key` | string | No | - | Base64-encoded 32-byte key; exactly one of `key`, `key_env`, `key_file` |
| `key_env` | string | No | - | Environment variable holding the base64-encoded key |
| `key_file` | string | No | - | File holding the base64-encoded key |

**Options of the `stackit-kms` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `project_id` | string | Yes | - | STACKIT project UUID |
| `region` | string | Yes | - | Region of the key ring, e.g. `eu01` |
| `keyring_id` | string | Yes | - | Key ring UUID |
| `key_id` | string | Yes | - | Key UUID |
| `key_version` | int | Yes | - | Version of the key that wraps the data keys |
| `endpoint` | string | No | `https://kms.api.<region>.stackit.cloud` | KMS API base URL |
| `token` | string | No | `SDK default auth` | Bearer token of a STACKIT service account |
<!-- /reference -->

**Example:**

```json
{
  "name": "decrypt",
  "type": "decryption",
  "from": "otlp",
  "spec": {
    "driver": "local",
    "local": { "key": "<base64-encoded 32-byte key>" },
    "target": "encrypted.data"
  }
}
```

In a Kubernetes `Line` resource, the key can come from a secret instead of the spec:

```yaml
spec:
  stages:
    - name: decrypt
      type: decryption
      from: otlp
      spec:
        driver: local
        local:
          key:
            secretKeyRef: { name: tram-encryption-key, key: key }
        target: encrypted.data
```

With the `stackit-kms` driver, the stage unwraps the data key of each entry via the KMS (once per data key) and decrypts locally. Point it at the KMS key that encrypted the entries — they may well come from a different line:

```json
{
  "name": "decrypt",
  "type": "decryption",
  "from": "otlp",
  "spec": {
    "driver": "stackit-kms",
    "stackit-kms": {
      "project_id": "<project UUID>",
      "region": "eu01",
      "keyring_id": "<key ring UUID>",
      "key_id": "<key UUID>",
      "key_version": 1,
      "token": "<STACKIT service account token>"
    }
  }
}
```

In a Kubernetes `Line` resource, the token can come from a secret instead of the spec:

```yaml
spec:
  stages:
    - name: decrypt
      type: decryption
      from: otlp
      spec:
        driver: stackit-kms
        stackit-kms:
          project_id: <project UUID>
          region: eu01
          keyring_id: <key ring UUID>
          key_id: <key UUID>
          key_version: 1
          token:
            secretKeyRef: { name: stackit-kms-token, key: token }
```

??? note "Behavior"

    - After decryption the entry has its fields back and no target, so downstream stages and sinks see the entry as it was before the encryption stage and routing on decrypted attributes works. Restored attributes follow the entry's other attributes, so their order may differ
    - An entry whose `kid` or `alg` differs from the driver's key (e.g. after `key` or `key_version` changed; the stage's own data keys rotate without that), whose JWE was altered or moved to another attribute or signal, or whose target is no JWE at all, rejects the event (the OTLP source answers with 422)
    - A restored field never overwrites: an entry that has one of the bundled fields again, e.g. added on the way, rejects the event
    - Every data key is unwrapped once and kept in memory (up to 1024), so entries of the same data key do not unwrap it again; with `stackit-kms`, that is one KMS `decrypt` call per data key, e.g. one per hour and encrypting instance, and again after a restart
    - The stage never modifies the incoming event; it forwards a copy, so sibling branches see the ciphertext
    - The stage holds no events back and does not count toward the [Hold Times](#hold-times)

#### Performance

Decrypting an entry costs one decryption plus reading its fields back; every field in the bundle adds work, so encrypt only what needs it.

<!-- BEGIN benchreport:component:decryption -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| decryption, body only | 644.2 ns | 972.7 ns | 12.0 | 1.55 M | ±3% |
| decryption, body and attributes | 2.23 µs | 3.13 µs | 57.0 | 448 k | ±3% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:decryption -->

### Delay Stage

Holds every event back for a fixed duration; the caller waits meanwhile, concurrent events in parallel. Useful for testing and simulating slow downstream systems.

**Type:** `delay`

<!-- reference: stage/delay -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `delay` | string | Yes | - | Duration to hold each event back (e.g., `"100ms"`, `"1s"`, `"5m"`) |
<!-- /reference -->

**Example:**

```json
{
  "name": "delay-stage",
  "type": "delay",
  "from": "source",
  "spec": {
    "delay": "1s"
  }
}
```

??? note "Behavior"

    - Behind an OTLP source, the delay counts toward the source's `delivery_timeout` (8s by default). A line in which the `delay` and `batch` stages on the way to a sink add up to the `delivery_timeout` or more is rejected, see [Hold Times](#hold-times). Raise the `delivery_timeout` for longer delays

### Encryption Stage

Takes the fields listed in `fields` out of every log record, span or metric data point, encrypts them together and stores the result in a single attribute, the `target`, as a standard JWE that any JOSE library can decrypt with the key. The fields are removed: from outside, an encrypted entry shows only the target, not which fields it held, whether the entry had them at all, or how long each value was. Fields it does not list — e.g. the ones a sink's routing expression routes by — stay in cleartext. The [Decryption Stage](#decryption-stage) reverses it, so the entry looks as it did before. The key comes from a `driver`: `local` (an AES-256 key in the spec, in a Kubernetes `Line` resource via `secretKeyRef`) or `stackit-kms` (a key in the STACKIT KMS). Either key only wraps the data keys that encrypt the entries and that the stage replaces by itself, see [Keys](#keys).

**Type:** `encryption`

<!-- reference: stage/encryption -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | Key source: `local` or `stackit-kms`; its options go under a key of the same name |
| `algorithm` | string | No | `aes-256-gcm` | Content encryption; `aes-256-gcm` is the only one, the JWE `enc` `A256GCM` |
| `target` | string | No | `tram.encrypted` | Attribute that holds the encrypted fields of an entry, as one JWE (RFC 7516) in compact serialization. The listed fields are removed; the decryption stage, or any JWE library with the key, reads it |
| `fields` | object | No | - | Fields to encrypt, per signal; at least one signal needs fields. A signal without fields passes unchanged |
| `local` | object | With `driver: local` | - | Options of the `local` driver, see below |
| `stackit-kms` | object | With `driver: stackit-kms` | - | Options of the `stackit-kms` driver, see below |

**Fields of `fields`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | []string | No | - | Fields of every log record, e.g. `body`, `attributes["user.email"]` |
| `metrics` | []string | No | - | Fields of every metric data point, e.g. `attributes["customer.name"]`. Attributes identify a time series: every encrypted data point becomes a series of its own in a time-series database |
| `traces` | []string | No | - | Fields of every span, e.g. `attributes["db.statement"]` |

**Options of the `local` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `key` | string | No | - | Base64-encoded 32-byte key; exactly one of `key`, `key_env`, `key_file` |
| `key_env` | string | No | - | Environment variable holding the base64-encoded key |
| `key_file` | string | No | - | File holding the base64-encoded key |

**Options of the `stackit-kms` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `project_id` | string | Yes | - | STACKIT project UUID |
| `region` | string | Yes | - | Region of the key ring, e.g. `eu01` |
| `keyring_id` | string | Yes | - | Key ring UUID |
| `key_id` | string | Yes | - | Key UUID |
| `key_version` | int | Yes | - | Version of the key that wraps the data keys |
| `endpoint` | string | No | `https://kms.api.<region>.stackit.cloud` | KMS API base URL |
| `token` | string | No | `SDK default auth` | Bearer token of a STACKIT service account |
<!-- /reference -->

**Fields** are named per signal like in CEL expressions: `body` (log records only) and `attributes["key"]` (or `attributes['key']`) of the log record, span or data point. Values of every type can be encrypted — strings, numbers, booleans, bytes, arrays and maps — and come back with their type.

**Example:** the smallest stage encrypts one attribute of every log record into `tram.encrypted`:

```json
{
  "name": "encrypt",
  "type": "encryption",
  "from": "otlp",
  "spec": {
    "driver": "local",
    "local": { "key": "<base64-encoded 32-byte key>" },
    "fields": { "logs": ["attributes[\"user.email\"]"] }
  }
}
```

Several fields and signals, with a target of its own:

```json
{
  "name": "encrypt",
  "type": "encryption",
  "from": "otlp",
  "spec": {
    "driver": "local",
    "local": { "key": "<base64-encoded 32-byte key>" },
    "target": "encrypted.data",
    "fields": {
      "logs": ["body", "attributes[\"user.email\"]", "attributes[\"client.ip\"]"],
      "traces": ["attributes[\"db.statement\"]"]
    }
  }
}
```

A log record before and after the stage:

```yaml
# before                                    # after
body: "login failed for j.doe@…"            # no body
attributes:                                 attributes:
  tenant.id: 5e92460a-…                       tenant.id: 5e92460a-…
  user.email: j.doe@…                         encrypted.data: "eyJhbGciOiJBMjU2S1ci….….….…"   # JWE
  client.ip: 203.0.113.…
```

In a Kubernetes `Line` resource, the key can come from a secret instead of the spec:

```yaml
spec:
  stages:
    - name: encrypt
      type: encryption
      from: otlp
      spec:
        driver: local
        local:
          key:
            secretKeyRef: { name: tram-encryption-key, key: key }
        target: encrypted.data
        fields:
          logs: ['body', 'attributes["user.email"]']
```

With the `stackit-kms` driver, the stage generates random data keys, wraps each via the KMS, and encrypts every entry locally with AES-256-GCM:

```json
{
  "name": "encrypt",
  "type": "encryption",
  "from": "otlp",
  "spec": {
    "driver": "stackit-kms",
    "stackit-kms": {
      "project_id": "<project UUID>",
      "region": "eu01",
      "keyring_id": "<key ring UUID>",
      "key_id": "<key UUID>",
      "key_version": 1,
      "token": "<STACKIT service account token>"
    },
    "fields": { "logs": ["body", "attributes[\"user.email\"]"] }
  }
}
```

In a Kubernetes `Line` resource, the token can come from a secret instead of the spec:

```yaml
spec:
  stages:
    - name: encrypt
      type: encryption
      from: otlp
      spec:
        driver: stackit-kms
        stackit-kms:
          project_id: <project UUID>
          region: eu01
          keyring_id: <key ring UUID>
          key_id: <key UUID>
          key_version: 1
          token:
            secretKeyRef: { name: stackit-kms-token, key: token }
        fields:
          logs: ['body', 'attributes["user.email"]']
```

??? note "Behavior"

    - The target holds one JWE ([RFC 7516](https://www.rfc-editor.org/rfc/rfc7516)) in compact serialization: header, encrypted key, IV, ciphertext and tag, base64url-encoded and joined by dots. The header names `alg` (`A256KW` for `local`, `stackit-kms` for the KMS; the encrypted key is the data key, wrapped with the driver's key), `enc: A256GCM`, `kid`, and the target and signal the bundle was sealed for (`tram.target`, `tram.signal`). JWE authenticates the header with the ciphertext; the decryption stage also checks that target and signal match where it finds the JWE, so a JWE moved to another attribute or signal does not decrypt. The payload is the OTLP JSON of the fields, see [Decrypting Outside TRAM](#decrypting-outside-tram)
    - Entries are encrypted with data keys the stage replaces every hour; restarts need no state, see [Keys](#keys)
    - Every entry of a signal with fields gets the target, also one that has none of the fields, so the target's presence does not tell whether an entry had any. A field an entry does not have is skipped. Signals without fields pass through unchanged
    - The target is a plain string attribute, so a backend stores it like any other: an encrypted log record can be stored, e.g. in Loki, and decrypted later by a line with a decryption stage or by any JWE library. Backends limit attributes, e.g. Loki's structured metadata to 64 KB per entry by default (`max_structured_metadata_size`); with `body` in `fields`, the target grows with the body
    - Attributes identify a metric's time series. Every encryption produces a different ciphertext, so encrypting data point attributes makes every data point a series of its own in a time-series database: encrypt metrics only on their way to a decryption stage, not into a time-series database
    - An entry that has the target already, e.g. one encrypted before, rejects the event (the OTLP source answers with 422), as does a failing encryption
    - Routing is unaffected as long as routing attributes are not listed: the broker and OTLP sinks evaluate their routing expressions on the encrypted event
    - The stage never modifies the incoming event; it forwards a copy, so sibling branches see the plaintext
    - The stage holds no events back and does not count toward the [Hold Times](#hold-times)

#### Keys

Two keys are involved: the data key encrypts the entries, the driver's key only wraps the data key, and every JWE carries its data key in wrapped form:

```text
fields ──AES-256-GCM, data key──▶ ciphertext ┐
data key ──wrapped by the driver's key──────▶ ├─▶ JWE in the target
            local: AES Key Wrap (A256KW)      │
            stackit-kms: KMS encrypt          ┘
```

- **The data key is random and replaced by the stage**, every hour or after 2^30 encryptions, whichever comes first — far below the 2^32 encryptions AES-GCM allows under one key. The next data key is created in the background; the current one goes on encrypting meanwhile, so entries never wait for the KMS
- **A failed replacement does not stop the stage**, e.g. while the KMS is down: the current data key is used further, the stage logs a warning and retries every minute. Only a data key used 2^32 times rejects events
- **There is no state to keep.** Data keys live in memory only; a restart, a crash or another instance starts with a data key of its own, and the JWEs of the old one still carry it
- **The KMS is called once per data key:** with `stackit-kms`, once an hour per encrypting instance to wrap, and once per data key on the decrypting side to unwrap. `local` wraps without any call
- **The driver's key is not replaced by the stage.** Replacing `key` or `key_version` is a change of the line, on the encrypting and the decrypting side; the decryption stage reads entries of its own key only, so switch both together, and keep the old key for entries stored with it

#### Decrypting Outside TRAM

The target is a standard JWE, so any JOSE library decrypts it with the key, without TRAM — e.g. records read back from Loki. The plaintext is the OTLP JSON of the fields:

```json
{"body": {"stringValue": "login failed for j.doe@…"},
 "attributes": [{"key": "user.email", "value": {"stringValue": "j.doe@…"}},
                {"key": "count", "value": {"intValue": "3"}}]}
```

With the `local` driver (`alg: A256KW`), the key is the 32 bytes of `key`, which unwrap the data key of every JWE, e.g. in Python with [jwcrypto](https://github.com/latchset/jwcrypto):

```python
import base64, json
from jwcrypto import jwe, jwk

raw = base64.b64decode("<the base64 key of the local driver>")
key = jwk.JWK(kty="oct", k=base64.urlsafe_b64encode(raw).rstrip(b"=").decode())
token = jwe.JWE()
token.deserialize(value, key=key)         # value: the target attribute
fields = json.loads(token.payload)
```

In Go, [go-jose](https://github.com/go-jose/go-jose) does the same: `jose.ParseEncrypted(value, []jose.KeyAlgorithm{jose.A256KW}, []jose.ContentEncryption{jose.A256GCM})`, then `Decrypt(raw)`.

With `stackit-kms`, `alg` is not one a JOSE library knows, so the key comes first: the second part of the JWE is the data key wrapped by the KMS key named in `kid`; unwrap it with the KMS `decrypt` operation. The rest is AES-256-GCM as RFC 7516 prescribes, with the encoded header as additional authenticated data:

```python
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
b64 = lambda s: base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))

header, wrapped, iv, ciphertext, tag = value.split(".")
data_key = kms_decrypt(b64(wrapped))      # STACKIT KMS decrypt with the key in kid
fields = json.loads(AESGCM(data_key).decrypt(b64(iv), b64(ciphertext) + b64(tag), header.encode("ascii")))
```

#### Performance

Encrypting several fields of an entry costs one encryption; every field adds the cost of copying it into the bundle.

<!-- BEGIN benchreport:component:encryption -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| encryption, body only | 683.7 ns | 1.39 µs | 13.0 | 1.46 M | ±2% |
| encryption, body and attributes | 1.58 µs | 3.23 µs | 18.0 | 632 k | ±4% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:encryption -->

### Filter Stage

Keeps only the records that match the rules of the driver chosen by `driver`, decided per log record, metric data point and span. The driver's options are under the driver's name, e.g. `cel:`. To accept or reject whole events instead, use the [Validation Stage](#validation-stage).

**Type:** `filter`

<!-- reference: stage/filter -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The technology of the rules: `cel` (Common Expression Language) |
| `cel` | object | With `driver: cel` | - | Options of the `cel` driver, see below |

**Options of the `cel` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | string | One of `logs`, `metrics`, `traces` | - | CEL expression evaluated per log record. Must return a boolean |
| `metrics` | string | One of `metrics`, `logs`, `traces` | - | CEL expression evaluated per metric data point. Must return a boolean |
| `traces` | string | One of `traces`, `logs`, `metrics` | - | CEL expression evaluated per span. Must return a boolean |
<!-- /reference -->

Signal types without an expression are passed on unfiltered. Use `"false"` to remove a signal type completely.

**CEL Expression Context:**

| Expression | Variables |
|------------|-----------|
| `logs` | `resource` (Resource), `scope` (InstrumentationScope), `record` (LogRecord) |
| `metrics` | `resource`, `scope`, `metric` (Metric), `datapoint` (the data point; its type depends on the metric type) |
| `traces` | `resource`, `scope`, `span` (Span) |

`resource` and `scope` are empty messages when the payload has none, so their fields can be accessed without checks. Field names follow the OTLP protobuf definitions, e.g. `record.severity_text`, `span.name`, `datapoint.attributes`. The functions are [those of every CEL expression](#-cel-expressions), e.g. `attr(record.attributes, 'customer') == 'acme'`, or `is_uuid(record.attributes.get_attr('tenant.id'))` to keep only records of tenants with a valid ID.

**Example:** split logs by customer into two branches:

```json
"stages": [
  {
    "name": "customer-a",
    "type": "filter",
    "from": "otlp-in",
    "spec": {
      "driver": "cel",
      "cel": {
        "logs": "record.attributes.exists(a, a.key == 'customer' && a.value.string_value == 'A')"
      }
    }
  },
  {
    "name": "other-customers",
    "type": "filter",
    "from": "otlp-in",
    "spec": {
      "driver": "cel",
      "cel": {
        "logs": "!record.attributes.exists(a, a.key == 'customer' && a.value.string_value == 'A')"
      }
    }
  }
]
```

**Additional Examples** (the `cel` options):

Keep only ERROR logs:
```json
{ "logs": "record.severity_text == 'ERROR'" }
```

Keep only the data points of one metric:
```json
{ "metrics": "metric.name == 'http.server.request.duration'" }
```

Keep only spans of one service:
```json
{ "traces": "resource.attributes.exists(a, a.key == 'service.name' && a.value.string_value == 'checkout')" }
```

??? note "Behavior"

    - Kept records are passed on in their original resource and scope; nothing is copied, and containers without remaining records are removed. If no record is kept, nothing is passed on
    - When splitting into branches, write the last branch as the negation of the others, so every record ends up in exactly one branch
    - A rule that fails for a record, e.g. a CEL expression accessing a missing list index, rejects the whole event. The OTLP source answers with HTTP 422, the Broker Source rejects the message instead of redelivering it
    - Place a batch stage before the filters to merge many small requests first; each branch then receives one filtered batch

#### Performance

The expression runs once per log record, data point or span. Put filters early in a line, so the stages and sinks below handle only what is kept.

<!-- BEGIN benchreport:component:filter -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| filter (CEL), keeping half of the records | 1.05 µs | 1.23 µs | 12.1 | 956 k | ±2% |
| filter (CEL), keeping all records | 447.8 ns | 552.3 ns | 5.0 | 2.23 M | ±3% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:filter -->

### No-op Stage

A pass-through stage that performs no processing — for testing, debugging, or as a placeholder.

**Type:** `noop`

<!-- reference: stage/noop -->
It takes no `spec`.
<!-- /reference -->

**Example:**

```json
{
  "name": "passthrough",
  "type": "noop",
  "from": "source"
}
```

#### Performance

The baseline cost of a stage: what passing an event through one more stage costs without any work.

<!-- BEGIN benchreport:component:noop -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| noop stage | 1.1 ns | 1.4 ns | 0.0 | 917.43 M | ±1% |

| Component | Per event | CPU per event | Allocs per event | Spread |
|---|---|---|---|---|
| Each additional noop stage | 497.4 ns | 666.6 ns | 7 | ±1% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:noop -->

### Sequence Stage

Numbers the events per key, so that the [Sequence Check Stage](#sequence-check-stage) further down, or any consumer, can tell whether events of a key were lost, arrived twice or out of order. A CEL expression per signal returns the key of each record, e.g. its tenant. Every event receives **one number per signal and key** it holds; all records of that key in the event carry it, together with the epoch and the number of records of the key in the event:

| Attribute | Type | Content |
|-----------|------|---------|
| `tram.seq.epoch` | string | The epoch of the key: a UUIDv7, created with the key's counter |
| `tram.seq.number` | int | The number of the event for the key, from 1 within an epoch |
| `tram.seq.count` | int | How many records of the key the event holds |

The counter of a key starts at 1 in an epoch of its own: when the key is seen first, after a restart of the line, or after `idle_ttl` or `max_keys` made the stage forget the counter. A number therefore never repeats within an epoch, and the epoch alone identifies a sequence. Several instances of a line count independently, each in epochs of their own; a consumer checks every epoch on its own.

**Type:** `sequence`

<!-- reference: stage/sequence -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `key` | object | Yes | - | CEL expressions per signal that return the key a record is numbered by, e.g. a tenant. Every signal counts on its own. Records of a signal without an expression, and records whose key is empty, pass unnumbered |
| `epoch_attr` | string | No | `tram.seq.epoch` | Attribute that receives the epoch: a UUIDv7 created with the counter of a key, which starts at 1 in every epoch |
| `number_attr` | string | No | `tram.seq.number` | Attribute that receives the number of the event for the record's key |
| `count_attr` | string | No | `tram.seq.count` | Attribute that receives how many records of the key the event holds |
| `idle_ttl` | string | No | `0s` | How long the counter of a key is kept without events, as a Go duration; the next event of the key starts a new epoch. `0s` keeps every counter as long as the stage runs |
| `burn_markers` | bool | No | - | Send a burn marker when an event fails after it was numbered: per log key of the event, one log record with the attributes of the key's first record, its epoch and number and `burned_attr`, but no body and no count. A sequence check, or any consumer, then counts the number as burned instead of lost. Only logs get markers, as a marker data point or span would change the data of receivers that do not know it; needs `key.logs` |
| `burned_attr` | string | No | `tram.seq.burned` | Attribute that marks a burn marker, set to true |
| `close_markers` | bool | No | - | Send a close marker when an epoch ends: when the stage stops, or `idle_ttl` or `max_keys` forgets a counter. Per log key, one log record with the attributes, resource and scope of the first record of its epoch, the epoch, the epoch's next number and `closed_attr`, but no body and no count. As the highest number of its epoch, it reveals the numbers lost before it, to a sequence check or any consumer that looks for gaps. Only logs get markers; needs `key.logs` |
| `closed_attr` | string | No | `tram.seq.closed` | Attribute that marks a close marker, set to true |
| `marker_queue` | int | No | `1024` | Most events of burn or close markers waiting to be sent. A marker that cannot be sent is retried until it is, so while its path is down, e.g. the broker or the object storage of a claim check, markers queue up; beyond this many, further markers are dropped and their numbers stay gaps. Size it as failed events per second times the outage to bridge; a marker takes about 2 to 4 KB. 0 means 1024 |
| `marker_queue_bytes` | int | No | `0 (no limit)` | Most bytes of burn or close markers waiting to be sent, measured encoded, like max_bytes of a batch stage; in memory they take about two to three times as much. Applies besides marker_queue: whichever is reached first drops further markers. 0 means no limit |
| `marker_batch_bytes` | int | No | `1048576 (1 MiB)` | Most bytes, encoded, of one event of markers sent together after a failure. Keep it below the limits further down, like the max_bytes of a batch stage or a broker's message size. 0 means 1 MiB |
| `max_keys` | int | No | `0` | Most keys counted at once; beyond it the key idle the longest is forgotten and starts a new epoch with its next event. 0 means no limit |

**Fields of `key`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | string | One of `logs`, `metrics`, `traces` | - | CEL expression returning the key of a log record |
| `metrics` | string | One of `metrics`, `logs`, `traces` | - | CEL expression returning the key of a metric data point |
| `traces` | string | One of `traces`, `logs`, `metrics` | - | CEL expression returning the key of a span |
<!-- /reference -->

**Example:** number the events per tenant and signal, at the start of a line:

```yaml
type: sequence
from: otlp
spec:
  key:
    logs: "record.attributes.get_attr('tenant.id') + '/' + record.attributes.get_attr('log.type')"
    metrics: "datapoint.attributes.get_attr('tenant.id')"
```

Put into the key everything that later splits the records of a key over different sinks or Lines, like the log type above: a check that sees only the audit logs of a tenant would otherwise report the numbers of its service logs as lost.

**Metrics:** besides the node metrics of its line, the stage records metrics of its own, with the `line` and the `node` of the stage and the labels of the line's [`metrics.labels`](docs.md#labelling-the-metrics-of-a-line) as labels. They are off by default; the stage's [`metrics`](docs.md#choosing-the-metrics-of-a-component) turns each group on. They explain what a [Sequence Check Stage](#sequence-check-stage) counts, the evidence is the check's:

| Metric | Group | Type | Labels | Description |
|--------|-------|------|--------|-------------|
| `tram_stage_sequence_numbers_total` | `numbers` | Counter | `line`, `node`, `signal` | Numbers assigned, one per event and key |
| `tram_stage_sequence_burned_total` | `numbers` | Counter | `line`, `node`, `signal` | Numbers of events that failed after the stage; a check reports them as lost although the event was rejected or failed, not lost on the way |
| `tram_stage_sequence_unkeyed_total` | `numbers` | Counter | `line`, `node`, `signal` | Records passed on unnumbered because their key is empty |
| `tram_stage_sequence_evictions_total` | `keys` | Counter | `line`, `node`, `op` | Counters forgotten, `op` is `idle` or `max_keys`; their keys continue in a new epoch |
| `tram_stage_sequence_keys` | `keys` | Gauge | `line`, `node` | Keys the stage counts |
| `tram_stage_sequence_burn_markers_total` | `markers` | Counter | `line`, `node`, `outcome` | With `burn_markers`: markers `sent`, `failed` because the path rejected them or the stage stopped before they could be sent, or `dropped` because `marker_queue` events or `marker_queue_bytes` of markers were waiting |
| `tram_stage_sequence_close_markers_total` | `markers` | Counter | `line`, `node`, `outcome` | With `close_markers`: markers, one per epoch, `sent`, `failed` because the path rejected them or the stage stopped before they could be sent, or `dropped` because `marker_queue` events or `marker_queue_bytes` of markers were waiting |
| `tram_stage_sequence_markers_queued` | `markers` | Gauge | `line`, `node` | With `burn_markers` or `close_markers`: events of markers waiting to be sent, the one being retried included; it grows while their path is down |

The counters of every keyed signal, both eviction reasons and, with `burn_markers` or `close_markers`, every marker outcome start at 0 when the stage starts, so `increase()` and `rate()` count the first burned number too.

??? note "Behavior"

    - Put the stage as early as possible, right after the source: everything after it that loses, duplicates or reorders events becomes visible, including NATS or Solace redeliveries between lines, since a redelivered event keeps its numbers
    - An event that fails after the stage keeps its numbers burned: the source's client or broker sends it again, and it receives new numbers. The stage logs such numbers with a sample of key, epoch and number and counts them in `tram_stage_sequence_burned_total`, so the gaps a check reports can be told apart from losses
    - With `burn_markers: true` the stage also sends a **burn marker** for such an event, so a consumer further down can tell burned numbers from lost ones without access to the stage's metrics or logs, e.g. a customer checking that it received every audit log. Per log key of the event, the marker is one log record with the resource, scope, attributes and metadata of the key's first record, so routing and validation further down treat it like the event, and with the epoch, the number and `burned_attr: true`, but without body and count. The [Sequence Check Stage](#sequence-check-stage) counts its number as `burned` instead of `lost`; other consumers should leave records with `burned_attr` out of their data
    - Markers are sent from the background, in order, after the failed event has returned its error. While their path works, every marker is sent on its own. A marker that fails, and every marker after it while the path is down, is retried, with a wait growing from one to ten seconds, until it is sent or the stage stops, so markers survive an outage of their path, e.g. of the broker or of the object storage of a claim check. The retries send the waiting markers together, at most `marker_batch_bytes` in one event, so once the path is back they arrive within seconds, before the check's `gap_timeout` counts their numbers as lost. A rejected batch is split until the marker that cannot pass is alone; only that one counts as failed. While the path is down, markers wait up to `marker_queue` events and, if set, `marker_queue_bytes`, the ones retried included; beyond whichever is reached first they are dropped. Both bytes options count encoded bytes, like `max_bytes` of a batch stage; in memory the markers take about two to three times as much. Size it as failed events per second times the outage to bridge, at about 2 to 4 KB per marker: 25 failed events per second over five minutes need about 7,500. A marker that is dropped, or that the stopping stage cannot send, leaves its numbers gaps: a loss is never taken for a burn, but a burn may still show as a loss. Only logs get markers: a marker data point or span would change metric values and traces for a receiver that does not know it. If the event reached one of several sinks after all, the receiver behind it sees the number twice, once as data and once as marker
    - A client that sends an event again before the stage, e.g. after a timeout, produces new numbers: the copy is a new event to the stage and no duplicate
    - Numbers count per instance and key. With several instances of a line, a key has several epochs at once, one per instance; the order of events across instances is not defined
    - Numbers are not kept across restarts: a restarted instance starts every key in a new epoch. Events lost at the end of an epoch, right before a restart or before a key goes quiet, cannot be detected from the numbers alone, since nothing follows them in their epoch
    - With `close_markers: true` the stage sends a **close marker** when an epoch ends: when the stage stops, as its line stops or its stages are replaced, and when `idle_ttl` or `max_keys` forgets a counter. Per log key, it is one log record with the resource, scope and attributes of the first record of the epoch, so routing and validation further down treat it like the key's data, and with the epoch, the epoch's next number and `closed_attr: true`, but without body and count. The epoch ends, so no event receives that number. Its time is the time it is sent, a nanosecond apart from the other markers sent with it, since backends like Loki keep only one of several records with the same time and body. As the highest number of its epoch, the marker reveals the numbers lost before it, to the [Sequence Check Stage](#sequence-check-stage), which counts it as `closed`, and to any query that looks for gaps downstream, without changes; consumers should leave records with `closed_attr` or `burned_attr` out of their data
    - When the stage stops, it waits up to ten seconds for the events it is still passing on, sends the markers it was retrying and the markers still queued once, in batches, and then the close markers of all epochs in one event, while the nodes after it still run; batch stages and sinks split it as they split data. Close markers of forgotten counters are sent from the background like burn markers. A hard stop, e.g. a killed process, sends no close markers: the ends of its epochs stay unchecked
    - With `idle_ttl: 0s` an epoch ends only when the stage stops, so the end of a quiet key is checked only then; set `idle_ttl` to have quiet keys checked to their end sooner. The stage keeps a copy of the attributes, resource and scope of a record per key for its close marker
    - With `idle_ttl: 0s` (the default) a counter is kept as long as the stage runs, also for keys with an event a day; memory grows with the number of distinct keys, a few dozen bytes each, with `close_markers` plus the attributes of one record. Set `max_keys` when the keys come from untrusted data
    - Every keyed record gets attributes of its own, so the stage passes on a copy of the event, with shallow copies of the keyed records; an existing attribute of the same name is replaced. Unkeyed records and signals without a key expression are passed on as they are
    - A key expression that fails rejects the event
    - The stage holds no events back and does not count toward the [Hold Times](#hold-times)

#### Performance

The stage evaluates its key expression once per record, like an entry statement of the [Transform Stage](#transform-stage), and copies the keyed records; the three attributes are built once per key and event and shared by its records. Recording the stage's metrics costs nothing measurable: they count once per event and signal.

<!-- BEGIN benchreport:component:sequence -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| sequence, key from a record attribute | 818.8 ns | 1.23 µs | 11.1 | 1.22 M | ±6% |
| sequence, the same with its metrics recorded | 827.9 ns | 1.27 µs | 11.1 | 1.21 M | ±5% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `0cc7e2b`, 2026-12-18; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:sequence -->

### Sequence Check Stage

Checks the numbers the [Sequence Stage](#sequence-stage) wrote, per epoch, and counts every number as arrived in order, reordered, twice, late or lost. It passes every event on unchanged and records what it saw only once the event was passed on, so an event its sinks failed and a broker delivers again is no duplicate. A number missing for longer than `gap_timeout` counts as lost and is logged with its epoch and, with a `key` expression, the key it belongs to, e.g. the tenant.

**Type:** `sequence_check`

<!-- reference: stage/sequence_check -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `epoch_attr` | string | No | `tram.seq.epoch` | Attribute holding the epoch, as the sequence stage writes it |
| `number_attr` | string | No | `tram.seq.number` | Attribute holding the number of the event for the record's key |
| `count_attr` | string | No | `tram.seq.count` | Attribute holding how many records of the key the numbered event held |
| `burned_attr` | string | No | `tram.seq.burned` | Attribute that marks a burn marker of the sequence stage: it settles its number as burned instead of lost |
| `closed_attr` | string | No | `tram.seq.closed` | Attribute that marks a close marker of the sequence stage: the highest number of its epoch, which the stage sent when the epoch ended |
| `gap_timeout` | string | No | `5m` | How long a missing number, or a number with records missing, may still arrive before it counts as lost or incomplete, as a Go duration |
| `idle_ttl` | string | No | `0s` | How long an epoch is tracked without events, as a Go duration. `0s` tracks every epoch as long as the stage runs; a forgotten epoch starts anew with its next number, so a gap across the pause goes unseen |
| `key` | object | No | - | Optional CEL expressions per signal returning the key of a record, e.g. its tenant, to name it in the log when its numbers are lost. The epoch alone identifies the sequence; the key is only for people |

**Fields of `key`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | string | No | - | CEL expression returning the key of a log record |
| `metrics` | string | No | - | CEL expression returning the key of a metric data point |
| `traces` | string | No | - | CEL expression returning the key of a span |
<!-- /reference -->

**Example:** check the numbers at the end of a line, before the sink, and name the tenant of lost numbers:

```yaml
type: sequence_check
from: nats
spec:
  gap_timeout: 5m
  key:
    logs: "record.attributes.get_attr('tenant.id')"
```

**Outcomes:** every number is counted in `tram_stage_sequence_check_numbers_total` with one of these as `outcome`:

| Outcome | Meaning |
|---------|---------|
| `ok` | Arrived complete and in order |
| `reordered` | Arrived complete after a later number of its epoch |
| `duplicate` | The number, or records of it, arrived again; also a burn marker for a number that arrived, or the other way round, and a close marker sent again |
| `lost` | Did not arrive within `gap_timeout` |
| `late` | Arrived, or its burn or close marker arrived, after it was counted lost |
| `incomplete` | Records of the number were still missing after `gap_timeout`, e.g. a part of a split event |
| `burned` | A burn marker of the [Sequence Stage](#sequence-stage) arrived: the event failed after it was numbered and was never accepted, so the number is no loss |
| `closed` | A close marker of the [Sequence Stage](#sequence-stage) took the number: its epoch ended before it |
| `before_start` | Lower than the first number the check saw of its epoch; not checked |

**Metrics:** besides the node metrics of its line, the stage records metrics of its own, with the `line` and the `node` of the stage and the labels of the line's [`metrics.labels`](docs.md#labelling-the-metrics-of-a-line) as labels. Unlike the metrics of other components, they are on by default, as they are what the stage is for; the stage's [`metrics`](docs.md#choosing-the-metrics-of-a-component) turns each group off:

| Metric | Group | Type | Labels | Description |
|--------|-------|------|--------|-------------|
| `tram_stage_sequence_check_numbers_total` | `outcomes` | Counter | `line`, `node`, `outcome` | Numbers checked, by outcome |
| `tram_stage_sequence_check_unsequenced_total` | `outcomes` | Counter | `line`, `node`, `signal` | Records without an epoch or number, which the stage cannot check |
| `tram_stage_sequence_check_epochs` | `waiting` | Gauge | `line`, `node` | Epochs the stage tracks |
| `tram_stage_sequence_check_waiting` | `waiting` | Gauge | `line`, `node` | Numbers missing, or with records missing, within `gap_timeout` |

Every outcome and signal starts at 0 when the stage starts, so `increase()` and `rate()` count the first lost number of a line too.

A query for lost events of the last hour, per line:

```promql
sum by (line) (increase(tram_stage_sequence_check_numbers_total{outcome=~"lost|incomplete"}[1h])) > 0
```

??? note "Behavior"

    - The stage has to see every event of an epoch. Every instance of a Depot runs all its Lines, and instances that share a broker consumer each receive a part of the messages: with three instances, each check sees about every third number and reports the rest as lost. Run the check where one instance sees everything, e.g. in the Line that receives all data of its sink, behind lines that scale freely; or partition the events by `tram.seq.epoch` (a broker sink's `partition` expression) and give every partition a check line of its own, which then checks the path up to that sink rather than the delivery
    - An epoch is a UUIDv7, so its time tells when the sequence stage created it. If that is more than a minute after the check started, and with an `idle_ttl` also within the last `idle_ttl`, so the check cannot have forgotten it, the check saw the epoch begin and checks it from 1: a lost first number is lost. Otherwise, e.g. after the check starts or restarts amid a sequence, the epoch is checked from the first number the stage sees of it, and the numbers before are `before_start`, not lost. The minute covers clocks that differ between instances
    - A close marker of the sequence stage (`close_markers`) is the highest number of its epoch: the numbers before it that did not arrive count as lost after `gap_timeout`, as before any other number. Of an epoch the check saw begin but none of whose numbers arrived, all numbers before the marker count as lost; of one that began before the check started, or that the check may have forgotten, the marker is only the first number it sees. With an `idle_ttl` on both stages, give the check the longer one: the sequence stage sends the close marker of a quiet key its `idle_ttl` after the key's last event, and an epoch the check forgot by then cannot be checked to its end
    - Records of a number may arrive in several events, e.g. after a sink split an event; the stage adds them up against `tram.seq.count`, and more records than counted are a duplicate
    - Numbers of events that failed after the sequence stage are `burned` when the sequence stage sends `burn_markers`, and arrive downstream as markers too. Without markers, or when a marker could not be delivered (`tram_stage_sequence_burn_markers_total` with `outcome` `failed` or `dropped`), they are reported as lost; compare with `tram_stage_sequence_burned_total` of the sequence stage
    - With `idle_ttl: 0s` (the default) every epoch is tracked as long as the stage runs; every restart of the sequence stage adds an epoch per key. A forgotten epoch counts what it still waited for as lost and starts anew with its next number
    - The stage holds no events back and does not count toward the [Hold Times](#hold-times)

#### Performance

Measured behind the sequence stage, so every number is new; the cost of the check is the difference to the [Sequence Stage](#sequence-stage)'s rows. It reads the attributes of every record and tracks one entry per number; a `key` expression is evaluated once per number, not per record.

<!-- BEGIN benchreport:component:sequence-check -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| sequence and sequence_check in a row | 1.01 µs | 1.44 µs | 11.2 | 995 k | ±11% ⚠️ |
| sequence and sequence_check in a row, the check naming the key | 998.2 ns | 1.44 µs | 11.2 | 1.00 M | ±9% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `0cc7e2b`, 2026-12-18; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:sequence-check -->

### Transform Stage

Changes the attributes of log records, metric data points and spans, and of their scopes and resources, with the statements of the driver chosen by `driver`. The driver's options are under the driver's name, e.g. `cel:`. Use it to derive attributes from others, rename keys to a convention, cut long values, or remove attributes nobody should store. To look values up in a table, use the [Value Map Stage](#value-map-stage) instead; to encrypt or hash values, the [Encryption Stage](#encryption-stage).

**Type:** `transform`

<!-- reference: stage/transform -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The language of the statements: `cel` (Common Expression Language) |
| `on_error` | string | No | `skip` | What happens when a statement fails on a resource, scope or entry: `skip` the statement and keep the entry, `drop` the entry (or the resource or scope with its entries), or `reject` the event (`422` for OTLP clients) |
| `cel` | object | With `driver: cel` | - | Options of the `cel` driver, see below |

**Options of the `cel` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | []statement | No | - | Statements for logs |
| `metrics` | []statement | No | - | Statements for metrics, applied to their data points |
| `traces` | []statement | No | - | Statements for traces |

**Fields of each of `logs`, `metrics` and `traces`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `set` | string | No | - | Sets the attribute at this path to `value`: a string, bool, int, double or bytes. Replaces an existing value |
| `delete` | string | No | - | Removes the attribute at this path; a missing one is no error |
| `rename` | string | No | - | Moves the value of the attribute at this path to the key `to` in the same attributes, replacing a value there; a missing attribute is no error |
| `truncate` | string | No | - | Shortens the string value of the attribute at this path to `length` characters; other types stay as they are |
| `value` | string | No | - | CEL expression whose result `set` sets |
| `to` | string | No | - | Key that `rename` moves the value to, in the same attributes |
| `length` | int | No | - | Number of characters `truncate` keeps, at least 1 |
| `when` | string | No | - | Boolean CEL expression; the statement only runs where it returns `true` |
<!-- /reference -->

**Statements:** each has exactly one operation, `set`, `delete`, `rename` or `truncate`, which names the target path, its arguments and an optional `when`; their fields are above.

**Target paths and when statements run:** the path decides how often a statement runs, so a statement on the resource runs once per resource, not once per record that shares it:

| Path | Runs once per | CEL variables |
|------|---------------|---------------|
| `resource.attributes['key']` | resource | `resource` |
| `scope.attributes['key']` | scope | `resource`, `scope` |
| `attributes['key']` | log record, metric data point or span | `resource`, `scope`, and `record` (logs), `metric` and `datapoint` (metrics) or `span` (traces) |

```mermaid
flowchart LR
    event(["event, copied"]) --> resource["resource statements<br/>once per resource"]
    resource --> scope["scope statements<br/>once per scope"]
    scope --> entry["entry statements<br/>once per record, data point or span"]
    entry --> next(["next stage or sink"])
    resource -. "failed statement" .-> onerror{"on_error"}
    scope -.-> onerror
    entry -.-> onerror
    onerror -- skip --> continue["next statement"]
    onerror -- drop --> dropped["entry, scope or resource removed"]
    onerror -- reject --> rejected["event rejected, 422"]
```

Within a signal, the resource statements run first, then the scope statements, then the entry statements, each group in the order of the list. Keys go in single or double quotes.

**Target paths are no CEL:** `set`, `delete`, `rename` and `truncate` name the attribute a statement changes with one of the three paths above; CEL has no assignment, so the target cannot be an expression. Only `value` and `when` are CEL, with the [functions every CEL expression has](#-cel-expressions), e.g. `attr`, `get_attr`, `split` and `lowerAscii`. `attr` returns `null` for a missing attribute. `is_uuid` and `is_identifier` suit `when`, e.g. to delete a `tenant.id` that no later routing should trust: `{"delete": "attributes['tenant.id']", "when": "!is_uuid(record.attributes.get_attr('tenant.id'))"}`.

**Example:** derive the environment from the namespace, drop a secret, follow the semantic conventions and keep notes short:

```json
{
  "name": "normalize",
  "type": "transform",
  "from": "otlp-in",
  "spec": {
    "driver": "cel",
    "cel": {
      "logs": [
        {
          "set": "resource.attributes['deployment.environment']",
          "value": "attr(resource.attributes, 'k8s.namespace.name').split('-')[1]"
        },
        { "delete": "attributes['password']" },
        { "rename": "attributes['user']", "to": "user.name" },
        { "truncate": "attributes['note']", "length": 256 },
        {
          "set": "attributes['level']",
          "value": "record.severity_text.lowerAscii()",
          "when": "record.severity_text != ''"
        }
      ],
      "metrics": [
        { "rename": "attributes['http.method']", "to": "http.request.method" }
      ]
    }
  }
}
```

`examples/tests/otlp_with_transform.json` holds this line with test cases; run them with `tram test`.

**Metrics:** besides the node metrics of its line, the stage counts the statements that failed, with the `line`, the `node` of the stage, the `signal` and the labels of the line's [`metrics.labels`](docs.md#labelling-the-metrics-of-a-line) as labels. The count is off by default; the stage's [`metrics`](docs.md#choosing-the-metrics-of-a-component) turns it on:

| Metric | Group | Type | Labels | Description |
|--------|-------|------|--------|-------------|
| `tram_stage_transform_failed_total` | `failures` | Counter | `line`, `node`, `signal` | Statements that failed on a resource, scope or entry, whatever `on_error` then did |

The node metrics framework counts records and durations only, not failed statements, which is why the stage adds its own counter, created from the meter provider its factory passes. It is labeled like the node metrics, so every line and stage has a series of its own. The first failure in a minute is also logged as a warning with its error.

??? note "Behavior"

    - The stage changes a copy of the signals it has statements for; the event it receives is shared with sibling branches and stays as it is. Signals without statements are passed on as they are
    - A statement fails when an expression fails, e.g. on a missing attribute (`null` has no `split`), or returns a value that is no string, bool, int, double or bytes. With `on_error: skip`, use `when` or `attr(...) != null` to run a statement only where it applies, so the failed metric shows real problems
    - A resource or scope that an event does not have is created for statements that set something on it, and left out again otherwise
    - With `drop`, scopes and resources that lose all their entries are removed, and an event that loses all of them is not passed on
    - The statements are compiled when the line is created or updated, so an invalid statement fails the request, also as a [dry run](docs.md#dry-run), naming the statement and its signal
    - Each entry statement costs a CEL evaluation per log record, data point or span; resource and scope statements run once per resource and scope and cost little; prefer resource statements where the value is the same for all entries of a resource
    - The stage holds no events back and does not count toward the [Hold Times](#hold-times)

#### Performance

Entry statements are evaluated once per log record, data point or span, and every additional one adds its evaluation, while scope and resource statements are evaluated once per scope and resource. The rows are measured on the shapes of the [Value Map Stage](#value-map-stage) benchmark, so the two stages compare.

<!-- BEGIN benchreport:component:transform -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| transform (CEL), one entry statement | 823.9 ns | 1.27 µs | 13.1 | 1.21 M | ±7% |
| transform (CEL), four entry statements of a normalization | 1.04 µs | 1.63 µs | 18.1 | 963 k | ±4% |
| transform (CEL), one resource statement | 106.9 ns | 267.5 ns | 3.2 | 9.35 M | ±3% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:transform -->

### Validation Stage

Checks each incoming event as a whole — one OTLP request, one broker message, or one batch — against the rules of the driver chosen by `driver`, and passes it on, drops it, or rejects it. The driver's options are under the driver's name, e.g. `cel:`. To keep only matching records, use the [Filter Stage](#filter-stage).

**Type:** `validation`

<!-- reference: stage/validation -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The technology of the rules: `cel` (Common Expression Language) |
| `on_mismatch` | string | Yes | - | Action when a signal does not match its rule: `"drop"` or `"reject"` |
| `cel` | object | With `driver: cel` | - | Options of the `cel` driver, see below |

**Options of the `cel` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | string | No | - | CEL expression evaluated once for all logs of an event. Must return a boolean; an expression of another type fails when the Line is loaded. Without it, all logs match |
| `metrics` | string | No | - | CEL expression evaluated once for all metrics of an event. Must return a boolean; an expression of another type fails when the Line is loaded. Without it, all metrics match |
| `traces` | string | No | - | CEL expression evaluated once for all traces of an event. Must return a boolean; an expression of another type fails when the Line is loaded. Without it, all traces match |
<!-- /reference -->

**CEL Expression Context:**
- Each expression receives the complete payload of its signal type: `logs` (LogsData), `metrics` (MetricsData), or `traces` (TracesData), and has the [functions of every CEL expression](#-cel-expressions)
- An event can contain several signal types, e.g. after a batch stage. Each type present is checked with its own expression
- Use the full protobuf structure, e.g. `logs.resource_logs.all(...)`, and write the expression as a condition that every accepted delivery has to fulfil

**On Mismatch Behavior:**
- `drop` - Removes all data of the signal type that did not match. Other signal types of the event are still passed on; if nothing is left, nothing is passed on
- `reject` - Rejects the whole event with an error. The OTLP source answers with HTTP 422, the Broker Source rejects the message instead of redelivering it

**Example:** reject log deliveries in which a resource has no `service.name`:

```json
{
  "name": "require-service-name",
  "type": "validation",
  "from": "source",
  "spec": {
    "driver": "cel",
    "on_mismatch": "reject",
    "cel": {
      "logs": "logs.resource_logs.all(r, r.resource.attributes.exists(a, a.key == 'service.name'))"
    }
  }
}
```

**Additional Examples:**

Drop metric deliveries that contain a metric without a name:
```json
{
  "driver": "cel",
  "on_mismatch": "drop",
  "cel": {
    "metrics": "metrics.resource_metrics.all(r, r.scope_metrics.all(s, s.metrics.all(m, m.name != '')))"
  }
}
```

Reject trace deliveries that contain a span without a valid trace ID:
```json
{
  "driver": "cel",
  "on_mismatch": "reject",
  "cel": {
    "traces": "traces.resource_spans.all(r, r.scope_spans.all(s, s.spans.all(span, size(span.trace_id) == 16)))"
  }
}
```

Reject log deliveries that contain a record whose `tenant.id` is not a lowercase UUID, with [`is_uuid`](#-cel-expressions). Checking a value that a [Broker Sink](#broker-sink) puts into its NATS subjects keeps out dots, whitespace and wildcards, which would make the subject invalid or change its meaning:
```json
{
  "driver": "cel",
  "on_mismatch": "reject",
  "cel": {
    "logs": "logs.resource_logs.all(r, r.scope_logs.all(s, s.log_records.all(record, record.attributes.exists(a, a.key == 'tenant.id' && is_uuid(a.value.string_value)))))"
  }
}
```

Reject log deliveries whose resources have no `service.name` that is safe as a token of a subject, with [`is_identifier`](#-cel-expressions):
```json
{
  "driver": "cel",
  "on_mismatch": "reject",
  "cel": {
    "logs": "logs.resource_logs.all(r, r.resource.attributes.exists(a, a.key == 'service.name' && is_identifier(a.value.string_value)))"
  }
}
```

For a format of your own, `matches` takes an RE2 regular expression. It finds the pattern anywhere in the value, so anchor it with `^` and `$`, e.g. `a.value.string_value.matches('^team-[0-9]+$')`.

??? note "Behavior"

    - The decision applies to the whole event. An expression like `log_records.exists(record, record.severity_text == 'ERROR')` passes on a delivery with one ERROR and many INFO records in full, including the INFO records
    - A rule that fails for an event, e.g. a CEL expression accessing a missing list index, rejects the whole event regardless of `on_mismatch`. The OTLP source answers with HTTP 422, the Broker Source rejects the message instead of redelivering it
    - Place validation stages with `on_mismatch: reject` before a batch stage, so one invalid delivery does not reject the deliveries batched with it

#### Performance

An expression that only looks at resources is far cheaper than one that walks every record, since there are far fewer resources than records; prefer resource-level rules where they suffice.

<!-- BEGIN benchreport:component:validation -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| validation (CEL), record-level expression | 455.6 ns | 569.2 ns | 5.1 | 2.19 M | ±4% |
| validation (CEL), resource-level expression | 10.4 ns | 12.3 ns | 0.1 | 95.85 M | ±24% ⚠️ |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:validation -->

### Value Map Stage

Looks up a source attribute in a table for every record and sets a target attribute to the mapped value, or to `default` on a miss (missing attribute or no table entry). A source value maps to a list of values, and the record is passed on **once per value**, each copy with one of them: a tenant with four interested Lines becomes four records, one per Line. Nothing is filtered, dropped or held back. It maps values by data, a table; to compute attributes from others by logic, use the [Transform Stage](#transform-stage), e.g. after this stage on its result.

The table comes from the driver `driver` names:

- **`static`**: the table is part of the spec, embedded in `table` or read from the JSON file `table_ref`. In a Kubernetes `Line` resource, `table` can come from config maps selected by label; with `merge: union`, a key in several config maps maps to all their values, so a table can keep one config map per link (see [Config Maps](internal/adapters/k8scrd/README.md#config-maps))
- **`nats_kv`**: the table is a NATS JetStream key-value bucket with one key per pair of values, `<prefix>.<source value>.<target value>`. Adding or removing a value is putting or deleting one key, e.g. `nats kv put routing links.tenant-a.line-1 ""`; the KV value is ignored

**Type:** `value_map`

<!-- reference: stage/value_map -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | Where the table is kept: `static` (in the spec or a file) or `nats_kv` (a NATS JetStream key-value bucket) |
| `source_attr` | string | Yes | - | Attribute whose value is looked up |
| `target_attr` | string | Yes | - | Attribute set to the result of the lookup. An existing attribute of that name is replaced. A record whose source value maps to several values is passed on once per value, each copy with one of them |
| `default` | string | Yes | - | Value set when the source attribute is missing or its value has no table entry |
| `level` | string | No | `record` | Level the source attribute is read from: `record` (the record's own attributes) or `resource` (the attributes of the record's resource) |
| `ready_timeout` | string | No | `1m` | How long the stage waits for the first complete copy of its table before the line's source starts, and an event before it fails. A table kept outside the spec, like `nats_kv`, is loaded when the line starts |
| `nats_kv` | object | With `driver: nats_kv` | - | Options of the `nats_kv` driver, see below |
| `static` | object | With `driver: static` | - | Options of the `static` driver, see below |

**Options of the `nats_kv` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `url` | string | Yes | - | URL of the NATS server, e.g. `nats://nats:4222` |
| `bucket` | string | Yes | - | Key-value bucket that holds the table. TRAM only reads it; create it and write the keys outside TRAM |
| `prefix` | string | No | - | Keys of the table are `<prefix>.<source value>.<target value>`; without a prefix, `<source value>.<target value>`. The source value ends at the first dot after the prefix, so target values may contain dots, source values may not. Keys of another form are skipped. The KV value of a key is ignored |
| `resync` | string | No | `10m` | Interval of complete reloads of the bucket, a safety net for changes the watcher missed; every reconnect reloads as well |

**Options of the `static` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `table` | map of []string | One of `table`, `table_ref` | - | Embedded lookup table: a source value maps to a target value or a list of target values, e.g. `{"tenant-a": ["line-1", "line-2"]}`; a single string is a list of one. In a Kubernetes `Line` resource, the table can come from config maps selected by label, which keeps large tables out of the resource; see Config Maps |
| `table_ref` | string | One of `table_ref`, `table` | - | Path to a JSON file that holds the lookup table as an object of the same form as `table`. Read once when the stage is created; an unreadable file or invalid JSON is rejected. Exactly one of `table` and `table_ref` has to be set |
<!-- /reference -->

The target attribute is always set on the record itself, whatever `level` the source attribute is read from. A source value that is not a string cannot have a table entry and receives the default value.

**Example:** translate a `team` attribute into a `team.id` attribute; `team-0` has two:

```json
{
  "name": "team-ids",
  "type": "value_map",
  "from": "otlp-in",
  "spec": {
    "source_attr": "team",
    "target_attr": "team.id",
    "default": "unassigned",
    "driver": "static",
    "static": {
      "table": {
        "team-0": ["cart", "checkout"],
        "team-1": "search"
      }
    }
  }
}
```

**Example:** route tenants to Lines from a NATS KV bucket, one key per link:

```yaml
type: value_map
spec:
  source_attr: example.tenant.id
  target_attr: example.line
  default: unknown
  driver: nats_kv
  nats_kv:
    url: nats://nats:4222
    bucket: routing
    prefix: links          # keys: links.<tenant>.<line>
```

**Metrics:** besides the node metrics of its line, the stage records metrics of its own, with the `line` and the `node` of the stage and the labels of the line's [`metrics.labels`](docs.md#labelling-the-metrics-of-a-line) as labels. They are off by default; the stage's [`metrics`](docs.md#choosing-the-metrics-of-a-component) turns on `lookups` for the counters per record and `tables` for the state of the table:

| Metric | Group | Type | Labels | Description |
|--------|-------|------|--------|-------------|
| `tram_stage_value_map_mapped_total` | `lookups` | Counter | `line`, `node`, `signal` | Records whose source value the table maps, which received the mapped values |
| `tram_stage_value_map_lookup_missing_attr_total` | `lookups` | Counter | `line`, `node`, `signal` | Records without the source attribute, which received the default value |
| `tram_stage_value_map_lookup_no_entry_total` | `lookups` | Counter | `line`, `node`, `signal` | Records whose source value has no table entry, which received the default value |
| `tram_stage_value_map_values_total` | `lookups` | Counter | `line`, `node`, `signal` | Records the stage passed on, one per value of a mapped record; against `mapped` it shows the fan-out |
| `tram_stage_value_map_table_keys` | `tables` | Gauge | `line`, `node` | Keys of the local copy of the table |
| `tram_stage_value_map_table_values` | `tables` | Gauge | `line`, `node` | Values of all keys of the local copy |
| `tram_stage_value_map_table_staleness_seconds` | `tables` | Gauge | `line`, `node` | Time since the copy was last known to be complete and current; grows while `nats_kv` cannot reach NATS |
| `tram_stage_value_map_table_connected` | `tables` | Gauge | `line`, `node` | 1 while the table is connected to where it is kept, always 1 for `static` |
| `tram_stage_value_map_table_updates_total` | `tables` | Counter | `line`, `node`, `op` | Updates applied to the copy, `op` is `put` and `delete` per value, `resync` per complete load |

The node metrics framework counts records and durations only, not lookup outcomes, which is why the stage adds its own metrics, created from the meter provider its factory passes. They are labeled like the node metrics, so every line and stage has a series of its own.

??? note "Behavior"

    - A lookup miss is a defined state, not an error: the record is still passed on, with the target attribute set to `default`
    - A source value that maps to several values is passed on once per value, in the order of the table (`static`) or sorted (`nats_kv`), duplicates removed; an empty list is a miss. Everything after the stage sees the copies as records of their own: a second `value_map` keyed by the result, filters and the routing expressions of the sinks work per copy, so one tenant can go to a shared and a dedicated Line at once. A metric's data points are copied, the metric stays one
    - The copies cost memory and CPU per value, and the sinks send each of them. The copies are one event: if one of them fails at its sink, the event fails for its source, and a source that retries, such as the broker source, delivers it again, so the other copies are sent downstream again as well (at least once)
    - With fan-out, `tram_node_records_out_total` of the stage counts every copy, so it can exceed `tram_node_records_total`; the share a stage drops does not apply to it
    - Every record is annotated, so the stage always passes on a copy of the event: the containers it annotates (records of each signal) are rebuilt, resources, scopes and metric metadata are shared
    - Lookups read a copy of the table in memory, never over the network. `static` tables are fixed while the line runs; to change one, update the line with a changed spec, through the API, the config sync or a `Line` resource, or change the config maps a `Line` resource selects its table from; an update with just a changed spec replaces the stage without touching the source
    - `nats_kv` loads the bucket when the line starts and then applies every change as NATS reports it, deletions included. It loads the whole bucket again every `resync` and after every reconnect. While NATS cannot be reached, the stage keeps mapping with the last copy; `tram_stage_value_map_table_staleness_seconds` shows for how long. Do not let links expire through the bucket's `max_age`: NATS reports expiry only with subject delete markers (NATS 2.11 and later); delete them instead
    - The line's source runs only once the table is loaded, at most `ready_timeout`; then the run fails and is retried like a failed source. An event that reaches a stage whose table is not loaded yet, e.g. after the stage was replaced while the source kept running, waits for it as well and fails after `ready_timeout`, so the source can retry it
    - The stage holds no events back and does not count toward the [Hold Times](#hold-times)

#### Performance

Mapping a resource attribute runs once per resource instead of once per record, so it is cheaper where the source attribute lives on the resource.

<!-- BEGIN benchreport:component:value-map -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| value_map, mapping a record attribute | 157.4 ns | 371.1 ns | 5.0 | 6.35 M | ±3% |
| value_map, mapping a resource attribute | 153.6 ns | 364.0 ns | 5.0 | 6.51 M | ±1% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:value-map -->

---

## 📤 Sinks

Sinks are the terminal points of a line that consume or export data.

### Available Sinks

| Type | Description |
|------|-------------|
| [`broker`](#broker-sink) | Sends OTLP data to a message broker through a driver (NATS JetStream, Kafka, AMQP 1.0), with the subject, topic or address of each record computed by CEL |
| [`buffer`](#buffer-sink) | Stores OTLP data durably in a queue on the instance's disk through a driver (SQLite), for a Buffer Source to deliver; see [Buffers](#buffers) |
| [`debug`](#debug-sink) | Writes events to the log (stderr) for debugging and development |
| [`noop`](#no-op-sink) | Drops every event, e.g. to measure a line without anything downstream |
| [`object_storage`](#object-storage-sink) | Stores OTLP signal groups as objects through a driver (S3 and S3-compatible storage) |
| [`otlp`](#otlp-sink) | Sends OTLP-encoded events via HTTP to an OpenTelemetry endpoint |

### Broker Sink

Sends OTLP data to a message broker chosen by `driver` (driver options under `nats:`, `kafka:`, `amqp:`). A CEL expression per signal, `destination`, computes each record's subject, topic or address; the records of one signal and address become one message, optionally compressed (see [Compression](#broker-compression)). With `claim_check`, the message bodies are stored in object storage and the broker carries only small claims (see [Claim Check](#broker-claim-check)). The broker is set up outside TRAM: the sink creates no lines, topics or queues.

**Type:** `broker`

<!-- reference: sink/broker -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The broker: `nats` (NATS JetStream), `kafka` (Apache Kafka and compatible brokers) or `amqp` (AMQP 1.0) |
| `destination` | object | Yes | - | CEL expressions per signal (`logs`, `metrics`, `traces`, at least one) that return the address of each record, e.g. the NATS subject. Signals without an expression are not sent |
| `max_pending` | int | No | `256` | How many messages the sink sends before it waits for their acknowledgements. The broker has to store them as they arrive |
| `partition` | object | No | - | Spreads records over partitions, see Partitioning |
| `oversize` | string | No | `reject` | What the sink does with a message larger than the limit: `reject` the event, or `split` its records over messages that fit, see Oversize |
| `max_payload_bytes` | int | No | `the broker's limit` | Largest message body the sink sends, in bytes. The broker's own limit, e.g. NATS `max_payload`, applies too, so this can only lower it |
| `compression` | string | No | `none` | Compresses every message body: `none`, `gzip` or `zstd`, see Compression. Sources read compressed and plain bodies alike, so it needs no setting there |
| `claim_check` | object | No | - | Stores message bodies as objects and sends a claim in their place, see Claim check |
| `amqp` | object | With `driver: amqp` | - | Options of the `amqp` driver, see below |
| `kafka` | object | With `driver: kafka` | - | Options of the `kafka` driver, see below |
| `nats` | object | With `driver: nats` | - | Options of the `nats` driver, see below |

**Fields of `destination`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | string | One of `logs`, `metrics`, `traces` | - | CEL expression returning the address of a log record, e.g. the NATS subject |
| `metrics` | string | One of `metrics`, `logs`, `traces` | - | CEL expression returning the address of a metric data point |
| `traces` | string | One of `traces`, `logs`, `metrics` | - | CEL expression returning the address of a span |

**Fields of `partition`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `count` | int | Yes | - | Number of partitions, from 1 to 1024 |
| `logs` | string | No | - | CEL expression returning the key of a log record, with `destination.logs`. It has the same variables as the `destination` expression, without `partition` |
| `metrics` | string | No | - | CEL expression returning the key of a metric data point, with `destination.metrics` |
| `traces` | string | No | - | CEL expression returning the key of a span, with `destination.traces` |

**Fields of `claim_check`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The object storage: `s3` (AWS and S3-compatible stores). Its options go under its name, as in the Object Storage Sink |
| `key` | object | Yes | - | CEL expressions per signal that return the key prefix of each record's object, e.g. a tenant. Only signals with an expression go through the claim check; the others stay in the message |
| `threshold_bytes` | int | No | `0` | Bodies up to this size in bytes stay in the message; 0 stores every body. A body larger than the broker's limit is always stored |
| `timeout` | string | No | `5s` | Timeout for each upload as a Go duration. Use 0s for no timeout |

**Fields of `key`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | string | One of `logs`, `metrics`, `traces` | - | CEL expression returning the key prefix of a log record's object |
| `metrics` | string | One of `metrics`, `logs`, `traces` | - | CEL expression returning the key prefix of a metric data point's object |
| `traces` | string | One of `traces`, `logs`, `metrics` | - | CEL expression returning the key prefix of a span's object |

**Options of the `amqp` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `url` | string | Yes | - | Broker URL, `amqp://host:5672` or `amqps://host:5671` |
| `username` | string | With `password` | - | User name for SASL PLAIN, together with `password`; without both, the connection uses SASL ANONYMOUS. In a `Line` resource, take it from a secret with `valueFrom.secretKeyRef` |
| `password` | string | With `username` | - | Password for SASL PLAIN, together with `username`. In a `Line` resource, take it from a secret with `valueFrom.secretKeyRef` |
| `insecure_skip_verify` | bool | No | `false` | Skip the verification of the broker's certificate with `amqps`, for tests only |
| `max_message_bytes` | int | No | `only the limit the broker announces per address` | Largest message sent; a larger one rejects the event |
| `anonymous_relay` | bool | No | `false` | Send every message on one anonymous sender link |

**Options of the `kafka` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `brokers` | []string | Yes | - | Seed brokers, `host:port` |
| `tls` | object | No | - | Connect with TLS and the system's certificate authorities; `insecure_skip_verify: true` skips the verification, for tests only |
| `sasl` | object | No | - | Authenticate with SASL, see its fields below |
| `max_message_bytes` | int | No | `1048576 (1 MiB)` | Largest message sent; a larger one rejects the event. Keep it at or below the broker's `message.max.bytes`, at most 1 GiB |

**Fields of `tls`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `insecure_skip_verify` | bool | No | - | Skip the verification of the broker's certificate, for tests only |

**Fields of `sasl`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `mechanism` | string | Yes | - | The SASL mechanism: `plain`, `scram-sha-256` or `scram-sha-512` |
| `username` | string | Yes | - | User name. In a `Line` resource, take it from a secret with `valueFrom.secretKeyRef` |
| `password` | string | Yes | - | Password. In a `Line` resource, take it from a secret with `valueFrom.secretKeyRef` |

**Options of the `nats` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `url` | string | Yes | - | NATS server URL, e.g. `nats://localhost:4222` |
<!-- /reference -->

**CEL Expression Context:**

| Expression | Variables |
|------------|-----------|
| `logs` | `logs` (payload), `resource` (Resource), `scope` (InstrumentationScope), `record` (LogRecord) |
| `metrics` | `metrics` (payload), `resource`, `scope`, `metric` (Metric), `datapoint` (the data point; its type depends on the metric type) |
| `traces` | `traces` (payload), `resource`, `scope`, `span` (Span) |

With partitioning, the expressions also have `partition` (int), the partition of the record, data point or span.

- Each expression is evaluated once per log record, metric data point and span and must return a string. The payload variable holds only the current log record, metric or span with its resource and scope, so `[0]` indexes address it, e.g. `logs.resource_logs[0].scope_logs[0].log_records[0]`. For metrics it holds the whole metric with all its data points
- `resource` and `scope` are empty messages when the payload has none. Field names follow the OTLP protobuf definitions, e.g. `record.severity_text`, `datapoint.attributes`
- Metrics are routed per data point: a metric whose data points resolve to different addresses is split into one metric per address, each with the metric's name, description, unit, metadata and type-specific fields. A metric whose data points all resolve to the same address is sent as it is
- A metric without data points is evaluated once without `datapoint`; an expression that reads it fails for that metric and rejects the event
- `get_attr(key)` on an attribute list returns the string value of an attribute, or `""` if it is missing, e.g. `resource.attributes.get_attr('service.name')`; `attr`, the string functions and the rest of the [functions of every CEL expression](#-cel-expressions) work as well, e.g. `'logs.' + attr(resource.attributes, 'tenant').lowerAscii()`

**Example:**

```json
{
  "name": "to-lines",
  "type": "broker",
  "from": "map-line",
  "spec": {
    "driver": "nats",
    "nats": { "url": "nats://localhost:4222" },
    "destination": {
      "logs": "'audit.' + record.attributes.get_attr('example.line') + '.logs'"
    },
    "max_pending": 256
  }
}
```

??? note "Behavior"

    - **One signal per address.** Messages name no signal, so a consumer can only decode an address that holds one signal. Give each signal its own addresses, e.g. by a signal token in the subject
    - Records keep their resource and scope. If all records of a signal resolve to the same address, the payload is sent unchanged. Resources that appear in several entries of an event, e.g. after a `batch` stage, stay separate entries in the message, which OTLP allows
    - An event is rejected if a `destination` expression fails for one of its records, does not return a string, or returns an address the driver refuses, e.g. a NATS subject with an empty token, whitespace or a wildcard. `get_attr` returns `""` for a missing attribute, so `'logs.' + ...get_attr('team')` gives the invalid `logs.` for records without it. The OTLP source answers with HTTP 422, the Broker Source rejects the message instead of redelivering it
    - A message larger than the broker accepts (NATS: the server's `max_payload`) rejects the event instead of failing on every retry. Messages of the event sent before it stay sent. Keep batches small enough that the largest message per address stays below the limit
    - The sink encodes and sends the messages of an event one after another without waiting in between, and reports success once the broker has acknowledged every message. If one cannot be sent or is not acknowledged within 10 seconds, the event fails and the source retries it, so messages already stored are stored again
    - **NATS:** JetStream stores each message in the stream whose subjects cover its subject; a subject no stream covers fails the publish (`503` at the OTLP source). Set the streams up before the sink sends, e.g. with NACK or the `nats` CLI
    - **NATS:** each sink has its own connection. A lost connection is retried every 2 seconds, with up to 1 second of jitter, for as long as the sink runs. While disconnected, publishing fails at once instead of being buffered, so the OTLP source answers with `503` and clients retry until NATS is back. A connection cut without either side noticing, as in a network partition, is found by NATS's pings; until then, publishes wait up to 10 seconds for their acknowledgement, at most `max_pending` at once
    - **Kafka:** addresses are topics, which may contain letters, digits, `.`, `_` and `-`, at most 249 characters. A topic that does not exist fails the send after a few metadata retries (`503` at the OTLP source); TRAM creates no topics. Messages have no key, so Kafka spreads them over the topic's partitions; with partitioning, put the partition into the topic name
    - **Kafka:** `max_pending` bounds the records buffered and in flight; a record not acknowledged within 10 seconds, retries included, fails the event
    - **AMQP:** addresses are in the broker's form; the sink refuses only empty addresses and whitespace and leaves the rest to the broker. By default each address gets its own sender link on one connection. With `anonymous_relay: true`, every message goes over a single anonymous sender link with the address in its `to` property (for dynamic topics on brokers that support the AMQP 1.0 ANONYMOUS-RELAY extension). Up to `max_pending` messages are sent at once, each waiting for the broker's disposition for up to 10 seconds
    - **AMQP:** a connection is opened by one attempt at a time, which may take up to 10 seconds; a lost one is opened again on the next message, also when the broker settled no message for 10 seconds, as on a connection cut by a network partition. Once an attempt fails, every message fails at once until the next attempt, 1 second later at first and doubled after each further failure up to 30 seconds, so the OTLP source answers `503` in milliseconds and clients retry until the broker is back, instead of each event holding its memory for a connect timeout. After a lost connection, messages wait up to half a second for the attempt to open it again; while the Line starts, for as long as their deadline allows

#### Broker Partitioning

With `partition`, the sink computes a partition per record from a key, e.g. the tenant, and gives it to the `destination` expressions as `partition`. Put it into the address, e.g. `'audit.' + string(partition) + '.' + ...`, and set up one line per partition, so each line holds a part of the data and the lines can be led by different servers.

Its fields are above, under `partition`.

- The partition of a key is its 32-bit FNV-1a hash modulo `count`, the same as the former NATS sink's. It never changes, so consumers can compute which partition holds a key; the [Broker Source](#broker-source) does so with its `partition` field
- An expression for the key that fails or does not return a string rejects the event. A missing attribute gives the key `""`, which is a valid key like any other
- Changing `count` moves keys to other partitions. Data already stored stays where it is, so changing it is a migration

#### Oversize

The broker refuses a message larger than its limit, e.g. NATS `max_payload` (1 MB by default), and would refuse it again. By default (`oversize: reject`), the sink rejects the event. With `oversize: split`, it splits the records of such a message (log records, spans or data points) over messages to the same address that fit, each with copies of the resource and scope of its records, in their order:

- **The limit** is the broker's, or `max_payload_bytes` if that is lower. Without `split`, `max_payload_bytes` rejects larger events, too, before anything of them is sent
- **A single record** larger than the limit rejects the event
- **Delivery stays at least once:** the messages of an event are sent one after another; if one fails, those already published stay, and the retry of the event sends them again

```json
{
  "name": "to-nats",
  "type": "broker",
  "spec": {
    "driver": "nats",
    "nats": { "url": "nats://nats:4222" },
    "destination": { "logs": "'logs.' + resource.attributes.get_attr('service.name')" },
    "oversize": "split",
    "max_payload_bytes": 524288
  }
}
```

#### Broker Compression

With `compression: zstd` or `gzip`, the sink compresses every message body, see [Compression](#compression). The body carries no header or property naming it; the [Broker Source](#broker-source) recognizes it by its first bytes. Consumers other than TRAM have to decompress themselves: the body is a gzip line or a zstd frame of the OTLP protobuf.

- `max_payload_bytes`, the broker's limit and `oversize: split` measure the compressed body
- **Kafka** can compress batches itself (producer option); compressing in the sink as well gains little there

#### Broker Claim Check

With `claim_check`, the sink stores each message body as an object and publishes a small claim in its place; a [Broker Source](#broker-source) with `claim_check` fetches the object and passes on its data as if it had come in the message. The broker then carries only claims of a few hundred bytes, so its message size limit and disk no longer bound the data, and the same works with every driver. The object storage is the one of the [Object Storage Sink](#object-storage-sink), with the same driver options:

```yaml
# sink
type: broker
spec:
  driver: nats
  nats: { url: nats://nats:4222 }
  destination:
    logs: "'audit.' + resource.attributes.get_attr('tenant') + '.logs'"
  compression: zstd
  claim_check:
    driver: s3
    s3: { endpoint: https://s3.example.com, bucket: tram-claims }
    key:
      logs: "resource.attributes.get_attr('tenant') + '/' + timefmt('%Y/%m/%d/')"
    threshold_bytes: 65536
---
# source
type: broker
spec:
  driver: nats
  signal: logs
  nats: { url: nats://nats:4222, subject: audit.tenant-a.logs, durable: audit }
  claim_check:
    driver: s3
    s3: { endpoint: https://s3.example.com, bucket: tram-claims }
```

- **Per signal and key.** `key` holds a CEL expression per signal, with the variables of the `destination` expressions (and `timefmt`, as in the Object Storage Sink). It returns the key prefix of a record's object, e.g. its tenant, so each tenant's data lands under its own prefix. The records of one signal, address and prefix become one object; one address with several prefixes publishes one claim per prefix. Signals without an expression stay in the message
- **Order:** the sink groups the records, encodes each group as OTLP protobuf, compresses it with `compression`, stores it as `<prefix><UUIDv7>.otlp.pb` (`.gz`, `.zst` when compressed, with the content encoding set) and publishes the claim. All objects of an event are stored, up to 8 at once, before any of its messages is published
- **Threshold:** bodies up to `threshold_bytes` stay in the message, larger ones are stored; with 0, every body of the signal is stored. A body above the broker's limit is stored whatever the threshold, so `oversize` and `max_payload_bytes` apply only to bodies that stay in the message
- **Failures:** a store that fails or does not answer within `timeout` fails the event, and the source retries it; nothing of the event is published. A key the store refuses, e.g. with an empty path segment, rejects the event. Objects stored before a failure stay without a claim
- **Cleanup:** TRAM deletes no objects: a claim may be delivered again, and several sources may read it. Give the bucket a lifecycle rule that expires objects after the longest time a message can stay in the broker, retries included. This also removes objects left by failed events
- **Access:** the sink needs to put objects, the source to get them. The source reads only from the bucket in its own options and rejects a claim that points to another bucket. Moving to another bucket therefore rejects the claims still in the broker; drain it first
- **The claim is a CloudEvent** (version 1.0, JSON event format, see [0028](docs/adr/0028-claims-are-cloudevents.md)), so any CloudEvents library reads it. `dataref` is the object's URI, `s3://<bucket>/<key>`, with the key percent-encoded where a URI needs it and without the endpoint; `datasize` and `datasha256` are the object's size and SHA-256, which the source checks. Consumers other than TRAM fetch the object from their endpoint and read it like a message body:

    ```json
    {"specversion":"1.0","id":"019b1c2e-…","source":"/tram/sinks/claims","type":"io.github.go-tram.otlp.logs",
     "time":"2026-12-14T10:00:00.123456789Z","datacontenttype":"application/x-protobuf",
     "dataref":"s3://tram-claims/resource=postgres_0322ac8e…/20261214T100000.123456Z_019b1c2e-….otlp.pb.zst",
     "datasize":81234,"datasha256":"…"}
    ```

    `id` is the UUIDv7 in the object's name, `source` names the sink, and `type` ends with the signal. A Broker Source also accepts claims of other producers: it needs `dataref`, `datasize`, `datasha256`, any `id`, `source` and `type`, and, if set, `datacontenttype` `application/x-protobuf`. `dataref` must point to the source's own bucket. Claims of TRAM 0.13.0 (`{"tram.claim":…}`) are rejected; drain the broker before upgrading

**Metrics of the claim check:** a Broker Sink and a Broker Source with `claim_check` measure their object storage, with the `line`, the `node` and the labels of the line's [`metrics.labels`](docs.md#labelling-the-metrics-of-a-line) as labels and `use` set to `claim_check`. They are off by default; the component's [`metrics`](docs.md#choosing-the-metrics-of-a-component) turns on `operations` for the counters, `durations` and `sizes` for the histograms, which add a series per bucket:

| Metric | Group | Type | Labels | Description |
|--------|-------|------|--------|-------------|
| `tram_sink_broker_claim_check_puts_total` | `operations` | Counter | `line`, `node`, `use`, `outcome` | Bodies the sink stored; `outcome` is `ok`, `not_found`, `rejected`, `cancelled` (the caller gave up or `timeout` expired) or `error` |
| `tram_sink_broker_claim_check_put_duration_seconds` | `durations` | Histogram | `line`, `node`, `use`, `outcome` | Time storing a body took |
| `tram_sink_broker_claim_check_put_bytes` | `sizes` | Histogram | `line`, `node`, `use`, `outcome` | Size of the bodies stored, after compression |
| `tram_source_broker_claim_check_gets_total` | `operations` | Counter | `line`, `node`, `use`, `outcome` | Objects the source fetched for claims |
| `tram_source_broker_claim_check_get_duration_seconds` | `durations` | Histogram | `line`, `node`, `use`, `outcome` | Time until the object's body started to arrive |
| `tram_source_broker_claim_check_get_bytes` | `sizes` | Histogram | `line`, `node`, `use` | Bytes read from an object |

```yaml
sinks:
  - name: audit
    type: broker
    metrics: { operations: true }
    spec: { ... }
```

#### Performance

Every message waits for the broker's acknowledgement, which dominates small events; put a batch stage before the sink, so fewer, larger messages are published. The drivers differ most there; in the benchmarks, a single Kafka publish waits much longer than one to NATS or AMQP, so with Kafka a batch stage or many concurrent callers matter even more. Up to about ten addresses per event change the cost per record little; with hundreds, e.g. when a line routes a batch to many tenants, messages get small and the cost per record grows several times, up to a message per record. Batch per address where possible, or route to fewer, coarser addresses first.

<!-- BEGIN benchreport:component:broker-sink -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| Broker sink (NATS): group and publish, 10 subjects | 2.88 µs | 3.95 µs | 24.2 | 347 k | ±5% |
| Broker sink (NATS): group and publish, 1 subject | 3.06 µs | 3.68 µs | 23.1 | 327 k | ±3% |
| Broker sink (NATS): group and publish, 100 subjects | 3.87 µs | 5.50 µs | 30.3 | 258 k | ±3% |
| Broker sink (NATS): group and publish, 1,000 subjects (a message per record) | 5.73 µs | 8.53 µs | 55.1 | 174 k | ±4% |
| Broker sink (Kafka): group and publish, 10 topics | 13.35 µs | 4.64 µs | 24.2 | 75 k | ±4% |
| Broker sink (AMQP): group and publish, 10 queues | 3.41 µs | 4.65 µs | 24.2 | 293 k | ±6% |
| Broker sink (in-memory broker): group and publish, 10 addresses | 1.82 µs | 1.90 µs | 12.0 | 551 k | ±38% ⚠️ |
| Broker sink (in-memory broker): the same with claim check (in-memory store), 10 objects | 2.69 µs | 3.98 µs | 24.1 | 371 k | ±13% ⚠️ |

| Component | Per event | CPU per event | Allocs per event | Spread |
|---|---|---|---|---|
| Broker sink (NATS): one record (waits for the acknowledgement) | 43.55 µs | 30.96 µs | 60 | ±7% |
| Broker sink (Kafka): one record (waits for the acknowledgement) | 10.6 ms | 212.50 µs | 79 | ±18% ⚠️ |
| Broker sink (AMQP): one record (waits for the acknowledgement) | 67.37 µs | 48.62 µs | 64 | ±89% ⚠️ |
| Broker sink (NATS): 64 KiB body in the message | 108.79 µs | 98.03 µs | 40 | ±2% |
| Broker sink (NATS): 64 KiB body with claim check (SeaweedFS) | 1.1 ms | 500.47 µs | 411 | ±198% ⚠️ |
| Broker sink (NATS): 512 KiB body in the message | 495.46 µs | 444.56 µs | 41 | ±20% ⚠️ |
| Broker sink (NATS): 512 KiB body with claim check (SeaweedFS) | 3.8 ms | 1.6 ms | 756 | ±4% |
| Broker sink (NATS): 1 MiB body with claim check (SeaweedFS) | 7.1 ms | 2.9 ms | 1144 | ±5% |
| Broker sink (NATS): 8 MiB body with claim check (SeaweedFS) | 40.0 ms | 14.1 ms | 6547 | ±6% |
| Broker sink (Kafka): 1 MiB body with claim check (SeaweedFS) | 18.3 ms | 3.1 ms | 1199 | ±340% ⚠️ |
| Broker sink (AMQP): 1 MiB body with claim check (SeaweedFS) | 7.2 ms | 3.0 ms | 1152 | ±435% ⚠️ |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:broker-sink -->

### Buffer Sink

Stores every event durably in a queue on the instance's disk, from which a [Buffer Source](#buffer-source) of the same instance delivers it. The sink returns once the event is synced to disk, so an OTLP client gets `200`, and a Broker Source acknowledges its message, when the event is stored, not when it is delivered; see [Buffers](#buffers). With [`compression`](#compression), payloads are stored compressed; `max_bytes` and the disk then hold correspondingly more events.

**Type:** `buffer`

<!-- reference: sink/buffer -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The storage of the queue: `sqlite` |
| `queue` | string | Yes | - | The queue to write: letters, digits and `. _ -`, starting with a letter or digit. SQLite keeps it in `<data dir>/<queue>.db` |
| `max_pending` | int | No | `256` | Events handed to the queue but not yet synced; the sink waits beyond it |
| `max_age` | string | No | `24h` | How long an event waits for its delivery at most, as a Go duration. It is kept with the queue, so its readers and drains know it |
| `max_bytes` | int | No | `1073741824 (1 GiB)` | Size of the stored payloads at which the sink refuses further events with an error sources retry (`503` for OTLP clients) |
| `overflow` | string | No | `reject` | What the sink does while the queue holds `max_bytes`: `reject` new events with an error sources retry, or `drop_oldest` entries to store them, see Overflow |
| `compression` | string | No | `none` | Compresses every stored payload: `none`, `gzip` or `zstd`, see Compression. `max_bytes` counts the compressed size. The Buffer Source reads compressed and plain payloads alike |
| `sqlite` | object | With `driver: sqlite` | - | Options of the `sqlite` driver, see below |
<!-- /reference -->

**Example:**

```json
{
  "name": "outbox",
  "type": "buffer",
  "from": "otlp-in",
  "spec": {
    "driver": "sqlite",
    "sqlite": {},
    "queue": "outbox",
    "max_age": "24h",
    "max_bytes": 10737418240
  }
}
```

??? note "Behavior"

    - An event is stored as one entry per signal. Concurrent events are stored in one commit, which is synced to disk before their callers return; there is no added delay
    - An event larger than `max_bytes` by itself is rejected (`422` for OTLP clients), since it can never fit
    - Without a data directory (`tram server --data-dir`), the line fails to build
    - Metrics of the queue are not recorded yet; a queue that holds events but has no Buffer Source in the instance is logged every 10 minutes

#### Overflow

A queue that holds `max_bytes` cannot take another event. By default (`overflow: reject`), the sink refuses it with an error sources retry: the OTLP source answers `503`, a Broker Source has the message redelivered, so the backlog moves to the client or the broker. With `overflow: drop_oldest`, the sink drops the oldest entries of the queue to store the event and answers as usual, so an outage downstream costs the oldest data of this queue instead of slowing down the sources:

- **What is dropped:** the entries that arrived first, at least as much as the event needs and at least 1/64 of `max_bytes` at a time, so a queue that stays full drops in steps instead of for every event. Each drop is logged as a warning with the number of entries and bytes
- **Entries being delivered are kept.** If the others do not make room, e.g. because they are all being delivered, or still being written, the sink refuses the event as with `reject`
- **It drops before `max_age`:** data a queue stores is otherwise only removed by its delivery or by `max_age`. Choose `drop_oldest` for data that may be lost, e.g. metrics or traces, and give data that must not be lost a queue of its own that rejects
- `max_age` still applies: entries older than it are removed every minute, whether the queue is full or not

```json
{
  "name": "metrics-outbox",
  "type": "buffer",
  "from": "metrics",
  "spec": {
    "driver": "sqlite",
    "sqlite": {},
    "queue": "metrics",
    "max_age": "10m",
    "max_bytes": 268435456,
    "overflow": "drop_oldest"
  }
}
```

#### Performance

Every commit is synced to disk, so one caller pays a sync per event; concurrent callers share a commit, which raises the throughput several times. Size the volume for its sync latency, not only its capacity, and prefer fewer, larger events, e.g. with a batch stage before the sink.

<!-- BEGIN benchreport:component:buffer-sink -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| Buffer sink (SQLite), one caller | 1.06 µs | 1.18 µs | 0.0 | 941 k | ±3% |
| Buffer sink (SQLite), concurrent callers | 151.9 ns | 1.49 µs | 0.0 | 6.58 M | ±4% |

| Component | Per event | CPU per event | Allocs per event | Spread |
|---|---|---|---|---|
| Buffer sink (SQLite): one record, one caller (waits for the sync) | 25.62 µs | 29.12 µs | 42 | ±22% ⚠️ |
| Buffer sink (SQLite): one record, concurrent callers | 8.26 µs | 15.96 µs | 23 | ±10% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:buffer-sink -->

### Debug Sink

Writes every event to the log on stderr as a `Debug event` record with the attributes `path` (the path through the line, e.g. `in -> filter -> out`), `records` (number of log records, data points and spans) and `event` (the full OTLP data). For development, testing and debugging.

**Type:** `debug`

<!-- reference: sink/debug -->
It takes no `spec`.
<!-- /reference -->

**Example:**

```json
{
  "name": "console-output",
  "type": "debug",
  "from": "source"
}
```

### No-op Sink

Drops every event and reports success. For trying out how a line is wired, or for measuring the source and stages without anything downstream.

**Type:** `noop`

<!-- reference: sink/noop -->
It takes no `spec`.
<!-- /reference -->

**Example:**

```json
{
  "name": "discard",
  "type": "noop",
  "from": "source"
}
```

### Object Storage Sink

Writes OTLP signal groups as objects to the storage chosen by `driver` (driver options under `s3:`). The `s3` driver writes to an existing bucket in AWS S3 or S3-compatible storage such as MinIO, SeaweedFS or Ceph. Each configured signal uses a CEL expression to resolve a key prefix per log record, metric data point or span. Entries from one event with the same signal and prefix become one object. Signals without an expression are skipped.

**Type:** `object_storage`

<!-- reference: sink/object_storage -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `driver` | string | Yes | - | The storage API: `s3` (AWS and S3-compatible stores) |
| `object_key` | object | Yes | - | CEL key prefix expression for each signal to upload |
| `filename_extension` | string | No | `pb` | Extension appended to generated object names |
| `filename_append_uuid` | bool | No | `true` | Append a UUIDv7 before the extension so every upload gets its own key and keys with the same prefix sort by creation time. Without it, a later upload to the same key overwrites the object |
| `timeout` | string | No | `5s` | Timeout for each object upload as a Go duration. Use 0s for no timeout |
| `compression` | string | No | `none` | Compresses every object: `none`, `gzip` or `zstd`. Adds `.gz` or `.zst` to the name and sets the object's content encoding |
| `s3` | object | With `driver: s3` | - | Options of the `s3` driver, see below |

**Fields of `object_key`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | string | One of `logs`, `metrics`, `traces` | - | CEL expression returning the key prefix of a log record |
| `metrics` | string | One of `metrics`, `logs`, `traces` | - | CEL expression returning the key prefix of a metric data point |
| `traces` | string | One of `traces`, `logs`, `metrics` | - | CEL expression returning the key prefix of a span |

**Options of the `s3` driver:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `endpoint` | string | Yes | - | HTTP or HTTPS object storage endpoint, including its scheme |
| `bucket` | string | Yes | - | Existing bucket |
| `region` | string | No | - | S3 region when the endpoint requires one |
| `force_path_style` | bool | No | `false` | Use path-style addressing (/bucket/key) |
| `credentials` | object | No | - | Static credentials. By default the driver reads AWS environment credentials |

**Fields of `credentials`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `access_key_id` | string | Yes | - | Access key for static credentials |
| `secret_access_key` | string | Yes | - | Secret key for static credentials |
| `session_token` | string | No | - | Session token for temporary static credentials |
<!-- /reference -->

**Example**

```json
{
  "name": "s3-archive",
  "type": "object_storage",
  "from": "source",
  "spec": {
    "driver": "s3",
    "s3": {
      "endpoint": "https://s3.example.com",
      "bucket": "telemetry",
      "region": "eu-central-1",
      "force_path_style": true
    },
    "object_key": {
      "logs": "'logs/' + resource.attributes.get_attr('service.name') + '/' + timefmt('%Y/%m/%d') + '/'",
      "metrics": "'metrics/' + timefmt('%Y/%m/%d') + '/'",
      "traces": "'traces/' + timefmt('%Y/%m/%d') + '/'"
    },
    "filename_append_uuid": true,
    "compression": "gzip"
  }
}
```

`timefmt(layout)` uses the UTC time captured once per event. `timefmt(timestamp, layout)` uses a CEL timestamp or an OTLP Unix-nanosecond field such as `record.time_unix_nano`. Both accept strftime directives such as `%Y/%m/%d`. With the configuration above, log keys look like `logs/checkout/2026/11/22/<uuid>.pb.gz`.

The sink stores OTLP protobuf with content type `application/x-protobuf`. With [`compression`](#compression), `gzip` adds the `.gz` suffix and `zstd` the `.zst` suffix, and the object's content encoding names the method. The sink uploads the groups of an event concurrently, up to 16 at a time, and applies its timeout to each upload. By default every object name ends with a UUIDv7, so each upload gets its own key. If you set `filename_append_uuid` to `false`, a later upload to the same key overwrites the object, and different signals must use distinct prefixes. With UUIDs, retrying an event after a partial upload can create duplicates. With the `s3` driver, the sink rejects an event when a key starts with `/`, has an empty path segment or a `.` or `..` segment. Some S3-compatible stores such as MinIO refuse these keys. An attribute that `get_attr` does not find resolves to `""`, so a key like `"logs/" + resource.attributes.get_attr("service.name") + "/"` is rejected for records without `service.name`. The sink also rejects an event when the store refuses the object itself (`InvalidArgument`, `InvalidObjectName`, `KeyTooLongError`, `EntityTooLarge`, `XMinioInvalidObjectName`). Other upload errors are treated as temporary. If one upload of an event fails temporarily, the sink retries the whole event, even when the store rejected another of its objects.

If `s3.credentials` is omitted, the driver reads `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and the optional `AWS_SESSION_TOKEN` from the environment. The Kubernetes example deploys SeaweedFS with a preconfigured bucket. [SeaweedFS example](examples/s3/README.md)

**Metrics:** besides the node metrics of its line, the sink measures its object storage, with the `line`, the `node` and the labels of the line's [`metrics.labels`](docs.md#labelling-the-metrics-of-a-line) as labels and `use` set to `object_storage`. They are off by default; the component's [`metrics`](docs.md#choosing-the-metrics-of-a-component) turns on `operations` for the counters, `durations` and `sizes` for the histograms, which add a series per bucket:

| Metric | Group | Type | Labels | Description |
|--------|-------|------|--------|-------------|
| `tram_sink_object_storage_puts_total` | `operations` | Counter | `line`, `node`, `use`, `outcome` | Objects the sink stored; `outcome` is `ok`, `not_found`, `rejected`, `cancelled` (the caller gave up or `timeout` expired) or `error` |
| `tram_sink_object_storage_put_duration_seconds` | `durations` | Histogram | `line`, `node`, `use`, `outcome` | Time storing an object took |
| `tram_sink_object_storage_put_bytes` | `sizes` | Histogram | `line`, `node`, `use`, `outcome` | Size of the objects stored, after compression |

### OTLP Sink

Sends OpenTelemetry Protocol data via HTTP to an OTLP-compatible endpoint. Sends logs to `/v1/logs`, metrics to `/v1/metrics`, and traces to `/v1/traces` with a protobuf-encoded body. With [`compression`](#compression), the body is compressed and the request's `Content-Encoding` names the method, also over a header of that name in `headers`. Use `gzip` for receivers other than TRAM and the OpenTelemetry Collector.

**Type:** `otlp`

<!-- reference: sink/otlp -->
**Configuration:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `url` | string | One of `url`, `url_expression` | - | OTLP HTTP endpoint URL (e.g., `"http://localhost:4318"`) |
| `url_expression` | object | No | - | Sends each entry to the URL a CEL expression returns, see Routing by URL |
| `headers` | map of string | No | - | HTTP headers to send with each request |
| `timeout` | string | No | `10s` | HTTP request timeout as a Go duration (e.g., `"5s"`, `"30s"`) |
| `insecure` | bool | No | `false` | Allow connections to servers with invalid TLS certificates |
| `oversize` | string | No | `reject` | What the sink does with a request larger than the limit: `reject` the event, or `split` its entries over requests that fit, see Oversize. With `split`, a `413` answer splits the request too |
| `max_payload_bytes` | int | No | - | Largest request body the sink sends, in bytes, e.g. the receiver's `max_request_bytes`. Without it, only a `413` answer tells the limit |
| `compression` | string | No | `none` | Compresses every request body: `none`, `gzip` or `zstd`, sent as its `Content-Encoding`, see Compression. `max_payload_bytes` counts the compressed size |

**Fields of `url_expression`:**

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `logs` | string | One of `logs`, `metrics`, `traces` | - | CEL expression returning the URL of a log record |
| `metrics` | string | One of `metrics`, `logs`, `traces` | - | CEL expression returning the URL of a metric data point |
| `traces` | string | One of `traces`, `logs`, `metrics` | - | CEL expression returning the URL of a span |
<!-- /reference -->

**Example:**

```json
{
  "name": "otlp-sink",
  "type": "otlp",
  "from": "source",
  "spec": {
    "url": "http://telemetry-collector:4318"
  }
}
```

**Example with authentication and custom timeout:**

```json
{
  "name": "secure-otlp-sink",
  "type": "otlp",
  "from": "filter-stage",
  "spec": {
    "url": "https://telemetry-collector:4318",
    "timeout": "30s",
    "headers": {
      "Authorization": "Bearer your-api-key-here"
    }
  }
}
```

**Example with invalid certificate acceptance (for testing):**

```json
{
  "name": "dev-otlp-sink",
  "type": "otlp",
  "from": "source",
  "spec": {
    "url": "https://localhost:4318",
    "insecure": true
  }
}
```

??? note "Behavior"

    - Each signal type of an event is sent as a separate HTTP request to its endpoint. An event can hold several signal types, e.g. after a batch stage; if one request fails, the source retries the whole event, so the others may be sent twice
    - Uses protobuf encoding (`application/x-protobuf` content type) as required by OTLP/HTTP
    - The sink handles URL construction properly, so both `"http://host:4318"` and `"http://host:4318/"` work correctly
    - Non-2xx answers fail the delivery. Client errors that refuse the data itself (4xx except 408 and 429) reject the event, so the OTLP source answers with 422 and the Broker Source rejects the message. Other errors, including 408, 429 and 5xx, can be retried by the source: the OTLP source answers with 503, the Broker Source has the message redelivered
    - Proxy settings are taken from the `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` environment variables
    - Connection pooling is used for better performance with multiple requests
    - Timeout applies to the entire request lifecycle, including connection establishment and reading the response
    - The requests of an event are sent at the same time, at most 16 at once. If one fails in a way that may go away, e.g. with 503, the event fails retriably even if another URL rejected its data, so the source retries all of it. Only if every failed request was rejected is the event rejected

#### Routing by URL

With `url_expression`, the sink sends each log record, metric data point and span to the URL its expression returns, e.g. to a tenant's own endpoint. It groups the entries by URL and sends one request per URL and signal type.

Its fields are above, under `url_expression`.

- The expressions have the same variables and [functions](#-cel-expressions) as the `destination` expressions of the [Broker Sink](#broker-sink), e.g. `record`, `resource` and `datapoint`. Metrics are split per data point the same way
- A URL is the base URL like `url`; the sink appends `/v1/logs`, `/v1/metrics` or `/v1/traces`. It must be `http` or `https` and have a host. An expression that fails, does not return a string, or returns another URL rejects the event. `get_attr` returns `""` for a missing attribute, which is not a valid URL
- Signals without an expression are sent to `url`. Without `url`, they are not sent
- `headers`, `timeout` and `insecure` apply to every URL
- The data decides where it is sent. Make sure only trusted values can reach the expression, e.g. by deriving the URL from a tenant ID that a `validation` stage checks, rather than taking a URL from an attribute

**Example with an endpoint per tenant:**

```json
{
  "name": "tenant-otlp",
  "type": "otlp",
  "from": "validator",
  "spec": {
    "url_expression": {
      "logs": "'https://' + record.attributes.get_attr('tenant.id') + '.otlp.example.com'"
    }
  }
}
```

#### Oversize

A request larger than the receiver accepts is refused with `413`, and the same request would be refused again. By default (`oversize: reject`), the sink rejects the event. With `oversize: split`, it splits the event's entries (log records, spans or data points) over requests that fit, each with copies of the resource and scope of its entries, in their order:

- **`max_payload_bytes`** set: a body larger than it is split before it is sent. Set it to what the receiver accepts, e.g. the `max_request_bytes` of a TRAM [OTLP Source](#otlp-source). Without `split`, a larger body rejects the event without sending it
- **A `413` answer** splits the request in halves, which are sent one after another and split again as needed, also without `max_payload_bytes`. That costs the refused request, so set `max_payload_bytes` if the limit is known
- **A single entry** larger than the limit, or refused on its own, rejects the event
- **Delivery stays at least once:** if a part fails after others were taken, the event fails and its retry sends those again

```json
{
  "name": "to-collector",
  "type": "otlp",
  "spec": {
    "url": "http://collector:4318",
    "oversize": "split",
    "max_payload_bytes": 4194304
  }
}
```

#### Performance

Every request waits for the answer from downstream, which dominates small events; put a batch stage before the sink, so fewer, larger requests are sent. The numbers measure TRAM's side, against a local server that does no work.

<!-- BEGIN benchreport:component:otlp-sink -->
| Component | Per record | CPU per record | Allocs per record | Records/s | Spread |
|---|---|---|---|---|---|
| OTLP sink: encode and send over loopback | 1.01 µs | 1.18 µs | 0.1 | 988 k | ±8% |

| Component | Per event | CPU per event | Allocs per event | Spread |
|---|---|---|---|---|
| OTLP sink: one record (waits for the answer) | 31.37 µs | 47.66 µs | 92 | ±8% |

Measured on 13th Gen Intel(R) Core(TM) i7-13700K, commit `2ff1331`, 2026-12-12; compare with other components under [Where the Time Goes](BENCHMARK.md#where-the-time-goes).
<!-- END benchreport:component:otlp-sink -->

## 🗜️ Compression

Every sink that sends or stores OTLP data compresses it with the same field, `compression`, and the same values: `none` (default), `gzip` or `zstd`. Sources decompress on their own; they have no field for it.

| Component | `compression` | How the reader knows |
|-----------|---------------|----------------------|
| [Broker Sink](#broker-sink) | every message body | magic bytes of the body |
| [Buffer Sink](#buffer-sink) | every stored payload | magic bytes of the payload |
| [OTLP Sink](#otlp-sink) | every request body | `Content-Encoding` header |
| [Object Storage Sink](#object-storage-sink) | every object | object name ends in `.gz` or `.zst`, content encoding of the object |
| [OTLP Source](#otlp-source) | - | reads `Content-Encoding: gzip` or `zstd`, and gRPC's `gzip` or `zstd` |
| [Broker Source](#broker-source), [Buffer Source](#buffer-source) | - | read compressed and plain bodies alike |

- **zstd** compresses OTLP about as well as gzip or better, with less CPU, and decompresses several times faster; prefer it between TRAM instances. **gzip** is what every OTLP receiver understands; use it for an [OTLP Sink](#otlp-sink) to receivers other than TRAM and the OpenTelemetry Collector
- Broker messages and buffer entries carry no header naming the method: readers recognize gzip (`1f 8b`) and zstd (`28 b5 2f fd`) by their first bytes, which an OTLP protobuf body never starts with. So a sink can switch to compression while its readers run, once they run a TRAM version that decompresses, and a reader may read from compressing and plain writers at once
- Sizes and limits count what is sent or stored: `max_payload_bytes` and `oversize` of the broker and OTLP sinks measure the compressed body, `max_bytes` of a buffer the compressed payloads. A message that is too large uncompressed may fit
- Readers bound what a body unpacks to: the OTLP source by `max_request_bytes`, the broker and buffer sources by 256 MiB. A larger or broken body is refused like other invalid data
- Messages and buffer entries use the fastest level of each method: they are compressed once and read once. Objects in object storage use the default level of gzip, since they are kept
- Compression costs CPU in the sink and saves it where the data is written or sent: in a load test, a broker that persisted everything was limited by the ~1 GB/s it wrote, and a quarter of the data raised the throughput by more than a third. Watch the CPU of the sink's Depot when turning it on

```yaml
type: broker
spec:
  driver: amqp
  amqp: { url: "amqp://solace:5672", anonymous_relay: true }
  destination: { logs: "'topic://logs/' + resource.attributes.get_attr('tenant')" }
  compression: zstd
```

---

## 📝 Line Behavior

- **Component Type vs Name:** The `type` field in configuration refers to the component implementation type (e.g., `generator`, `validation`), while the `name` field is a user-defined identifier for the component instance within a line.
- **Connections:** The `from` field in stages and sinks specifies which component they receive data from.
- **Tree Structure:** Lines form a tree with the source as root, stages as intermediate nodes, and sinks as leaves.
- **Delivery Guarantee:** Delivery is at-least-once, and TRAM does not deduplicate. A sink can receive the same data again, e.g. when a client retries after a `503` although some sinks had already accepted the data, when a broker message is redelivered after one branch of its line failed, or when a publish succeeded but its acknowledgement was lost. Deduplicate downstream where duplicates matter.

### Buffers

A line processes events **only in memory**: it answers its source once every sink accepted an event, and keeps nothing on disk. A line therefore cannot write events ahead by itself. A buffer does that with **two lines**: one writes events to a queue on the instance's disk with a [Buffer Sink](#buffer-sink), the other reads them with a [Buffer Source](#buffer-source) and delivers them. The queue name connects the two. Both lines stay synchronous and in memory; the queue between them is a broker embedded in the instance, and the Buffer Source handles deliveries like the Broker Source.

```mermaid
flowchart LR
    clients([OTLP clients]) --> otlp
    subgraph instance["TRAM instance"]
        subgraph writer["line otlp-to-buffer, in memory"]
            otlp([OTLP source]) --> bufsink([buffer sink])
        end
        queue[("queue outbox<br/>in the data directory")]
        subgraph reader["line buffer-to-otlp, in memory"]
            bufsource([buffer source]) --> batch[batch] --> otlpsink([OTLP sink])
        end
        bufsink -- "store, sync to disk" --> queue
        queue -- "deliver, retry until max_age" --> bufsource
    end
    otlpsink --> backend([downstream])
```

This is a write-ahead log for a line: the writing line answers its clients as soon as an event is on disk, and the reading line delivers it later, retrying while downstream is down:

```mermaid
sequenceDiagram
    participant C as Client
    participant W as line otlp-to-buffer
    participant Q as queue on disk
    participant R as line buffer-to-otlp
    participant D as downstream
    C->>W: Export request
    W->>Q: store event
    Q-->>W: synced to disk
    W-->>C: 200 OK
    Note over C,W: The client is done, the event is safe on disk.
    Q->>R: deliver event
    R->>D: send
    D-->>R: 503, downstream down
    Note over Q,R: back off and retry, until max_age
    Q->>R: deliver event again
    R->>D: send
    D-->>R: 200 OK
    R-->>Q: delivered, remove event
```

- **The queue is local.** A Buffer Source reads only the queue of its own instance. Run both lines on the same instance, on Kubernetes on the same Depot; every instance then has a queue of its own
- **Data directory.** Queues live in `tram server --data-dir`, which has to be on a volume that outlives the process. Without it, lines with a buffer sink or source fail to build. On Kubernetes, an [Depot with storage](internal/adapters/k8scrd/README.md#storage-for-buffers) gives every instance a volume and sets it
- **One process per queue.** A queue file is locked by the instance that uses it; another process cannot open it
- **Retention.** The writing sink sets `max_age`, which the queue keeps. Deleting or suspending the reading line discards nothing: the events wait until a reader comes back or they expire, like messages of a broker without a consumer. A full queue refuses events, unless its sink drops the oldest entries with `overflow: drop_oldest`, see [Overflow](#overflow)
- **Draining a buffer.** [Suspend](#suspended-lines) the writing line and keep the reading one running until the queue is empty. On Kubernetes, the volumes of instances that go are drained by Jobs through the reading lines, also suspended ones; to remove a Depot's storage, suspend the writing lines first, see [Removing storage](internal/adapters/k8scrd/README.md#removing-storage)
- **Throughput.** Every commit is synced to disk, so the latency of the volume limits the throughput. Size the volume above `max_bytes`, which counts the payloads only, for the write-ahead log and space not yet returned to the file system

### Suspended Lines

A line with `"suspended": true` stays defined but does not run: its source is not started, and its stages and sinks are not built, so it opens no port and reads from no broker or buffer. Setting it back to `false` starts the line again. Use it to pause a line, e.g. during maintenance downstream, or to drain a buffer.

### Hold Times

A source like OTLP waits for a delivery only for a limited time, its `delivery_timeout`, and then answers with `503`. `batch` stages can hold an event back for up to their `timeout`, `delay` stages for their `delay`. When a line is created or updated, TRAM adds up these hold times on the way from the source to each sink and rejects the line if the sum reaches the source's limit: every event that does not fill its batch would be cancelled, so the line would fail as soon as traffic gets low. The error names the stages:

```
line spec is invalid: on the way to sink openobserve-traces, batch-traces (10s) can hold an event for 10s, but source otlp cancels deliveries after 8s
```

An update that is rejected leaves the running line unchanged. Shorten the `timeout` or `delay`, or raise the source's `delivery_timeout`, and keep that below the time the clients wait. Sources without such a limit, like the Broker Source, are not checked.
