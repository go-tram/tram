# TRAM Documentation

The long-form documentation of TRAM in a single file: quick start, concepts, building and testing lines, sending data, API, security, containers, configuration, metrics and the CLI. The [documentation website](https://gotram.dev) is generated from it, and the [README](README.md) has the short overview.

## 🚀 Quick Start

To try TRAM in Kubernetes with its web UI, `task quickstart:up` sets up a local kind cluster with the dispatcher, a Depot and a first Line in a few minutes; see [Try TRAM in Kubernetes](examples/quickstart/README.md). To run TRAM on its own:

### Installation

```bash
git clone https://github.com/go-tram/tram.git tram
cd tram
go build -o tram ./cmd/tram
```

Or install the binary with Go: `go install github.com/go-tram/tram/cmd/tram@latest`. It is the server and the [CLI](#the-tram-cli).

Or build a container image with Docker or Podman: `task image:build` (with [Task](https://taskfile.dev)) or `docker build -t tram:dev .`. Run `task` to see all development tasks, e.g. for tests and benchmarks; [CONTRIBUTING.md](CONTRIBUTING.md#tasks) explains them.

### Run

```bash
./tram server
```

The container image starts the server with both APIs listening on all interfaces of the container: `docker run --rm -p 8080:8080 -p 50051:50051 tram:dev`.

By default the HTTP API listens on `localhost:8080`, the gRPC API on `localhost:50051` and the [admin API](#admin-api) on `localhost:50052`. `--log-level` sets the log level (`debug`, `info`, `warn` or `error`; default `info`). See `./tram server --help` for all flags.

### Create a First Line

Create a line whose `generator` source emits an event every 5 seconds and whose `debug` sink logs it to stdout:

```bash
curl -X PUT http://localhost:8080/v1/lines/my-line \
  -H "Content-Type: application/json" \
  -d '{
    "line": {
      "name": "my-line",
      "source": {
        "name": "event-generator",
        "type": "generator",
        "spec": {
          "interval": "5s"
        }
      },
      "sinks": [
        {
          "name": "console",
          "type": "debug",
          "from": "event-generator"
        }
      ]
    }
  }'
```

Or with the [CLI](#the-tram-cli), from the line as a file, and watch its events pass:

```bash
tram line apply -f my-line.json   # the "line" object above
tram tap my-line
```

More examples are under [Example API Usage](#example-api-usage).

---

## 🏗️ Core Concepts

### Line Structure

Lines follow a **tree structure** with these rules:

1. Each line has **exactly one source** (root)
2. **Stages** can be connected to the source or other stages
3. **Sinks** must be connected to either the source or a stage
4. **All leaves must be sinks** (no dangling stages)

```mermaid
flowchart LR
    subgraph line["Line"]
        source(["Source"]) --> stage["Stage"]
        stage --> sink(["Sink"])
        source --> sink
        stage --> stage
    end
```

### Data Flow

A line processes events **in memory and synchronously**. The source hands each event to its stages and sinks and answers only once every sink has accepted it. Nothing is written to disk on the way, so a line adds no storage and little latency:

```mermaid
sequenceDiagram
    participant C as Client
    participant S as OTLP source
    participant F as filter stage
    participant K1 as OTLP sink
    participant K2 as debug sink
    C->>S: Export request
    par to every branch
        S->>F: event
        F->>K1: event
        K1-->>F: accepted by the backend
        F-->>S: done
    and
        S->>K2: event
        K2-->>S: done
    end
    S-->>C: 200 OK
    Note over C,K2: If a sink fails, or the delivery takes longer than the source's delivery_timeout,<br/>the client gets 503 and sends the data again (at-least-once).
```

Until the source has answered, an event exists only in memory. If the process stops, a client that retries, as OTLP exporters do, sends the events in flight again, since it got no answer. To answer clients before the data is downstream, e.g. to ride out an outage downstream, write events ahead to disk with **two lines and a buffer between them**; see [Buffers](COMPONENTS.md#buffers).

---

## 📋 Available Components

| Type | Components |
|------|-------------|
| **Sources** | `broker`, `buffer`, `generator`, `otlp` |
| **Stages** | `batch`, `decryption`, `delay`, `encryption`, `filter`, `noop`, `sequence`, `sequence_check`, `transform`, `validation`, `value_map` |
| **Sinks** | `broker`, `buffer`, `debug`, `noop`, `object_storage`, `otlp` |

For detailed documentation on each component and its configuration, see [COMPONENTS.md](COMPONENTS.md).

```mermaid
flowchart LR
    otlp_src(["otlp source<br>OTLP/HTTP, OTLP/gRPC"]) --> tram(["TRAM"])
    broker_src(["broker source"]) --> tram
    generator(["generator source"]) --> tram
    tram --> otlp_sink(["otlp sink"])
    tram --> broker_sink(["broker sink"])
    tram --> debug(["debug sink"])
```

---

## 🔧 Advanced Configuration

### Fan-out Pattern

Route data from a single source to multiple sinks. Every sink receives every event. The `broker` sink connects to NATS when the line starts, so this example needs a NATS server with JetStream enabled, e.g. `docker run -d --name nats -p 4222:4222 nats:2.11 -js`; without it, the request fails with `failed to connect to NATS`:

```bash
curl -X PUT http://localhost:8080/v1/lines/fanout-example \
  -H "Content-Type: application/json" \
  --data-binary @- <<'EOF'
{
  "line": {
    "name": "fanout-example",
    "source": {
      "name": "otlp-in",
      "type": "otlp",
      "spec": { "http_port": 4318 }
    },
    "sinks": [
      {
        "name": "console",
        "type": "debug",
        "from": "otlp-in"
      },
      {
        "name": "archive",
        "type": "broker",
        "from": "otlp-in",
        "spec": {
          "driver": "nats",
          "nats": { "url": "nats://localhost:4222" },
          "destination": {
            "logs": "'logs.' + logs.resource_logs[0].resource.attributes.get_attr('service.name')"
          }
        }
      }
    ]
  }
}
EOF
```

TRAM does not create the stream for the sink's subjects: `nats stream add telemetry --subjects 'logs.>' --defaults`.

### Chained Stages

Process data through multiple stages before reaching sinks:

```bash
curl -X PUT http://localhost:8080/v1/lines/chained-line \
  -H "Content-Type: application/json" \
  -d '{
    "line": {
      "name": "chained-line",
      "source": {
        "name": "source",
        "type": "generator",
        "spec": { "interval": "1s" }
      },
      "stages": [
        {
          "name": "stage1",
          "type": "noop",
          "from": "source"
        },
        {
          "name": "stage2",
          "type": "noop",
          "from": "stage1"
        }
      ],
      "sinks": [
        {
          "name": "output",
          "type": "debug",
          "from": "stage2"
        }
      ]
    }
  }'
```

### Example Setup

Two lines read a NATS topic and forward the data, one to an OTLP endpoint and one to the debug log; a third line receives OTLP data and publishes it to NATS:

```mermaid
flowchart LR
    nats(["NATS"]) --> src1["broker source<br>topic 1"]
    nats --> src2["broker source<br>topic 2"]
    otlp_in(["otlp source"])

    src1 --> val1["validation"]
    src2 --> val2["validation"]
    otlp_in --> val3["validation"]

    val1 --> sink1(["otlp sink"])
    val2 --> sink2(["debug sink"])
    val3 --> sink3(["broker sink"])
    sink3 --> nats

    subgraph tram["TRAM"]
        src1
        val1
        sink1
        src2
        val2
        sink2
        otlp_in
        val3
        sink3
    end
```

---

## 🔄 Updating a Line

A `PUT` to an existing line changes as little as possible:

| Change | Effect |
|--------|--------|
| None | Nothing happens; the running line is kept |
| Stages, sinks or `metrics` only | Only the stages and sinks that changed are created again; the others keep running with their state, e.g. the epochs of a sequence stage, the events a batch holds or a broker's connection. Events still in flight finish in the old nodes, then the nodes above them switch over. The source keeps running, e.g. an OTLP source keeps its port open, and no event is lost |
| `metrics.labels` | Like above, but every stage and sink is created again, because components label their own metrics when they are created |
| Source | The line is stopped and created again. An OTLP source closes its port in between, so clients briefly cannot connect |

A changed node starts without the state of the old one: a changed sequence stage starts new epochs and ends the old ones with close markers, a changed sequence check forgets the numbers it waited for. While a node is switched over, its new events wait until the events it is sending have returned.

If an update fails, e.g. because of an invalid component spec, the request returns an error and the previous version of the line keeps running. Delete and create a line to restart it completely.

If the source of a line stops on its own, e.g. because the NATS stream of a broker source does not exist yet, TRAM restarts the line after a delay that grows from 1 second to 1 minute while it keeps failing. A `PUT` of the unchanged line restarts it right away.

Check an update before applying it with a [dry run](#dry-run).

---

## Testing a Line

There are two ways to check a line before it runs for real: **test cases** run its stages against sample events, locally or in CI, and a **dry run** asks a running instance what applying a change would do.

### Test Cases

A line can carry test cases in `tests`. They are never run by loading the line; only an explicit test run executes them:

```bash
tram test line.json [--secrets secrets.json]
```

The file holds either a bare line object or a file sync file that wraps it in `{"line": {...}}`, like the [examples with test cases](examples/tests/README.md); see [`otlp_with_filters.json`](examples/tests/otlp_with_filters.json) for a line with test cases.

```mermaid
flowchart LR
    inputs[/"tests[].input"/] --> testsource(["test source<br/>replaces the source"])
    subgraph tree["the line's tree, in memory"]
        testsource --> stages["the real stages"]
        stages --> capture(["capture sinks<br/>replace the sinks"])
    end
    capture --> compare{"compare with<br/>tests[].expect"}
    compare --> result(["PASS or FAIL,<br/>exit code 0 or 1"])
```

The line is loaded into its own in-memory tree: the source is replaced by a test source that emits the test inputs, and every sink by a capture sink, so no external system is contacted. The stages are the real stages and process the events.

Each test has a `name`, an `input` event and the expected outcome per sink in `expect`:

- `"out": <event>` — sink `out` must receive exactly this event. Events are OTLP JSON objects with one of the keys `logs`, `metrics` or `traces`
- `"out": "drop"` — sink `out` must receive nothing
- `"out": "reject"` — the event must be rejected by a stage
- a sink without an entry in `expect` must receive nothing

```json
"tests": [
  {
    "name": "keeps real logs",
    "input":  {"logs": {"resourceLogs": [{"scopeLogs": [{"logRecords": [{"body": {"stringValue": "hello"}}]}]}]}},
    "expect": {"out": {"logs": {"resourceLogs": [{"scopeLogs": [{"logRecords": [{"body": {"stringValue": "hello"}}]}]}]}}}
  },
  {
    "name": "drops noise",
    "input":  {"logs": {"resourceLogs": [{"scopeLogs": [{"logRecords": [{"body": {"stringValue": "noise"}}]}]}]}},
    "expect": {"out": "drop"}
  }
]
```

`--secrets` reads a JSON file mapping `"<name>/<key>"` to values and resolves `secretKeyRef` references in stage specs. A reference that cannot be resolved is an error naming the reference, never its value. Source and sink specs are not used by a test run. The exit code is 0 when all tests pass and 1 otherwise.

### Running Tests in CI

`tram validate lines/` checks all line files of a directory at once, without a server. `tram test` takes one file and exits with `1` if a test fails, so a CI job runs it for every line file, e.g. with the [container image](#container-image), whose entry point is `tram`:

```bash
for f in lines/*.json; do
  docker run --rm -v "$PWD:/work" ghcr.io/go-tram/tram:latest test "/work/$f" || exit 1
done
```

Test cases are part of the line files of the API and file sync. The `Line` resource of the [Kubernetes operator](internal/adapters/k8scrd/README.md) has no `tests` field, so keep the tests of a line that runs on Kubernetes in a line file next to its resource, and test that file.

### Dry Run

`PUT /v1/lines/{name}` with `"dry_run": true` in the request body validates the line and reports what applying it would do, without changing the running line. The flag is a field of the request body, not a query parameter, because the PUT body maps to the whole request message. The response holds a `plan`:

```json
{
  "line": { "...": "the requested line" },
  "plan": {
    "action": "LINE_PLAN_ACTION_HOT_SWAP",
    "sourceReplaced": false,
    "createdNodes": ["enrich"],
    "stoppedNodes": ["old-sink"]
  }
}
```

`action` is `LINE_PLAN_ACTION_NOOP` (nothing would change), `LINE_PLAN_ACTION_HOT_SWAP` (the source keeps running and the stages and sinks that changed are replaced below it; `createdNodes` and `stoppedNodes` name them, the others keep running) or `LINE_PLAN_ACTION_REBUILD` (the line is new, stopped, or its source changed: it would be stopped and created again). An invalid spec is rejected with `400` as usual; nothing is applied either way.

---

## 📥 Sending Data to TRAM

TRAM receives data; it does not collect it. Clients push OTLP over HTTP or gRPC to an [OTLP Source](COMPONENTS.md#otlp-source), or TRAM reads from a broker or a buffer. There is no source that scrapes Prometheus endpoints or tails log files, so whatever cannot send OTLP itself needs an agent that collects its data and sends it on:

```mermaid
flowchart LR
    sdk["App with an OpenTelemetry SDK"] -- "OTLP/HTTP or gRPC" --> tram(["TRAM<br/>OTLP source"])
    scrape["App with /metrics"] -. scraped by .-> agent["Agent: OpenTelemetry Collector,<br/>Grafana Alloy or Fluent Bit"]
    files["Log files of the node"] -. read by .-> agent
    agent -- "OTLP/HTTP or gRPC" --> tram
    producer["Producer"] -- "OTLP protobuf messages" --> broker[("NATS, Kafka or AMQP")]
    broker --> tram2(["TRAM<br/>broker source"])
```

| Pattern | How | When |
|---|---|---|
| **SDK** | The application exports OTLP itself, e.g. with `OTEL_EXPORTER_OTLP_ENDPOINT=http://<tram>:4317` over gRPC, the default of most SDKs, or `http://<tram>:4318` with `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf` | Instrumented applications; no agent to run |
| **Sidecar** | An agent in the application's pod scrapes or reads it and sends OTLP to TRAM | Per-application settings, or isolation between tenants; costs resources in every pod |
| **Node agent** | An agent per node, e.g. a DaemonSet, reads the logs of all pods on the node and scrapes their metrics | The usual way for logs and scraped metrics on Kubernetes |
| **Gateway** | A central agent scrapes many targets, or receives protocols TRAM does not speak, and forwards to TRAM | Few targets, or protocols other than OTLP |
| **Broker** | Producers publish OTLP protobuf messages to NATS, Kafka or AMQP; a [Broker Source](COMPONENTS.md#broker-source) reads them | Decoupling senders from TRAM, or replaying data |

Agents send **OTLP over gRPC** to the source's `grpc_port`, or **over HTTP**, protobuf or JSON, to its `http_port`; both may be gzip-compressed. With the OpenTelemetry Collector, that is the `otlp` exporter for gRPC or the `otlphttp` exporter for HTTP, e.g. for scraped metrics:

```yaml
receivers:
  prometheus:
    config:
      scrape_configs:
        - job_name: my-app
          static_configs:
            - targets: ["my-app:9090"]
exporters:
  otlp:
    endpoint: tram:4317          # the source's grpc_port
    tls:
      insecure: true             # the OTLP source serves gRPC without TLS
service:
  pipelines:
    metrics:
      receivers: [prometheus]
      exporters: [otlp]
```

TRAM answers `503`, or `Unavailable` over gRPC, when a delivery fails or takes too long, and agents and SDKs retry it; keep their retries and queues enabled, since TRAM's delivery is at-least-once only as far as the sender retries.

### One Ingress per Tenant

When tenants send their own data, a proxy in front of TRAM can name the tenant, so the client cannot choose it: e.g. an ingress per tenant at `<tenant-id>.example.com` sets the header `X-Tram-Tenant`, and the OTLP source copies it into a resource attribute with `header_attributes`. Every resource of a request then carries it, and a broker sink routes each record by it, also when a batch stage has merged the requests of several tenants:

```mermaid
flowchart LR
    a(["Tenant A"]) -- "a.example.com" --> ia["Ingress, sets<br/>X-Tram-Tenant: a"]
    b(["Tenant B"]) -- "b.example.com" --> ib["Ingress, sets<br/>X-Tram-Tenant: b"]
    ia --> src
    ib --> src
    subgraph line["one line"]
        src(["OTLP source<br/>header_attributes"]) --> batch[batch] --> sink(["broker sink<br/>tenant. + tram.tenant.id + .logs"])
    end
    sink --> ra[("tenant.a.logs")]
    sink --> rb[("tenant.b.logs")]
```

The header decides the attribute: a value a client sends in the attribute itself is replaced or removed. See [the OTLP Source](COMPONENTS.md#otlp-source) for the rules, and `examples/config/otlp_tenant_routing.json` for a line that validates the tenant ID before the batch. Let only the proxy reach the source's port, and authenticate tenants there.

---

## ✅ Checking Delivery End to End

To know that every event arrived downstream, number the events where they enter and check the numbers where they arrive. The [Sequence Stage](COMPONENTS.md#sequence-stage) numbers them per key, e.g. per tenant. The [Sequence Check Stage](COMPONENTS.md#sequence-check-stage) counts every number once, as delivered, lost or something in between.

```mermaid
flowchart LR
    client([Client]) --> ingest["Ingest line<br/>sequence stage"]
    ingest --> broker[(Broker)] --> route["Routing lines"]
    route --> dest["Last line<br/>sequence_check stage"] --> backend([Downstream])
```

### Setting It Up

Number the events in the first line, before anything can fail or split them. With `burn_markers`, a failed event is reported to the check, so it doesn't look lost. With `close_markers`, the end of every epoch is reported, so events lost right before it count as lost too:

```yaml
- name: sequence
  type: sequence
  from: otlp
  spec:
    key:
      logs: "record.attributes.get_attr('tenant.id')"
    burn_markers: true
    close_markers: true
    idle_ttl: 1h
```

An epoch ends when the line stops or its stages are replaced, and when `idle_ttl` forgets the counter of a quiet key. Without `idle_ttl`, the end of a tenant that goes quiet is checked only at the next stop. If the check has an `idle_ttl` too, make it the longer one, or it forgets an epoch before its close marker arrives.

Check the numbers in the last line, the one that receives everything for its sink, in front of that sink:

```yaml
- name: sequence-check
  type: sequence_check
  from: otlp
  spec:
    gap_timeout: 5m
    key:
      logs: "record.attributes.get_attr('tenant.id')"
```

The check has to see every event of an epoch. Run it where one instance receives everything, not behind a broker consumer that several instances share; see the [Sequence Check Stage](COMPONENTS.md#sequence-check-stage) for the details. The `key` of the check is optional and only names the tenant in the log.

### Checking with TRAM Metrics

The check counts every number in `tram_stage_sequence_check_numbers_total`, labeled by `outcome`:

| Outcome | What it means | Data lost? |
|---------|---------------|------------|
| `ok`, `reordered` | Arrived whole; `reordered` after a higher number | No |
| `burned` | The event failed in the ingest line after it was numbered; its client got an error and sends it again, with a new number | No |
| `closed` | A close marker took the number: the epoch ended before it | No |
| `late` | Arrived after `gap_timeout`, when it was already counted `lost` | No: subtract it from `lost` |
| `duplicate` | Arrived more than once, e.g. after a redelivery | No, but the backend saw it twice |
| `before_start` | Older than the first number the check saw of its epoch, after the check (re)started | Unknown: not checkable |
| `lost` | Did not arrive within `gap_timeout` | Yes, unless `late` follows |
| `incomplete` | Some records of the event did not arrive within `gap_timeout` | Yes |

Data was lost when `lost` minus `late`, plus `incomplete`, is above 0:

```promql
clamp_min(
    sum(increase(tram_stage_sequence_check_numbers_total{outcome="lost"}[24h]))
  - sum(increase(tram_stage_sequence_check_numbers_total{outcome="late"}[24h])),
  0)
+ sum(increase(tram_stage_sequence_check_numbers_total{outcome="incomplete"}[24h]))
```

`clamp_min` covers a number counted `lost` before the time range and `late` within it.

#### When Lost Is Not Lost

- **A burn marker did not arrive.** The ingest line retries it until it is sent, also through an outage of its path, but it is dropped when more than `marker_queue` events of markers wait, and it fails when the path rejects it or the line stops first; its numbers then count as `lost`. `tram_stage_sequence_burn_markers_total` with `outcome` `failed` or `dropped` counts these markers, `tram_stage_sequence_markers_queued` shows the queue filling during an outage, and the ingest line logs `Burn marker failed, its numbers stay gaps`.
- **No burn markers.** Without `burn_markers`, failed events count as `lost`; compare with `tram_stage_sequence_burned_total` of the sequence stage.

The other way round, a loss can go unseen at the end of an epoch: `tram_stage_sequence_close_markers_total` with `outcome` `failed` or `dropped` counts close markers that did not go out.

#### Finding the Tenant

The check logs every lost range with its epoch and, with a `key`, the key it belongs to:

```text
level=WARN msg="Numbers lost" stage=sequence-check epoch=01a28ab7-… from=4923 to=4926 numbers=4 key=5e92460a-…
```

Group these log lines by `key` to see which tenants lost data. The metrics carry no key, as the number of tenants is unbounded.

### Checking Downstream, without TRAM Metrics

The numbers travel with the data, so whoever reads the data downstream can check them too, e.g. a tenant in their own log backend. The markers reach every sink of the line, and what is downstream of it, as log records with no body:

- A **burn marker** carries the epoch and number of a failed event and `tram.seq.burned: true`.
- A **close marker** carries the epoch, the number after the last of the epoch and `tram.seq.closed: true`. As the highest number of its epoch, it reveals the numbers lost before it.

Only data records carry `tram.seq.count`, so filtering on it leaves the markers out.

The rules, whatever the backend:

1. **Check every epoch on its own.** Every instance of the ingest line, and every restart, starts its own epoch; numbers only compare within one.
2. **Count numbers, not records.** Every number from the lowest to the highest of an epoch must be there at least once. A burn or close marker counts as there: its number was burned, or the epoch ended.
3. **Gaps first, duplicates after.** A record that arrives twice, or a log the client sent again with a new number, must not remove a number before the gap analysis. Removing duplicates first, e.g. by a log ID of your own, turns the numbers of the removed copies into false gaps. Find duplicates separately, and only among data records: markers copy the attributes of a record of their key, so they would look like copies.
4. **Wait for late numbers.** Leave out the last minutes, about the `gap_timeout` of a check.
5. **Mind the edges.** A gap shows only between two numbers in the time range: at its start and end, and after the last number of an epoch whose close marker has not arrived, nothing tells a gap.

#### With SQL

The ranges of missing numbers per epoch, here for a table `logs` with a column per attribute:

```sql
SELECT epoch, number + 1 AS missing_from, next_number - 1 AS missing_to
FROM (
  SELECT epoch, number,
         LEAD(number) OVER (PARTITION BY epoch ORDER BY number) AS next_number
  FROM (SELECT DISTINCT epoch, number FROM logs
        WHERE ts < now() - INTERVAL '10 minutes')
) AS numbered
WHERE next_number > number + 1;
```

Epochs of which only markers arrived, e.g. an epoch whose events were all lost before its close marker:

```sql
SELECT epoch, MIN(number) AS first_number FROM logs
WHERE ts < now() - INTERVAL '10 minutes'
GROUP BY epoch
HAVING COUNT(count) = 0;
```

Numbers with records missing, counting every data record once by its log ID:

```sql
SELECT epoch, number, COUNT(DISTINCT log_id) AS arrived, MAX(count) AS expected
FROM logs
WHERE ts < now() - INTERVAL '10 minutes' AND count IS NOT NULL
GROUP BY epoch, number
HAVING COUNT(DISTINCT log_id) < MAX(count);
```

Logs that arrived more than once:

```sql
SELECT log_id, COUNT(*) AS copies
FROM logs
WHERE ts < now() - INTERVAL '10 minutes' AND count IS NOT NULL
GROUP BY log_id
HAVING COUNT(*) > 1;
```

#### With Loki

Loki keeps OTLP attributes as structured metadata, with dots replaced by underscores: `tram_seq_epoch`, `tram_seq_number`, `tram_seq_count`, `tram_seq_burned`, `tram_seq_closed`. LogQL cannot compare neighboring numbers, so it counts: the missing numbers per epoch are its highest number minus its lowest plus 1, minus the distinct numbers that arrived:

```logql
(
    max_over_time({service_name="audit"} | unwrap tram_seq_number [1h] offset 10m) by (tram_seq_epoch)
  - min_over_time({service_name="audit"} | unwrap tram_seq_number [1h] offset 10m) by (tram_seq_epoch)
  + 1
)
- count by (tram_seq_epoch) (
    sum by (tram_seq_epoch, tram_seq_number) (count_over_time({service_name="audit"} [1h] offset 10m))
  )
> 0
```

Numbers with fewer records than their `tram_seq_count`, among data records only:

```logql
sum by (tram_seq_epoch, tram_seq_number) (
  count_over_time({service_name="audit"} | tram_seq_count != "" [1h] offset 10m)
)
< max_over_time({service_name="audit"} | tram_seq_count != "" | unwrap tram_seq_count [1h] offset 10m)
    by (tram_seq_epoch, tram_seq_number)
```

Logs that arrived more than once, by a `log_id` attribute of your own:

```logql
sum by (log_id) (
  count_over_time({service_name="audit"} | tram_seq_count != "" [1h] offset 10m)
) > 1
```

The markers have no `tram_seq_count`, so the last two queries leave them out: they copy the attributes of a record of their key and would look like copies. The queries hold a series per epoch and number while they run, so they hit Loki's `max_query_series` (500 by default) quickly: narrow them to a tenant, or a shorter range. Unlike the SQL query, they say how many numbers an epoch misses, not which; the incomplete query counts every record, so a record that arrives twice hides a missing one.

### Limits

- **Sequences that never arrive:** a check, and the queries above, see gaps only within the epochs that reach them. When all events of a key go missing, e.g. a tenant routed to a subject no line reads, there is no gap to see. Compare the numbers the sequence stage assigned with those the checks counted; below 1, numbers never reached a check:

    ```promql
    sum(increase(tram_stage_sequence_check_numbers_total{outcome!="closed"}[1h]))
      / sum(increase(tram_stage_sequence_numbers_total[1h]))
    ```

- **The end of an epoch:** without `close_markers`, a gap shows only once a higher number arrives, so numbers lost at the very end of an epoch, e.g. before an instance stopped, are never reported. With them, the end is checked once the epoch ends. A hard stop, e.g. a killed process or a lost node, sends no close markers.
- **Restarts:** every restart of the ingest line starts a new epoch per key, and a restart of the check makes the next numbers of running epochs `before_start`.
- **Only logs get markers.** Metrics and traces can be numbered and checked, but their burned numbers count as `lost`, and the ends of their epochs stay unchecked.

---

## 🌐 API Endpoints

The TRAM service provides the following HTTP endpoints:

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/v1/lines` | List all lines, ordered by name |
| PUT | `/v1/lines/{name}` | Create or update a line |
| GET | `/v1/lines/{name}` | Get a line configuration |
| DELETE | `/v1/lines/{name}` | Delete a line |
| GET | `/metrics` | Metrics of TRAM in the Prometheus format, see [Metrics](#metrics) |

The line name is taken from the URL; a `name` in the request body is replaced by it.

### Admin API

The admin API is the API of the `tram` CLI: everything the line API serves, without `/metrics`, and what looks into the running TRAM, like taps. It hands out the data of the lines, so it has an endpoint of its own, `--admin-endpoint` (default `localhost:50052`; empty disables it), which serves gRPC and HTTP on the same port. On `localhost`, only the host itself or `kubectl port-forward` reaches it, which on Kubernetes needs the `pods/portforward` permission; open it to more on the network level only where everyone who reaches it may read the data. The line API stays the one for automation, e.g. CI applying lines, and for Prometheus.

| Method | Endpoint | Description |
|--------|----------|-------------|
| | `/v1/lines...` | The endpoints of the line API above |
| GET | `/v1/lines/{name}/tap` | Line the events of a running line, one JSON object per line, see [Tapping a Line](#tapping-a-line) |

---

## 📡 Example API Usage

### Create a Line with Stages

This example adds a `noop` stage between the source and sinks:

```bash
curl -X PUT http://localhost:8080/v1/lines/processing-line \
  -H "Content-Type: application/json" \
  -d '{
    "line": {
      "name": "processing-line",
      "source": {
        "name": "events-source",
        "type": "generator",
        "spec": {
          "interval": "1s"
        }
      },
      "stages": [
        {
          "name": "passthrough",
          "type": "noop",
          "from": "events-source"
        }
      ],
      "sinks": [
        {
          "name": "console",
          "type": "debug",
          "from": "passthrough"
        }
      ]
    }
  }'
```

### Get Line Configuration

```bash
curl http://localhost:8080/v1/lines/my-line
```

### Delete a Line

```bash
curl -X DELETE http://localhost:8080/v1/lines/my-line
```

---

## 🔒 Security

TRAM has no authentication or authorization of its own. Whoever can create a line decides which ports TRAM opens and where it sends data, so treat access to every configuration source like access to the TRAM process:

- **API**: the gRPC and HTTP APIs accept every request. They listen on `localhost` by default; if you bind them to other interfaces with `--grpc-endpoint` and `--http-endpoint`, restrict access, e.g. with a network policy or an authenticating proxy in front
- **Admin API**: hands out the events of every line to whoever taps them, see [Admin API](#admin-api). It listens on `localhost:50052` by default, so on Kubernetes only those allowed to port-forward to the pod reach it. Do not bind it to other interfaces where people reach it who must not read the data; `--admin-endpoint=""` turns it off
- **Profiling**: `--pprof-endpoint` serves the Go profiles under `/debug/pprof/` on their own endpoint, without authentication; it is off by default. Profiles reveal internals such as stack traces and command-line arguments, so bind it to `localhost` or a port that is not exposed, and reach it with `kubectl port-forward`. It also turns on mutex and block profiling, which costs a little on contended locks
- **OTLP source**: listens on the configured port on all network interfaces, without TLS or authentication. Anyone who can reach the port can send data into the line. Restrict it on the network level, or terminate TLS and authenticate in a proxy in front of it
- **Sinks**: an OTLP sink sends data to any URL in its spec, and `insecure: true` turns off certificate checks. Keep credentials in sink specs, e.g. in `headers` or NATS URLs, out of version control; the file sync writes new files readable only by their owner
- **Kubernetes operator**: watches `Line` resources in all namespaces unless `--watch-namespace` is set, so everyone allowed to create a `Line` in a watched namespace can open ports on the TRAM pod and send data anywhere TRAM can reach. A `Line` can also refer to secrets and config maps in its namespace, which TRAM reads and passes to the line, so its author can send their values anywhere. Grant `create` on `lines.io.tram.core` only to users you would also trust with the TRAM deployment and with the secrets and config maps of that namespace. `spec.depotRefs` is no access control either: anyone who can create a `Line` in a Depot's namespace can run it on that Depot
- **Web UI of the dispatcher**: with OIDC, the dispatcher impersonates the signed-in users, so its service account may act as any user and group; protect the dispatcher's pods and namespace accordingly, and serve the UI over HTTPS. `--ui-auth=none` lets whoever may port-forward to the dispatcher use the UI with the dispatcher's permissions plus those the chart adds for it; keep it to development clusters. See [the operator documentation](internal/adapters/k8scrd/README.md#the-web-ui)

---

## 🐳 Container Image

Every release publishes a multi-architecture image (`linux/amd64`, `linux/arm64`) as `ghcr.io/go-tram/tram:<version>`, e.g. `0.0.19`, and as `latest`. It is signed with cosign and carries an SBOM; see [Verifying Releases](SECURITY.md#verifying-releases). It holds only the `tram` binary on a distroless base, runs as the non-root user `65532` and starts `tram server` with both APIs listening on all interfaces of the container:

```bash
docker run --rm -p 8080:8080 -p 50051:50051 -p 4317:4317 -p 4318:4318 ghcr.io/go-tram/tram:latest
```

Publish the ports the sources of your lines listen on as well, e.g. `4317` and `4318` for an OTLP source with gRPC and HTTP. Arguments replace the default command, so repeat the endpoints when adding flags, e.g. for file sync and buffers:

```bash
docker run --rm -p 8080:8080 -p 4318:4318 \
  -v "$PWD/config:/config" -v tram-data:/data \
  ghcr.io/go-tram/tram:latest \
  server --http-endpoint=0.0.0.0:8080 --grpc-endpoint=0.0.0.0:50051 \
  --enable-file-sync --config-dir /config --data-dir /data
```

### Shutdown

On `SIGTERM` or `SIGINT`, TRAM stops taking changes to lines, waits for the changes in progress, and stops all lines in parallel. Each source stops accepting data and waits for the deliveries in progress; an OTLP source waits up to 5 seconds for its requests and then closes the connections that are left. Then the stages deliver what they still hold, e.g. a batch, and the sinks stop. TRAM waits up to 25 seconds for all of that and then exits.

Give TRAM at least that long before it is killed: Kubernetes' default `terminationGracePeriodSeconds` of 30 seconds is enough, and so is `docker stop -t 30`; Docker's default of 10 seconds is not. A delivery that is cut off is not lost for clients that retry, since they got no answer, but it may reach some sinks twice.

The directories have to be writable by the user `65532`. The image has no shell; debug from another container in the same network.

---

## ⚙️ Configuration Sources

Besides the API, lines can be managed from files and, on Kubernetes, from `Line` resources through the [operator](internal/adapters/k8scrd/README.md). All of them change the same set of lines.

### File Sync

```bash
./tram server --enable-file-sync --config-dir config
```

Every `<name>.json` file in the directory describes one line, in the same format as the API request body (`{"line": {...}}`); see `examples/config/` for examples. The file name, without `.json`, is the line name. The sync works in both directions:

- Adding, changing or deleting a file creates, updates or deletes the line
- Lines created or changed through the API or the Kubernetes operator are written to files (new files are readable only by the owner, mode `0600`), and deleted lines have their file removed
- Lines without a file are deleted when the directory is synced
- Up to 8 lines are created, updated or deleted at once, in no particular order, so a directory with many lines loads quickly even when their sinks take long to connect
- A line that cannot be created or updated, e.g. because NATS is not reachable yet when TRAM starts, is tried again without its file changing: after 1 second, then with a delay that doubles up to 30 seconds, until every line is applied. Changing a file starts over with the shortest delay. A line that keeps failing is logged once a minute; one that is applied after failing is logged once more. A file that is invalid for good is tried again as well, so fix or remove it

### Kubernetes Operator

```bash
kubectl apply -f manifests/crds/io.tram.core_lines.yaml
./tram server --enable-k8s-operator
```

The operator watches `Line` resources (`io.tram.core/v1`) and runs each as a line named `<namespace>.<name>`. It uses the in-cluster configuration or the current kubeconfig context; `--kubeconfig` selects another file. By default every TRAM instance runs every `Line` resource in the cluster, including those that name depots. With `--watch-namespace` limits an instance to some namespaces, and `--depot` to the `Line` resources of one Depot. See [the operator documentation](internal/adapters/k8scrd/README.md) for details.

Alternatively, `tram dispatch` runs `Depot` resources (`io.tram.core/v1alpha1`) as Deployments of TRAM instances, and a `Line` names the depots that run it in `spec.depotRefs`; see [Depots](internal/adapters/k8scrd/README.md#depots) and `examples/k8s/`. The Helm chart [`charts/tram`](charts/tram/), or the kustomization in [`manifests/`](manifests/), installs the dispatcher with the CRDs:

```bash
helm install tram oci://ghcr.io/go-tram/charts/tram --namespace tram-system --create-namespace
# or
kubectl apply --server-side -f https://github.com/go-tram/tram/releases/latest/download/tram.yaml
```

With `--ui-address`, the dispatcher also serves a [web UI](internal/adapters/k8scrd/README.md#the-web-ui) for Depots and Lines: their status, pods and events, editing them as resources with validation and diff, running test cases, and tapping. Users sign in with OIDC, and the UI acts as them through impersonation, so the cluster's RBAC decides what each user may do; the Helm chart turns it on with `ui.enabled`.

Without `--version`, Helm installs the latest chart; every release publishes the chart and the manifests with its version, e.g. `--version 0.0.19` or `releases/download/v0.0.19/tram.yaml`. From the repository, `charts/tram` and `kubectl apply --server-side -k manifests/` deploy the image `latest`.

---

### Conflicts Between Configuration Sources

TRAM holds one set of lines, and the API, the file sync and the operator all write to it. A line of a `Line` resource belongs to the resource: the operator undoes any change to it from another source right away. Any other line belongs to no source, and whatever changed it last decides what runs, until a source writes it again. When each source writes decides how a change from another source lasts:

| Source | Writes a line | Removes a line |
|--------|-----------------|------------------|
| API | On every request | On a `DELETE` request |
| File sync | When a file in the directory changes, for every file that differs from its running line; while lines fail, again after each retry delay | Every running line without a file, when the directory is synced, whichever source created it |
| Operator | When the `Line` resource's `spec`, a secret it refers to or a config map it selects changes, when the instance starts, and when another source changed or deleted the line of a resource | When the resource is deleted |

The file sync writes changes of the API and the operator back to the files, so a line changed elsewhere keeps its file. The operator does not write back to resources. That means:

- **API change, file change, deleted file or API `DELETE` of a line of a `Line` resource:** the operator applies the resource again right away, and with file sync, its file follows. The change has an effect only for that moment, e.g. it may restart the line's source
- **API change to a line with a file:** written to the file, so it survives a restart. A change to the file afterwards wins over it
- **Changes of the same line at the same moment:** applied one after the other, in no defined order; the last one wins, and for a line of a resource the operator applies the resource afterwards

A line belongs to a resource on an instance if the instance runs the resource: its namespace is watched (`--watch-namespace`) and, with `--depot`, its `spec.depotRefs` name the depot. Lines under a name like `<namespace>.<name>` without such a resource, e.g. in a namespace the instance does not watch, are left alone.

Give every line one source that owns it and change it only there:

- With the operator, change lines only through `Line` resources, and use the API and the files to read them
- Use file sync together with the operator only to keep a copy of the lines on disk
- The operator names its lines `<namespace>.<name>`; do not create lines with the name of a resource through the API or a file, or the operator replaces them

---

## 📊 Metrics

`GET /metrics` on the HTTP API serves TRAM's metrics in the Prometheus format, for Prometheus or any other scraper. They come in two kinds:

- **Node metrics** are what the core measures around every node, whatever its type: records, bytes and durations. By default the source and the sinks of every line are measured and the stages are not; a line chooses them in its `metrics`, see [Choosing the metrics of a line](#choosing-the-metrics-of-a-line). They are listed below
- **Component metrics** are what a component measures itself, like the numbers a `sequence_check` stage checked. They are off by default, except those of the `sequence_check` stage; a component chooses them in its own `metrics`, see [Choosing the metrics of a component](#choosing-the-metrics-of-a-component). They are listed with each component in [COMPONENTS.md](COMPONENTS.md)

The node metrics:

To check that every event arrived, number the events and check the numbers downstream; [Checking Delivery End to End](#checking-delivery-end-to-end) shows how, with these metrics and without them.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `tram_node_records_total` | Counter | `line`, `node`, `kind`, `signal` | Records the node received: log records, metric data points and spans. `kind` is `source`, `stage` or `sink`, `signal` is `logs`, `metrics` or `traces` |
| `tram_node_records_out_total` | Counter | `line`, `node`, `kind`, `signal` | Records a source or stage passed on: log records, metric data points and spans. With several children, each record counts once, not once per child. Sinks pass nothing on |
| `tram_node_bytes_total` | Counter | `line`, `node`, `kind`, `signal` | Size of the OTLP data the node received, in bytes, encoded as protobuf without compression: the volume, whatever a sink's compression or protocol. Recorded by sinks by default |
| `tram_node_duration_seconds` | Histogram | `line`, `node`, `kind`, `outcome` | Time the node took to handle an event. `outcome` is `ok`, `rejected` (the event was refused for good, e.g. by a `validation` stage), `cancelled` (the caller gave up, e.g. an OTLP client that closed its connection) or `error`. An expired `delivery_timeout` counts as `error`, since then TRAM took too long |
| `tram_source_request_size_bytes` | Histogram | `line`, `node`, `kind`, `encoding`, `body` | Size of the requests a source decoded events from, such as the OTLP source. `body` is `received` (as sent, e.g. gzip-compressed) or `decoded` (after undoing the content encoding), `encoding` is `gzip` or `identity`. Sources that consume messages, like the broker source, report nothing |

Every metric of a line, the ones above and those of its components like the [Sequence Stage](COMPONENTS.md#sequence-stage), also carries the labels the line sets in [`metrics.labels`](#labelling-the-metrics-of-a-line).

The endpoint also serves the Go runtime (`go_*`) and process (`process_*`) metrics.

For a source, the records are what it accepted and passed on, each counted once however many branches the line has, and the outcome is the result its client gets: an event a single branch fails fails for the client. Events a source refuses before passing them on, such as an OTLP request that cannot be decoded, are not counted.

Events pass through a line synchronously, so the duration of a source or stage includes the stages and sinks below it, and for a `batch` stage the time an event waits for its batch to be flushed. The duration of a source is the time its client waits for TRAM. Only the duration of a sink is its own.

So the time a line's stages take, including the wait of a `batch` stage, is the duration of its source minus that of its sinks, without measuring the stages themselves.

A stage's input minus its output is what it dropped, so the share each stage drops, for lines that measure the records of their stages, is:

```promql
1 - sum by (line, node) (rate(tram_node_records_out_total{kind="stage"}[5m]))
  / sum by (line, node) (rate(tram_node_records_total{kind="stage"}[5m]))
```

The average size of the requests a source received, compressed as sent and decoded, and the share of requests above 1 MB, half of a common 2 MB ingress limit:

```promql
sum by (line, body) (rate(tram_source_request_size_bytes_sum[5m]))
  / sum by (line, body) (rate(tram_source_request_size_bytes_count[5m]))

1 - sum by (line) (rate(tram_source_request_size_bytes_bucket{body="received",le="1.048576e+06"}[5m]))
  / sum by (line) (rate(tram_source_request_size_bytes_count{body="received"}[5m]))
```

A stage that drops every record of a signal, such as a `filter` whose CEL expression for it is `"false"`, has no output series for that signal, so drop the `signal` label or use `or vector(0)` when comparing per signal.

### Choosing the metrics of a line

Every node is a series of its own per metric, so many lines with several stages each add up to many series. The optional `metrics` field of a line turns each node metric on or off per kind of node; fields left out keep their defaults:

| Field | Metrics | Defaults |
|-------|---------|----------|
| `records` | `tram_node_records_total` and `tram_node_records_out_total` | `source: true`, `stages: false`, `sinks: true` |
| `duration` | `tram_node_duration_seconds` | `source: true`, `stages: false`, `sinks: true` |
| `request_size` | `tram_source_request_size_bytes` | `true` |
| `bytes` | `tram_node_bytes_total` | `source: false`, `stages: false`, `sinks: true`; a source's sizes are in `tram_source_request_size_bytes` |

To see what each stage of a line drops and how long it takes:

```json
"metrics": {
  "records": {"stages": true},
  "duration": {"stages": true}
}
```

The field also sets the labels of the line's metrics, see [Labelling the metrics of a line](#labelling-the-metrics-of-a-line).

The field is part of the line in the API, in the files of the file sync and in the `Line` resource of the Kubernetes operator (`spec.metrics`). Changing it rewires the line's stages and sinks but keeps its source running. Series of a node that stops being measured stay at their last value until TRAM restarts.

### Choosing the metrics of a component

A component's own metrics come in groups, and the optional `metrics` field of the source, a stage or a sink turns each group on or off by its name; groups left out keep their defaults. A group the component does not have is refused, as is any group for a component without metrics of its own:

```yaml
stages:
  - name: sequence
    type: sequence
    from: in
    metrics: { markers: true }      # the marker counters, the rest stays off
    spec: { ... }
  - name: check
    type: sequence_check
    from: sequence
    metrics: { waiting: false }     # the outcomes stay on
    spec: { ... }
```

| Component | Group | Metrics | Default |
|-----------|-------|---------|---------|
| [`broker`](COMPONENTS.md#broker-claim-check) source and sink, with `claim_check` | `operations` | object storage puts or gets by outcome | `false` |
| | `durations` | time the puts or gets took | `false` |
| | `sizes` | bytes put or read | `false` |
| [`object_storage`](COMPONENTS.md#object-storage-sink) sink | `operations` | object storage puts by outcome | `false` |
| | `durations` | time the puts took | `false` |
| | `sizes` | bytes put | `false` |
| [`sequence`](COMPONENTS.md#sequence-stage) | `numbers` | numbers given and burned, records left unnumbered | `false` |
| | `markers` | burn and close markers by outcome, markers waiting to be sent | `false` |
| | `keys` | keys counted, counters forgotten | `false` |
| [`sequence_check`](COMPONENTS.md#sequence-check-stage) | `outcomes` | numbers checked by outcome, records without a number | `true` |
| | `waiting` | epochs tracked, numbers still awaited | `true` |
| [`transform`](COMPONENTS.md#transform-stage) | `failures` | statements that failed | `false` |
| [`value_map`](COMPONENTS.md#value-map-stage) | `lookups` | lookup outcomes and values, counted per record | `false` |
| | `tables` | size, staleness, connection and updates of the table | `false` |

The `sequence_check` stage is the exception that records its metrics by default: they are the evidence it exists for. The metrics of the `sequence` stage only explain what a check counts, e.g. whether a lost number belongs to a burn marker that was dropped.

Like the node metrics, a component's labels are those of its line, see [Labelling the metrics of a line](#labelling-the-metrics-of-a-line). The field is part of the line in the API, in the files of the file sync and in the `Line` resource of the Kubernetes operator; the web UI of the dispatcher shows a switch per group in the form of each component. Changing it replaces only this component, see [Updating a Line](#updating-a-line): a `sequence` stage starts new epochs, a `sequence_check` stage forgets the numbers it waits for.

### Labelling the metrics of a line

The `line` label names a line, but not what it belongs to, such as the tenant it delivers for. Many lines of one tenant can run in one instance, so neither the pod nor the namespace tells them apart. `metrics.labels` adds fixed labels to every metric of the line, the core's and its components':

```json
"metrics": {
  "labels": {"tenant_id": "0b5e1d2c-3f4a-4b6c-8d9e-0a1b2c3d4e5f", "tier": "shared", "class": "logs"}
}
```

A line has one value per label, so labels add no series. The rules:

- at most 16 labels
- names are letters, digits and underscores, and do not start with a digit or `__`
- `line`, `node`, `kind`, `signal`, `outcome`, `encoding`, `body`, `op` and `use` are TRAM's own and cannot be set
- values are at most 256 bytes

A line with invalid labels is refused. Changing the labels rewires the line's stages and sinks but keeps its source running; the series with the old labels stay at their last value until TRAM restarts.

What a tenant's lines delivered, over all of them, in bytes and records per second:

```promql
sum by (tenant_id) (rate(tram_node_bytes_total{kind="sink"}[5m]))
sum by (tenant_id) (rate(tram_node_records_total{kind="sink"}[5m]))
```

Restrict `node` to the sinks that deliver, if lines also have sinks that hand events on inside TRAM, such as a buffer.


---

## 💻 The tram CLI

The `tram` binary is the server and its command-line interface. The commands that talk to a server use its [admin API](#admin-api); the others work on local files:

| Command | What it does | Talks to |
|---------|--------------|----------|
| `tram line list`, `get`, `apply`, `diff`, `delete` | Manage the lines of a server with line files | admin API |
| `tram tap <line>` | Show the events passing a running line, see [Tapping a Line](#tapping-a-line) | admin API |
| `tram validate <files>` | Check line files without running them | – |
| `tram test <file>` | Run the test cases of a line file, see [Test Cases](#test-cases) | – |
| `tram components` | List the sources, stages and sinks and their drivers | – |

Every command explains itself with `--help`; the [Command Reference](docs/cli-reference.md) lists them all with their flags.

### Installing the CLI

The CLI is the `tram` binary, see [Installation](#installation): `go install github.com/go-tram/tram/cmd/tram@latest`. For completion of commands and flags in the shell, load the script of `tram completion`, e.g. for zsh:

```bash
tram completion zsh > "${fpath[1]}/_tram"        # or: source <(tram completion zsh)
```

`tram completion bash`, `fish` and `powershell` work alike. As a kubectl plugin, the binary is `kubectl-tram`, see [As a kubectl Plugin](#as-a-kubectl-plugin).

### Where the CLI Connects

A command that talks to a server finds its target in this order; the CLI has no configuration of its own:

1. `--kube`, `--depot <name>` or `--selector <labels>`: TRAM pods in Kubernetes, see below
2. `--admin-endpoint <host:port>`
3. `TRAM_KUBE=1` (Kubernetes) or `TRAM_ADMIN_ENDPOINT`
4. `localhost:50052`

**Kubernetes**: the CLI reaches the pods itself, as `kubectl port-forward` does, through the kubeconfig: its current context and namespace, or the flags of kubectl, like `--context`, `-n`, `--kubeconfig`, `--cluster` and `--user`. Which pods:

- `--kube`: the pods of the Depots that run the line. The CLI reads the line's `Line` resource and takes the Depots of its `spec.depotRefs`. A command about no line, like `tram line list`, takes the only Depot of the namespace
- `--depot <name>`: the pods of that Depot
- `--selector <labels>`: the pods with those labels, e.g. TRAM pods without a Depot

```bash
tram tap logs --kube -n observability     # the Depots of the Line resource logs
tram line list --kube -n observability  # the only Depot of the namespace
export TRAM_KUBE=1                        # --kube for every command
```

The core names the line of a `Line` resource `<namespace>.<name>`. In Kubernetes, the CLI takes the name of the resource, as kubectl does, in the namespace of `-n` or the kubeconfig: `tram tap logs -n observability` taps `observability.logs`. A name with a dot is the full name.

The CLI takes the admin port of each Depot's spec, and for a selector `--admin-port` (default `50052`). It needs the permissions of a port forward: `get` and `list` on `pods`, `create` on `pods/portforward`, and `get` and `list` on `depots` and `lines`. Every pod runs every line, so reading commands ask one of them, and `tram tap` taps all of them. Commands that change lines are refused there: the lines of those pods come from `Line` resources or the file sync, which would undo a change, and a change through the API would reach one pod only.

### As a kubectl Plugin

Named `kubectl-tram`, the binary is a kubectl plugin: `kubectl tram` runs it. Then Kubernetes is the default target, `--kube` is implied, and it has only the commands of the CLI, not `server`, `dispatcher` or `drain`:

```bash
ln -s "$(command -v tram)" /usr/local/bin/kubectl-tram
kubectl tram tap logs -n observability
kubectl tram line list -n observability --context prod
```

`--admin-endpoint` or `TRAM_ADMIN_ENDPOINT` still choose an address. For completion, kubectl calls `kubectl_complete-tram`:

```bash
printf '#!/bin/sh\nkubectl tram __complete "$@"\n' > /usr/local/bin/kubectl_complete-tram
chmod +x /usr/local/bin/kubectl_complete-tram
```

### Managing Lines

`tram line` works with line files, the files of the file sync and `tram test`: a bare line object or `{"line": {...}}`. A directory stands for its `*.json` files.

```bash
tram line list
tram line get my-line > my-line.json     # a line file that applies unchanged
tram line diff -f my-line.json             # a unified diff and what applying would do
tram line apply -f lines/ --dry-run
tram line apply -f lines/
tram line delete my-line
```

`apply` plans every line with a [dry run](#dry-run) first: an unchanged line is left alone, and the output says whether a line was `created`, `updated, changed stages and sinks replaced` below its running source, or `rebuilt`.

### Checking Line Files

`tram validate` checks line files without running them and without a server: their format, the line name, that the line is a tree, and the spec of every component. Every invalid component is reported, and two files with the same line name are an error. It contacts nothing: a broker component checks its options without connecting, an OTLP source opens no port. Stages are built as in `tram test`, so an `encryption` stage with the `stackit-kms` driver contacts the KMS. References like `secretKeyRef` are resolved from `--secrets`, as in `tram test`.

```bash
tram validate lines/
tram validate my-line.json --secrets secrets.json
```

```
ok   lines/logs.json (logs)
FAIL lines/metrics.json
  line spec is invalid: only-errors
  failed to compile CEL expression: ERROR: <input>:1:8: Syntax error: ...
Error: 1 of 2 line files are invalid
```

`tram components` lists the sources, stages and sinks of the binary with their drivers; [COMPONENTS.md](COMPONENTS.md) documents them.

### Tapping a Line

`tram tap` shows the events passing a running line, to see what a source receives, what a stage makes of it, or why a sink fails:

```bash
tram tap my-line                                # every component
tram tap my-line --component loki --rate 10     # one component, at most 10 events per second
tram tap my-line -o json --limit 100 > events.ndjson
tram tap logs --kube -n observability                    # every pod that runs it
tram tap my-line --fields 'record.body,resource.attributes["service.name"]'  # chosen fields per record
```

```
10:00:00.120  source otlp  logs 2
    ERROR disk full host=web-1
    INFO  request done host=web-1 status=200
10:00:00.121  stage  only-errors  logs 1
    ERROR disk full host=web-1
10:00:00.135  sink   loki  logs 1  error 14ms: connection refused
    ERROR disk full host=web-1
```

- **What it shows**: a copy of each event at the source and every stage, as they passed it on, and at every sink, as it received it, with whether the sink took it, its error otherwise, and how long it took. `--component` taps one of them
- **It never changes or slows down the line**: the tap is not part of the line's spec, so no line is rebuilt and no configuration source sees a change. Events the tap cannot take in time, or beyond `--rate`, are dropped and reported on stderr (`dropped 12 events`), never held
- **Chosen fields**: `--fields` shows the named fields of each log record, metric or span as `label=value` pairs instead of the usual line, e.g. `body="disk full" service.name=api`. Fields are named like the variables of [CEL expressions](COMPONENTS.md#-cel-expressions): `record.body`, `record.severity_text`, `record.attributes["http.route"]`, `resource.attributes["service.name"]`, `scope.name`, `span.name`, `span.status`, `metric.name`, and `pod` for the pod an event came from. The tap view of the dispatcher's web UI offers the same fields as columns
- **It follows the line**: the tap keeps running when the line is updated or restarts, and ends when the line is deleted or the tapped component is removed
- **It taps every pod**: with several replicas, e.g. of a Depot, every pod runs every line and gets its share of the data. With `--kube`, `--depot` or `--selector`, `tram tap` taps all pods, shows the pod of every event (`"pod"` in JSON), and follows scaling and rollouts; `--rate` and `--limit` count for all of them together. A tap through `kubectl port-forward deploy/...` sees only the pod the forward picked
- **Where it connects**: the [admin API](#admin-api) of the server over gRPC, see [Where the CLI Connects](#where-the-cli-connects). `-o json` writes one `TapLineResponse` per line, in the JSON mapping of Protobuf: like OTLP/JSON, but with trace and span IDs in base64 instead of hex

Over HTTP, the admin API streams the same events, one JSON object per line:

```bash
curl -N 'http://localhost:50052/v1/lines/my-line/tap?component=loki&rate=5'
```

### Exit Codes

Every command exits with `0` on success and `1` otherwise, with the reason on stderr, so scripts and CI jobs can rely on them:

| Command | Exits with `1` when |
|---------|---------------------|
| `tram validate` | a line file is invalid |
| `tram test` | a test case fails |
| `tram line apply`, `delete` | a line could not be applied or deleted; the others still are |
| `tram line diff` | applying a line would fail; differences alone exit with `0` |
| `tram tap` | the tap ends on its own: the line is deleted, the component removed or the server stops. Ctrl-C and `--limit` end it with `0` |
