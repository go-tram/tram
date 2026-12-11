[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/tram)](https://artifacthub.io/packages/search?repo=tram)
[![Release](https://github.com/go-tram/tram/actions/workflows/release.yml/badge.svg)](https://github.com/go-tram/tram/actions/workflows/release.yml)
[![CI](https://github.com/go-tram/tram/actions/workflows/ci.yml/badge.svg)](https://github.com/go-tram/tram/actions/workflows/ci.yml)

[Public Documentation](https://gotram.dev)

![TRAM Logo](docs/assets/TRAM_background.png)



# TRAM: A Lightweight, Extensible Data Pipeline Framework

TRAM is a **cloud-native, in-memory data pipeline framework** for building real-time data processing flows. It enables developers to create, transform, and route data through **tree-structured pipelines** where each tree contains a source, optional stages, and sinks as leaves.

Like a tram network carries people, TRAM carries data: a **Line** takes it from its source through its stages to its sinks, **Depots** are the groups of TRAM instances that run the Lines assigned to them, and on Kubernetes the **dispatcher** (`tram dispatch`) keeps the Depots running.

---

## ✨ Features

- **Tree-Based Pipelines**: Define complex data flows with a single source, optional stages, and multiple sinks as leaves
- **Cloud-Native**: Configure lines through the HTTP/gRPC API, JSON files, or Kubernetes custom resources; everything runs in memory
- **Extensible Architecture**: Easily add custom sources, stages, and sinks
- **Real-time Processing**: Event-driven architecture for low-latency data flows
- **OTLP-Native**: Logs, metrics and traces flow through pipelines as OpenTelemetry Protocol (OTLP) data
- **Web UI on Kubernetes**: `tram dispatch` serves a UI for Depots and Lines, to edit, validate, test and tap them as the signed-in user

---

## 🚀 Quick Start

Install the binary with Go and run the server:

```bash
go install github.com/go-tram/tram/cmd/tram@latest
tram server
```

Or run the container image, with both APIs listening in it:

```bash
docker run --rm -p 8080:8080 -p 50051:50051 ghcr.io/go-tram/tram
```

Create a line whose `generator` source emits an event every 5 seconds and whose `debug` sink logs it to stdout:

```bash
curl -X PUT http://localhost:8080/v1/streams/my-pipeline \
  -H "Content-Type: application/json" \
  -d '{
    "line": {
      "name": "my-pipeline",
      "source": {
        "name": "event-generator",
        "type": "generator",
        "spec": { "interval": "5s" }
      },
      "sinks": [
        { "name": "console", "type": "debug", "from": "event-generator" }
      ]
    }
  }'
```

The full walkthrough — installation from source, the first line with the CLI, and trying TRAM in Kubernetes with its web UI — is under [Quick Start](docs.md#-quick-start) and [Try TRAM in Kubernetes](examples/quickstart/README.md).

---

## 📖 Documentation

- **Documentation website**: [gotram.dev](https://gotram.dev) — the guide, every component, deployment on Kubernetes, and the CLI
- **This repository**: the long-form documentation lives in [docs.md](docs.md); [COMPONENTS.md](COMPONENTS.md) documents every source, stage and sink with its drivers
- **Kubernetes Operator**: see [the operator documentation](internal/adapters/k8scrd/README.md), and [the Helm chart](charts/tram/README.md)
- **Performance and Sizing**: see [BENCHMARK.md](BENCHMARK.md) for pipeline benchmarks and sizing guidance
- **Development**: see [CONTRIBUTING.md](CONTRIBUTING.md) for development and contribution guidelines

---

## 📜 License

TRAM is licensed under the **Mozilla Public License 2.0** - see the [LICENSE](LICENSE) file for details.
