# 0012: Object Storage Sink With S3 as Its First Driver

- **Status:** Accepted, partly built
- **Date:** 2026-11-22, updated 2026-12-04

## Context

Data should be archived in object storage, e.g. for long retention or analysis. Most providers speak the S3 API (AWS, STACKIT, MinIO, Ceph, R2); the format of the objects is a choice of its own (OTLP protobuf or JSON, Parquet, plain log bodies).

## Decision

- A sink `type: object_storage`, with the storage API as its driver ([0004](0004-components-as-concept-and-driver.md)): `s3` first, then `file` for local directories and tests; others only on demand. The driver interface stays small: check a key, put an object with its content type and encoding, close. A size limit joins it once the sink splits or rejects oversized objects
- The format is a separate field, `format`, with its options under its own name (`otlp_proto`, `otlp_json`, `parquet`, `body`). Encoders live in their own package, so other sinks can use them
- Keys come from a CEL expression per signal, like the destinations of the broker sink, with `timefmt` for time partitions. Records of one event with the same signal and key prefix become one object. By default a UUIDv7 ends every object name, so no upload overwrites another
- The sink, not the driver, builds keys, encodes and compresses, and acknowledges after the upload (at-least-once, [0006](0006-at-least-once-delivery.md)). It uploads the objects of an event concurrently. An object the store refuses for good, e.g. for its key, rejects the event; any other failure retries it
- Order: `s3` with `otlp_proto`, then Parquet for logs and traces, then metrics

## Built

`object_storage` with the `s3` driver and OTLP protobuf. `format` is not built yet; adding it later with the default `otlp_proto` changes no existing spec.

## Open

- **Object size:** the sink writes one object per event and key prefix. Larger objects, which columnar formats like Parquet need, come from a `batch` stage before the sink. Whether the sink should also collect events into objects by size and age is open; it would have to block callers until the upload like the batch stage does, so it is only worth building if the batch stage is not enough

## Alternatives

- **Format as the driver:** turned down, since `driver` means the technology talked to everywhere else, and format and storage vary independently
- **A sink per storage API, e.g. `type: s3`:** the first implementation did this. Turned down before its release, since a second storage API or `format` would have needed a breaking change ([0013](0013-value-map-driver.md))
- **Key templates such as `{signal}/{yyyy}/{uuid}`:** turned down for CEL expressions, which can also use attributes and match the other sinks
