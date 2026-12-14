# 0028: Claims Are CloudEvents

- **Status:** Accepted
- **Date:** 2026-12-14
- **Supersedes:** the claim format of [0027](0027-claim-check-in-the-broker-source-and-sink.md)

## Context

The claim check (0027) publishes a claim in place of a message body that went into object storage. The claim is TRAM's own JSON, `{"tram.claim":{"key","size","sha256"}}`. Consumers other than TRAM, and producers that want to feed a TRAM source, have to learn a format that only TRAM uses. CloudEvents is the CNCF specification for event envelopes, and its `dataref` extension describes exactly this case: an event whose data is stored elsewhere.

Inline bodies stay plain OTLP protobuf, which is already a standard format; only the claim changes.

## Decision

- **A claim is a CloudEvent 1.0 in the JSON event format** (structured mode). Binary mode carries the attributes in headers or properties, which the broker contract does not have (see 0027), so the event is the message body. It still starts with `{`, so claims and inline bodies keep being told apart by their first byte
- **Attributes:**
    - `id`: the UUIDv7 in the object's name
    - `source`: `/tram/sinks/<sink name>`
    - `type`: `io.github.go-tram.otlp.<signal>`, e.g. `io.github.go-tram.otlp.logs`
    - `time`: when the object was stored
    - `datacontenttype`: `application/x-protobuf`, the media type of the object; its compression shows in the object's name and content encoding
    - `dataref`: the object key as a relative URI reference. Characters a URI path may not hold, `:` and a leading `/` are percent-encoded, so no scheme or authority can be read from it
    - `datasize` and `datasha256`: extension attributes with the object's size and hex-encoded SHA-256, which the source verifies
- **The claim still names no bucket.** `dataref` may be a URI reference, so the key alone is valid; the source reads only from the store in its own options. A `dataref` with a scheme, an authority, a query or a fragment is rejected
- **The source checks what it needs:** `specversion` `1.0`; `id`, `source` and `type` set; `dataref`, `datasize`, `datasha256`; `datacontenttype`, if set, `application/x-protobuf`. It does not require TRAM's `type` or `source`, so other producers can send claims. Unknown attributes, such as `subject` or other extensions, are ignored
- **Hand-written, no SDK.** The claim is one struct marshalled with `encoding/json`. The CloudEvents SDK abstracts transports TRAM does not use; it was tried for the brokers before and removed
- **A hard break.** The source no longer reads `{"tram.claim":…}`; such a claim is rejected like any invalid one. The format was released in 0.13.0 two days earlier and is used only in test setups; drain the broker before upgrading, or let old claims be rejected

## Consequences

- Consumers can read claims with any CloudEvents library and follow `dataref` into the bucket they are given
- A claim grows from about 250 to about 450 bytes with a typical key, still negligible next to the bodies it replaces
- `datasize` and `datasha256` are TRAM's extension attributes: CloudEvents defines no integrity extension
- Claims in a broker during an upgrade from 0.13.0 are rejected

## Alternatives

- **Keep the own format:** no change, but every consumer outside TRAM has to learn it
- **Binary mode:** needs headers or properties, which the broker contract does not have
- **Every message as a CloudEvent, inline bodies included:** one envelope for all messages, but inline OTLP protobuf would have to be base64 in JSON, a third larger and slower to encode and decode, and consumers that read plain OTLP today would break
- **`dataref` as `s3://<bucket>/<key>`:** self-describing, but it names the bucket, which 0027 deliberately leaves out of the claim
- **Accept both formats for a while:** costs code and a later removal for a format only test setups use
