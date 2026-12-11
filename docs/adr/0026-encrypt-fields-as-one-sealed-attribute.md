# 0026: Encryption Seals the Listed Fields into One Attribute

- **Status:** Accepted
- **Date:** 2026-12-11

## Context

The encryption stage encrypted the body of every log record and each listed attribute on its own, in place, and set the marker attributes `<prefix>.algorithm`, `<prefix>.key_id` and `<prefix>.wrapped_key`. With a random nonce per value, equal values do not give equal ciphertexts, but the format still gave away a lot:

- **Which fields are sensitive and which an entry has:** the keys of the encrypted attributes stayed in cleartext.
- **The length of every value:** a ciphertext is its plaintext plus 28 bytes, which reveals values of low entropy (`AUDIT` or `SERVICE`, `true` or `false`, codes and IDs of fixed format).
- **Moved ciphertexts went unnoticed:** nothing bound a ciphertext to its attribute, record or key, so one could be moved to another attribute and still decrypt.

It also encrypted string values only, and logs only. Encrypted log records are meant to be decrypted in flight by another TRAM instance, but also to be stored encrypted, e.g. in Loki, and decrypted later.

## Decision

- **One sealed attribute per entry.** The stage takes the fields listed in `fields` out of every log record, span or data point, bundles them, encrypts the bundle once and stores it in one attribute, the `target` (default `tram.encrypted`). The listed fields are removed. Every entry of a signal with fields gets the target, an empty bundle included, so its presence does not tell whether the entry had any of the fields
- **Fields per signal, of any type.** `fields.logs`, `fields.metrics` and `fields.traces` name `body` (log records only) and `attributes["key"]`, the syntax of CEL expressions. The bundle is the OTLP JSON of the fields (`{"body": {…}, "attributes": [{"key": …, "value": {…}}]}`), so values of every type are encrypted, come back with their type, and can be read without protobuf tools. A signal without fields passes unchanged
- **Decryption restores, without a field list.** Which fields the bundle holds is part of what is encrypted. The decryption stage decrypts the target of every entry, removes it and puts the fields back; an entry without the target passes. A restored field never overwrites one the entry has again, which rejects the event
- **The target holds a JWE** ([RFC 7516](https://www.rfc-editor.org/rfc/rfc7516)) in compact serialization, a string every backend stores unchanged, so data can be decrypted outside TRAM with any JOSE library and the key. The protected header names `alg` (`A256KW` for a local key; `stackit-kms` for the KMS), `enc: A256GCM`, `kid`, and the private parameters `tram.target` and `tram.signal`. Drivers name their `alg`; the `Crypter` and `Decrypter` ports take additional authenticated data, the encoded header, as RFC 7516 prescribes. The marker attributes and `marker_prefix` are gone
- **Data keys rotate, without state.** Entries are encrypted with a random data key; the JWE's encrypted key is that data key, wrapped with the driver's key: AES Key Wrap (`A256KW`) with a local key, the KMS `encrypt` operation with `stackit-kms`. A shared rotator replaces the data key every hour or after 2^30 encryptions, in the background, so encryption never waits for the KMS; a failed replacement is retried every minute while the current key goes on, and a key is never used beyond 2^32 encryptions, the limit of AES-GCM with random 96-bit nonces (NIST SP 800-38D). `Encrypt` returns the wrapped key with the ciphertext, so both always match. Data keys live in memory only; the decrypting side unwraps each once and keeps up to 1024. Rotating the driver's key itself stays a change of the line
- **The context is authenticated and checked.** JWE authenticates the header with the ciphertext, so none of its values can be altered. The decryption stage compares `alg`, `kid`, `enc`, `tram.target` and `tram.signal` with its own key and with where it found the JWE: a JWE moved to another attribute or signal does not decrypt. A header with `crit` is refused
- **Replaced, not added.** The field-by-field mode goes; `attributes` and `marker_prefix` are refused

## Consequences

- Breaking for every encryption and decryption stage: `attributes` becomes `fields.logs` with `body` listed explicitly, and the decryption stage lists nothing. Records encrypted in the old format do not decrypt any more; drain them before upgrading. Before 1.0 that is a minor version
- The body is encrypted only when `body` is listed; without it, the stage leaves the body in cleartext, where the old stage always encrypted it
- An entry costs one encryption instead of one per field, and the 28 bytes of IV and tag once instead of per field. The JWE header (~150 bytes encoded) and the wrapped data key (54 characters with a local key, more with the KMS) are repeated in every entry, and base64url adds a third to the rest
- `stackit-kms` is not a registered JWE `alg`: a JOSE library cannot unwrap the data key itself. Outside TRAM, the KMS unwraps it first; the rest is standard AES-256-GCM as RFC 7516 prescribes
- A restart, a crash or a second instance needs nothing: each starts with a data key of its own, and every JWE carries the data key it was encrypted with. With `stackit-kms`, every data key costs one KMS call to wrap and one per decrypting instance to unwrap, about one an hour each
- Backends limit attributes, e.g. Loki's structured metadata to 64 KB per entry by default. With `body` listed, the target grows with the body; documented, not checked
- Encrypting data point attributes makes every data point a time series of its own, since every encryption differs. It is allowed, for metrics on their way to a decryption stage, and documented
- Restored attributes follow the entry's other attributes, so their order may differ from before

## Alternatives

- **Encrypt each field in place, as before:** leaks keys, presence and lengths, and leaves ciphertexts movable
- **An envelope of our own** (a protobuf message with version, key ID, wrapped key and ciphertext, base64-encoded): about 120 bytes smaller per entry, but only TRAM, or code written after this record, could decrypt it
- **COSE** (RFC 9052): the CBOR counterpart of JOSE, more compact, but with far fewer libraries and tools
- **A bytes attribute instead of a string:** no encoding overhead, but backends and exporters treat bytes differently
- **A nested attribute (`kvlist`) with the parts:** backends flatten nested attributes differently
- **`RSA-OAEP-256` with an exportable KMS public key**, a registered `alg`: the KMS would still unwrap, so decryption outside TRAM would not get simpler; it depends on asymmetric keys in the KMS
- **The JWE in the body, for Loki:** the log line could be larger than structured metadata, but it ties the format to one backend; what a user encrypts, and so how large the target gets, is the user's choice
- **`dir` with the local key as content key:** no encrypted key in the JWE, but the configured key itself would reach the AES-GCM limit, and only a change of the line could replace it
- **Rotation by deriving data keys from the local key** (e.g. HKDF with a salt in the header): no wrapped key per entry, but no registered `alg`, so JOSE libraries could not decrypt any more
- **Persisting data keys or counters:** not needed, since every JWE carries its wrapped data key and a new process can start with a new one
- **Padding the bundle to hide its total length:** possible later as an option; the bundle already hides the length of each field
