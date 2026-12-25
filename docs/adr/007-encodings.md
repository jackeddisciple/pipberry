# ADR-007: Canonical JSON metadata, binary segments, SHA-256 and CRC32C

- Status: Accepted
- Date: 2026-12-11

## Context

Commit records are the authority and are linked by hash, so the bytes of a record must be a
pure function of its content. They also need to be readable by a human during an incident.
Segments hold the bulk of the data and are read a few blocks at a time.

## Decision

- Metadata objects are canonical JSON: RFC 8785 restricted to integers. The stored body is the
  canonical bytes, and a reader accepts a record only if it is canonical, has no unknown fields
  and re-encodes to the same bytes.
- Segments are a custom binary format (magic `PIPBSEG1`, version 1, big-endian) with intents in
  the header, CRC32C on the header, every block and the footer, and a footer index of offset,
  length and SHA-256 per block, closed by `PIPBEND1`. Varints are minimally encoded.
- SHA-256 links records and identifies blocks; CRC32C is the cheap framing check.

## Consequences

- Every encoding has exactly one byte form, so golden vectors, fuzzing (decode then re-encode
  must reproduce the input) and an independent verifier decoder are all meaningful.
- Any byte change needs a version bump, new goldens and an ADR.
- Integers above 2^53 are written exactly, which differs from strict JCS; nothing in the
  metadata relies on JavaScript number precision, and the TypeScript SDK never writes metadata.
- Compression is reserved (codec 1, flag bit 0) and rejected by v1 readers until it ships.

## Alternatives considered

- Protobuf or CBOR for metadata: compact, but not readable in a bucket browser, and
  deterministic encoding is easy to get subtly wrong.
- JSON without canonicalization: hash links break on key order or whitespace.
- Reusing an existing log segment format (Kafka record batches): carries fields and semantics
  Pipberry does not use, and no intents.
