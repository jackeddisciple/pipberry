# ADR-014: Connect API now, Kafka wire protocol deferred

- Status: Accepted
- Date: 2026-12-12

## Context

Clients need an API to produce, fetch and manage topics. The Go SDK, the TypeScript SDK and
the CLI must agree on the wire format exactly, browsers should be able to call it, and plain
HTTP/JSON gateways should need no client library. Kafka compatibility would bring existing
clients, but its protocol assumes broker-owned partitions, consumer group coordination and
offsets assigned on receipt, none of which match a chain where offsets are assigned only
when a commit record is built from the head.

## Decision

- The API is one Connect service, `pipberry.v1.LogService`, in protobuf, generated with Buf
  (`protoc-gen-go`, `protoc-gen-connect-go`; `protoc-gen-es` configured for TypeScript).
- Agents serve HTTP/1.1 and cleartext HTTP/2 on one port, so Connect, gRPC and gRPC-Web all
  work, in binary or JSON.
- `Produce` and `Fetch` carry protocol outcomes in a `result` enum whose numbers equal the
  core result codes, so ambiguity (`UNKNOWN_RESULT`) is never confused with a transport
  error. Admin calls use Connect error codes.
- Every response names the answering agent in `Pipberry-Agent`.
- `buf lint` (STANDARD), `buf format`, a generated-code drift check and `buf breaking`
  against `main` with `WIRE_JSON` rules run in `make check` and CI.
- The Kafka wire protocol is deferred until after the core is proven. It would be a separate
  front end over the same agent.
- New dependencies: `connectrpc.com/connect` and `google.golang.org/protobuf` (the API and
  its generated code); `github.com/spf13/cobra` (the CLI command tree);
  `github.com/rogpeppe/go-internal` (testscript, for golden CLI tests).

## Consequences

- One `.proto` file is the contract for every client; the conformance vectors check that
  SDKs also agree on retry behavior, which the schema cannot express.
- JSON clients can produce with `curl`. 64-bit integers are strings in JSON.
- Existing Kafka clients cannot connect yet.

## Alternatives considered

- Kafka wire protocol first: large surface, semantics that fight the commit chain, and no
  browser story.
- Plain REST with hand-written JSON: no generated clients, so the SDKs could drift.
- gRPC only: no browsers without a proxy, and no curl.
