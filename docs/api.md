# API

One Connect service, `pipberry.v1.LogService`, defined in
[`api/proto/pipberry/v1/log.proto`](../api/proto/pipberry/v1/log.proto) and generated with Buf.
Every agent serves it over HTTP/1.1 and HTTP/2, in the clear or [over TLS](operations/security.md#tls),
so the same endpoint speaks the Connect protocol, gRPC and gRPC-Web, in binary protobuf or JSON.
Answers of a kilobyte or more are compressed for clients that accept gzip.

| RPC | Does |
|---|---|
| `Produce` | Append one producer batch to one partition |
| `Fetch` | Read a partition from an offset, cached or fresh, with optional long poll |
| `CommitOffset`, `FetchOffset` | Write and read where a consumer group is in a partition, on any agent |
| `CreateTopic`, `AlterTopic` | Write the next topic revision (repeating the same request is harmless) |
| `DescribeTopic`, `ListTopics` | Read topic revisions |
| `DescribePartition` | Owner, epoch, head generation, next offset, log start, successor, newest checkpoint |
| `DescribeAgent` | Agent ID, cluster, version, mode |
| `DescribeCluster` | Every agent: state, endpoint and groups served, as this agent knows them from heartbeats |
| `TakeOverPartition` | The receiving agent claims the partition's group with an epoch change |
| `HandOffPartition` | The owner commits what it accepted and seals the group for a successor |

`GET /healthz` answers `ok` without authentication. `GET /metrics` has the
[metrics](operations/metrics.md) for Prometheus and takes a token with the scope `metrics`.

## Results

`Produce`, `Fetch`, `CommitOffset`, `FetchOffset`, `TakeOverPartition` and `HandOffPartition`
always answer HTTP 200 and carry the outcome in `result`, with the same codes as the core:
`COMMITTED`, `DUPLICATE`, `NOT_OWNER` (with `owner_hint`, and `owner_endpoint` when it is
known), `UNKNOWN_RESULT`, `UNAVAILABLE`, `OUT_OF_ORDER_SEQUENCE`, `UNKNOWN_PRODUCER`,
`INVALID_REQUEST`, `TOPIC_NOT_FOUND`, `OK`, `OFFSET_OUT_OF_RANGE`, `OFFSET_CONFLICT` (with the
commit that got there first). Admin calls use Connect
error codes: `invalid_argument`, `already_exists`, `not_found`, `aborted` (a concurrent alter
won), `unknown` (outcome not known yet, retry the same request) and `unavailable`.
`AlterTopic` takes `if_revision`: the change then goes in the revision right after it or
nowhere. A retry of such an alter that arrives after newer alters is settled by what that
revision holds, so it can never roll a topic back (`pipberry topic alter --if-revision`).

A client must treat `UNKNOWN_RESULT`, `UNAVAILABLE`, `NOT_OWNER`, timeouts and dropped
connections as "maybe written" and resend the identical batch with the same producer ID and
sequence. The agent answers `DUPLICATE` with the original offsets if it landed. A batch is
never given a new sequence: see [the SDK rules](sdk.md).

`CommitOffset` takes `on_generation`, the generation the member last saw. The commit goes right
after it or nowhere, so a repeated commit is harmless and a second member on the same partition
is found out: see [consumer offsets](protocols/offsets.md).

With `server.forward_to_owner: true` an agent passes a produce for another agent's group on to
that agent and returns its answer, for clients that can reach only some agents. A request is
passed on once. If the owner does not answer, the result is `UNKNOWN_RESULT`: the batch may have
been committed. Clients that can reach every agent do better without: a redirect is paid once,
forwarding on every batch.

One error is as good as an answer: `resource_exhausted` (HTTP 429) with a `Retry-After`. The token is over
one of its [limits](operations/security.md#limits) and nothing was written. Send the same bytes to the
same agent again after that many seconds, not before.

Every response, errors included, carries `Pipberry-Agent: <agent id>`, so a client can map a
`NOT_OWNER` hint to an endpoint.

## Authentication

Bearer tokens, each good for some of `produce`, `consume`, `admin` and `metrics`, and if you like for
some topics and so much a day: see [tokens](operations/security.md#tokens). Without any the API is open.
Over TLS agents can also ask clients for a certificate.

## From a browser

A page may call an agent once the agent lets its origin in. By default no page may.

```yaml
server:
  allow_origins: [https://app.example.com]   # localhost is any page of the agent's own machine, "*" any page at all
```

`pipberry dev` lets in the pages of your own machine, and others with `--allow-origin`. Cookies are
never used: a page can do what its token is good for and nothing else. Whoever opens the page can read
that token, so give it one for [exactly what the page does](operations/security.md#tokens).

## Plain JSON

```sh
curl -s localhost:9090/pipberry.v1.LogService/CreateTopic \
  -H 'Content-Type: application/json' -d '{"name": "orders", "partitions": 4}'
curl -s localhost:9090/pipberry.v1.LogService/Produce -H 'Content-Type: application/json' \
  -d '{"topic": "orders", "producerId": "AZUAAAAAAAAAAAAAAAAACg==", "records": [{"value": "aGk="}]}'
curl -s localhost:9090/pipberry.v1.LogService/Fetch -H 'Content-Type: application/json' \
  -d '{"topic": "orders", "mode": "READ_MODE_FRESH"}'
curl -s localhost:9090/pipberry.v1.LogService/CommitOffset -H 'Content-Type: application/json' \
  -d '{"group": "billing", "topic": "orders", "offset": "1", "member": "worker-1", "onGeneration": "0"}'
```

Bytes fields are base64 and 64-bit integers are strings, as in the protobuf JSON mapping.

## Multi-agent mode

Any number of agents may share a bucket. Each serves the groups whose chain names it and
answers `NOT_OWNER` with the owner for the rest; reads are served by any agent.

- `CreateTopic` writes revision 1, then a genesis record per group. A group whose genesis is
  missing (a crash between the two) is created on first use.
- Groups open lazily: the writer recovers the chain from the bucket
  ([recovery](protocols/recovery.md)) and continues from that validated state. Restarting with
  the same agent ID and bucket resumes every group, producer dedup included. A group whose
  chain is corrupt or whose store refuses access answers `UNAVAILABLE` and is retried on the
  next request; the agent logs an alert at error level with the records involved.
- `DescribePartition` reports the writer's phase: `recovering`, `serving`, `taking_over`,
  `sealing`, `uncertain` (a commit outlived its deadline undecided), `fenced` or `halted`, with
  the reason. A fenced agent describes the chain as it last read it.
- Groups move by themselves ([liveness](protocols/liveness.md)): agents watch each other's
  heartbeats, take over from one that died, spread groups over the agents that are up, and hand
  their groups over before they stop. A `NOT_OWNER` never names an agent known to be dead.
- Ownership also moves on request. A restarted agent fences its earlier incarnation. `TakeOverPartition`
  claims a group from a live or dead owner; the old owner learns from its next commit, an idle
  probe every 2 s or a read that sees the newer epoch. `HandOffPartition` drains the owner and
  writes a seal; the successor takes over on its next request. Within 30 s of becoming owner a
  handoff needs `force`.
- A stale owner never refuses a sequence from memory: it reads the slot past its head first,
  so a client that moved on at the new owner is redirected rather than told its sequence is
  out of order.
- The owner writes a checkpoint every 1,000 commits or 5 minutes, and `hint.json` every 64
  commits or 10 s.
- Producer rules and the record limit come from the topic revision, so writers and readers
  agree on them. Altering the record limit applies to the next produce on every open group.
- A writer's acknowledgement reaches the group's reader before the client hears it, so a
  client's next cached read sees its own writes.

## Breaking changes

`make proto-check` runs `buf lint`, `buf format` and checks that the generated code is current.
`make proto-breaking` compares against `main` with the `WIRE_JSON` rules, so neither the
binary nor the JSON encoding may break. Both run in CI. TypeScript generation is configured in
`buf.gen.ts.yaml` for the TypeScript SDK.
