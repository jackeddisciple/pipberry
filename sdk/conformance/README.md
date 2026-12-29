# SDK conformance vectors

Every SDK must give the same results on these vectors. Each file in `vectors/`
describes simulated agents and what they do with each produce request (lose
the reply, answer UNKNOWN_RESULT, NOT_OWNER with a hint and maybe an endpoint,
refuse the sequence, say when to come back), which of them the client is not told about (`undialled`),
the records the client sends, and what must follow: each record's offset or
error category, every request the agents saw (a retry must resend identical
bytes), and the final log.

The simulated agent in `conformance.go` decides sequences with the engine's
own producer table. The Go runner is `sdk/go/conformance_test.go`:

    go test ./sdk/go -run Conformance

The one for TypeScript is `sdk/ts/tests/vectors.ts`, which any runtime with `fetch` can load. SDKs in other
languages talk to the same agents over HTTP. This prints an address and ends with its input:

    go run ./sdk/conformance/cmd/agents

| Call | Does |
|---|---|
| `GET /vectors` | Lists every vector |
| `POST /clusters` with `{"vector": "happy-path"}` | Starts its agents: `{"id": "1", "urls": [...]}` |
| `POST /clusters/1/trim` | Takes a `trim` step |
| `POST /clusters/1/check` with `{"results": [...], "reads": [...]}` | Stops them and lists every difference: `{"diffs": []}` |

It also runs real agents on a bucket in memory: `POST /real` with `{"agents": 2}`, then
`/real/1/kill/agent-a`, `/real/1/start/agent-a` and `/real/1/stop`. Pages in a browser may call all of it.

`keys.json` says which partition a key goes to. Every SDK has to agree, or records of
one key lose their order.

Records of one `send` step go out as one batch: queue them, then flush.
A `trim` step drops records as retention does, and a `read` step has a named
consumer return up to `records` records: `expect.reads` holds the offsets, how
many records the consumer has skipped so far and the error that ended it.
Agents answer one record per fetch, so a trim can come between any two.
Error categories: `unknown_result`, `not_sent`, `out_of_order_sequence`,
`unknown_producer`, `invalid`, `topic_not_found`, `closed`, `offset_out_of_range`, `over_limit`. Only `unknown_result` means the record may have been
written; `not_sent` is a record that never left the client because its partition
broke first. Records are measured as the engine measures them: 16 bytes plus key
and value, plus 4 bytes, key and value per header.
