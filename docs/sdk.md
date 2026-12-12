# Go SDK

`github.com/jackeddisciple/pipberry/sdk/go` (package `pipberry`) depends only on the generated
API and Connect.

```go
client, err := pipberry.Dial(ctx, "http://localhost:9090", pipberry.WithToken(token))
p := client.Producer("orders", pipberry.ProducerOptions{MaxBatchDelay: 20 * time.Millisecond})
off, err := p.Send(ctx, pipberry.Record{Key: []byte("order-42"), Value: payload}).Wait(ctx)

c := client.Consumer("orders", 0, pipberry.FromBeginning(), pipberry.Fresh())
for c.Next(ctx) {
	handle(c.Record()) // idempotent by offset
}
```

Runnable versions are in [`examples/go`](../examples/go).

## Producer rules

- A producer has a UUIDv7 ID and one sequence per partition, starting at 0.
- Records are batched per partition until `MaxBatchBytes` (1 MiB, at most 8 MiB) or
  `MaxBatchDelay` (10 ms). One batch per partition is in flight, so order survives retries.
- A record over `MaxRecordBytes` (8 MiB, the most any topic accepts) fails at once with
  `ErrInvalid` and uses no sequence. Records are measured as agents measure them: 16 bytes
  plus key and value, plus 4 bytes, key and value per header.
- `NOT_OWNER`, `UNKNOWN_RESULT`, `UNAVAILABLE`, timeouts and transport errors resend the
  identical request with the same sequence, with jittered backoff, until `RetryTimeout`
  (2 minutes). A `NOT_OWNER` hint routes the partition to the endpoint of that agent; without
  one the next endpoint is tried.
- `COMMITTED` and `DUPLICATE` resolve each record's future with its offset.
- `INVALID_REQUEST` and `TOPIC_NOT_FOUND` fail the batch and the sequence is reused, unless an
  earlier attempt was ambiguous: then the refusal cannot prove the sequence unused, so the
  outcome is `ErrUnknownResult`.
- `OUT_OF_ORDER_SEQUENCE`, `UNKNOWN_PRODUCER` or giving up after `RetryTimeout` breaks that
  partition for this producer. Records still queued for it, and records sent to it later,
  fail with `ErrNotSent`: they never left the producer, so sending them again with a new
  producer cannot duplicate them. Other partitions carry on.
- `Close` flushes. If its context ends first, retries stop: records in flight report
  `ErrUnknownResult` and records still queued report `ErrClosed`.
- `Wait` returns a record's outcome once known, even if its own context has ended.

Errors match `errors.Is` against `ErrUnknownResult`, `ErrNotSent`, `ErrSequence` (refined by
`ErrOutOfOrderSequence` and `ErrUnknownProducer`), `ErrInvalid`, `ErrTopicNotFound`,
`ErrTopicExists`, `ErrConflict`, `ErrUnavailable`, `ErrClosed` and `ErrOffsetOutOfRange`. Only
`ErrUnknownResult` means a record may have been written; a sequence refused after an
ambiguous attempt matches both it and the refusal.

## Consumer

One partition in offset order: `FromBeginning` (follows the log start), `FromOffset`,
`FromEnd`, `Fresh` for fresh mode, `MaxWait` for the long poll (5 s) and `StopAtEnd`.
Transport errors and `UNAVAILABLE` are retried across endpoints.

## Conformance

[`sdk/conformance`](../sdk/conformance) holds shared vectors (lost replies, owner hints,
unknown results, refused sequences, retry timeouts, oversized records) and a simulated agent
that decides sequences with the engine's own producer table and measures records as the
engine does. Every SDK must pass all of them.
