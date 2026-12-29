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

A consumer in a group resumes where the group left off:

```go
c := client.Consumer("orders", 0, pipberry.Group("billing", "worker-1"))
for c.Next(ctx) {
	handle(c.Record())
	if err := c.Commit(ctx); errors.Is(err, pipberry.ErrOffsetConflict) {
		return err // another member reads this partition too
	}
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
- One endpoint is enough: agents say who and where the others are, and the client asks again
  every 30 s while in use, so it outlives the agents it was given and finds one that came back at
  another address. It takes no `http` address from an `https` endpoint and no loopback address from
  a remote one, so its token and records are never sent anywhere weaker than where they were going.
  `WithTLS` sets the CAs to trust and the certificate to show, for all of them.
- `NOT_OWNER`, `UNKNOWN_RESULT`, `UNAVAILABLE`, timeouts and transport errors resend the
  identical request with the same sequence, with jittered backoff, until `RetryTimeout`
  (2 minutes). `NOT_OWNER` routes the partition to the owner it names, at the endpoint the client
  was given for that agent or else the one in the answer; without a name the next endpoint is
  tried.
- `COMMITTED` and `DUPLICATE` resolve each record's future with its offset.
- `INVALID_REQUEST` and `TOPIC_NOT_FOUND` fail the batch and the sequence is reused, unless an
  earlier attempt was ambiguous: then the refusal cannot prove the sequence unused, so the
  outcome is `ErrUnknownResult`.
- A token over its [limit](operations/security.md#limits) is no failure. The producer waits for as long as
  the agent says and sends the same bytes to the same agent. If that is past `RetryTimeout` the batch
  fails at once with `ErrOverLimit` and the sequence is reused.
- `OUT_OF_ORDER_SEQUENCE`, `UNKNOWN_PRODUCER` or giving up after `RetryTimeout` breaks that
  partition for this producer. Records still queued for it, and records sent to it later,
  fail with `ErrNotSent`: they never left the producer, so sending them again with a new
  producer cannot duplicate them. Other partitions carry on.
- `Close` flushes. If its context ends first, retries stop: records in flight report
  `ErrUnknownResult`, and those still queued or not yet taken in by any agent report `ErrClosed`.
- `Wait` returns a record's outcome once known, even if its own context has ended.

Errors match `errors.Is` against `ErrUnknownResult`, `ErrNotSent`, `ErrSequence` (refined by
`ErrOutOfOrderSequence` and `ErrUnknownProducer`), `ErrInvalid`, `ErrTopicNotFound`,
`ErrTopicExists`, `ErrConflict`, `ErrUnavailable`, `ErrOverLimit`, `ErrClosed`, `ErrOffsetOutOfRange` and
`ErrOffsetConflict`. Only `ErrUnknownResult` means a write may have happened; a sequence refused after an
ambiguous attempt matches both it and the refusal.

## Consumer

One partition in offset order: `FromBeginning` (follows the log start), `FromOffset`,
`FromEnd`, `Fresh` for fresh mode, `MaxWait` for the long poll (5 s) and `StopAtEnd`.
Transport errors and `UNAVAILABLE` are retried across endpoints. Over the limit of the token a consumer,
like every other call, waits for its turn. It ends with `ErrOverLimit` if that takes longer than one request
may (30 s) or than its context lasts.

Retention may trim records before a consumer gets to them. One that started at the beginning goes
on at the log start; any other ends with `ErrOffsetOutOfRange`. `OnTrimmed(SkipTrimmed)` and
`OnTrimmed(FailTrimmed)` choose either for any consumer, group members included, and `Skipped`
counts the records missed.

## Consumer groups

`Group(name, member)` starts the consumer at the group's [offset](protocols/offsets.md), if it
has one; the other options say where a new group starts. `Commit` puts the group after every
record `Next` has returned, `CommitWith` adds a note. Commit every few seconds rather than per
record: each commit is one object.

- Partitions are not assigned. Members agree on who reads what, by configuration for instance.
- `ErrOffsetConflict` (an `*OffsetConflictError` holding the commit that stands) means another
  member committed since this one last looked, so two of them share the partition. Nothing was
  written. Stop, or call `Commit` again to go on nevertheless.
- A lost reply is retried on any agent and never commits twice. If the context ends first the
  error is `ErrUnknownResult`, and the next `Commit` finds out what happened.
- A crash between handling a record and committing it means the record is read again, so
  handling stays idempotent by offset.

`Client.FetchOffset` and `Client.CommitOffset` do the same without a consumer, for tools and for
consumers that keep their own position.

## Conformance

[`sdk/conformance`](../sdk/conformance) holds shared vectors (lost replies, trimmed logs, owner hints,
unknown results, refused sequences, retry timeouts, used up limits, oversized records) and a simulated agent
that decides sequences with the engine's own producer table and measures records as the
engine does. Every SDK must pass all of them.
