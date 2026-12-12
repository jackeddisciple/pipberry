# SDK conformance vectors

Every SDK must give the same results on these vectors. Each file in `vectors/`
describes simulated agents and what they do with each produce request (lose
the reply, answer UNKNOWN_RESULT, NOT_OWNER with a hint, refuse the sequence),
the records the client sends, and what must follow: each record's offset or
error category, every request the agents saw (a retry must resend identical
bytes), and the final log.

The simulated agent in `conformance.go` decides sequences with the engine's
own producer table. The Go runner is `sdk/go/conformance_test.go`:

    go test ./sdk/go -run Conformance

Records of one `send` step go out as one batch: queue them, then flush.
Error categories: `unknown_result`, `sequence`, `invalid`, `topic_not_found`,
`closed`.
