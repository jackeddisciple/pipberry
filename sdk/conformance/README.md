# SDK conformance vectors

Every SDK must give the same results on these vectors. Each file in `vectors/`
describes simulated agents and what they do with each produce request (lose
the reply, answer UNKNOWN_RESULT, NOT_OWNER with a hint and maybe an endpoint,
refuse the sequence), which of them the client is not told about (`undialled`),
the records the client sends, and what must follow: each record's offset or
error category, every request the agents saw (a retry must resend identical
bytes), and the final log.

The simulated agent in `conformance.go` decides sequences with the engine's
own producer table. The Go runner is `sdk/go/conformance_test.go`:

    go test ./sdk/go -run Conformance

Records of one `send` step go out as one batch: queue them, then flush.
Error categories: `unknown_result`, `not_sent`, `out_of_order_sequence`,
`unknown_producer`, `invalid`, `topic_not_found`, `closed`. Only `unknown_result` means the record may have been
written; `not_sent` is a record that never left the client because its partition
broke first. Records are measured as the engine measures them: 16 bytes plus key
and value, plus 4 bytes, key and value per header.
