// Package pipberry is the Go client for Pipberry agents.
//
// A Producer batches records per partition and keeps one batch in flight per
// partition. A batch that ends ambiguously (a timeout, UNKNOWN_RESULT,
// UNAVAILABLE or NOT_OWNER) is resent with the same sequence number until the
// agent answers COMMITTED or DUPLICATE, so each record is written once. A
// Consumer reads one partition in order; make processing idempotent by offset.
package pipberry
