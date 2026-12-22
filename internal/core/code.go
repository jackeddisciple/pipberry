package core

import (
	"cmp"
	"slices"
	"strconv"
)

// Code is the client-visible result of a request (docs/correctness.md). The
// zero value is invalid so an unset result never reads as success.
type Code uint8

const (
	_ Code = iota
	OK
	Committed
	Duplicate
	NotOwner
	UnknownResult
	Unavailable
	OutOfOrderSequence
	UnknownProducer
	InvalidRequest
	TopicNotFound
	OffsetOutOfRange
	// OffsetConflict: another member committed on the same generation first.
	OffsetConflict
)

var codeNames = [...]string{
	OK:                 "OK",
	Committed:          "COMMITTED",
	Duplicate:          "DUPLICATE",
	NotOwner:           "NOT_OWNER",
	UnknownResult:      "UNKNOWN_RESULT",
	Unavailable:        "UNAVAILABLE",
	OutOfOrderSequence: "OUT_OF_ORDER_SEQUENCE",
	UnknownProducer:    "UNKNOWN_PRODUCER",
	InvalidRequest:     "INVALID_REQUEST",
	TopicNotFound:      "TOPIC_NOT_FOUND",
	OffsetOutOfRange:   "OFFSET_OUT_OF_RANGE",
	OffsetConflict:     "OFFSET_CONFLICT",
}

func (c Code) Valid() bool { return c >= OK && c <= OffsetConflict }

func (c Code) String() string {
	if !c.Valid() {
		return "invalid(" + strconv.Itoa(int(c)) + ")"
	}
	return codeNames[c]
}

// Succeeded reports whether the request's effect is known to be durable (or,
// for reads, served).
func (c Code) Succeeded() bool { return c == OK || c == Committed || c == Duplicate }

// SortedKeys returns m's keys in order. Go randomizes map iteration, so the
// core ranges over maps only through these helpers.
func SortedKeys[M ~map[K]V, K cmp.Ordered, V any](m M) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// SortedKeysFunc is SortedKeys for keys without a natural order.
func SortedKeysFunc[M ~map[K]V, K comparable, V any](m M, compare func(a, b K) int) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, compare)
	return keys
}
