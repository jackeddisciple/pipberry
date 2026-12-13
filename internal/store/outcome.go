package store

import "strconv"

// Outcome is the closed set of results a store operation can have. The zero
// value is invalid so an unset outcome is never mistaken for success.
type Outcome uint8

const (
	_ Outcome = iota
	// OK: the operation was applied, or the object was found.
	OK
	// PreconditionFailed: 412, the condition was false and nothing changed.
	PreconditionFailed
	// Conflict: 409, a concurrent conflicting operation. Never proves a write failed.
	Conflict
	// NotFound: 404 on a read, or If-Match against an absent key.
	NotFound
	// Throttled: 429 or SlowDown. The write may or may not have landed.
	Throttled
	// Transient: a retryable error response (5xx, bad digest, request timeout).
	Transient
	// Ambiguous: no complete response at all (timeout, reset, cancel, lost reply).
	Ambiguous
	// Fatal: a configuration or programming error (403, 400, 501, missing bucket).
	Fatal
	// Exhausted: the request budget refused it before it was sent. It
	// proves nothing about earlier attempts of the same write.
	Exhausted
)

var outcomeNames = [...]string{
	OK:                 "ok",
	PreconditionFailed: "precondition_failed",
	Conflict:           "conflict",
	NotFound:           "not_found",
	Throttled:          "throttled",
	Transient:          "transient",
	Ambiguous:          "ambiguous",
	Fatal:              "fatal",
	Exhausted:          "budget_exhausted",
}

func (o Outcome) Valid() bool { return o >= OK && o <= Exhausted }

func (o Outcome) String() string {
	if !o.Valid() {
		return "invalid(" + strconv.Itoa(int(o)) + ")"
	}
	return outcomeNames[o]
}

// Retryable outcomes decide nothing: retry the identical request, or read back.
func (o Outcome) Retryable() bool {
	switch o {
	case Conflict, Throttled, Transient, Ambiguous:
		return true
	default:
		return false
	}
}

// WriteEffect is what an outcome proves about a Put or Delete.
type WriteEffect uint8

const (
	// MaybeApplied is the zero value: assume nothing.
	MaybeApplied WriteEffect = iota
	Applied
	NotApplied
)

func (e WriteEffect) String() string {
	switch e {
	case Applied:
		return "applied"
	case NotApplied:
		return "not_applied"
	default:
		return "maybe_applied"
	}
}

func (o Outcome) WriteEffect() WriteEffect {
	switch o {
	case OK:
		return Applied
	case PreconditionFailed, NotFound, Fatal, Exhausted:
		return NotApplied
	default:
		return MaybeApplied
	}
}
