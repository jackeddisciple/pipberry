// Package gc plans segment deletion with the slot-filled rule.
package gc

import "github.com/jackeddisciple/pipberry/internal/format"

// SlotsFilled reports whether a segment no record references can never be
// referenced: a commit may name it only at one of its intent slots, so once
// every one of them holds some record, no create can succeed there. It does
// not depend on clocks or on how long a delayed request stays in flight.
// has must answer from the store, never from a listing.
func SlotsFilled(h format.SegmentHeader, has func(format.Intent) bool) bool {
	if len(h.Intents) == 0 {
		return false
	}
	for _, in := range h.Intents {
		if !has(in) {
			return false
		}
	}
	return true
}
