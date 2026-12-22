package sim

import (
	"reflect"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/check/history"
)

// Every batch and every fetch is in the history: acknowledged ones with the
// answer the client got, and those nobody could settle left pending.
func TestHistoriesHoldWhatClientsAskedAndHeard(t *testing.T) {
	pending := 0
	for _, id := range []string{"SC-01", "SC-03", "SC-05", "SC-13"} {
		sc, _ := Lookup(id)
		for seed := range seeds(t, 20) {
			w := NewWorld(sc.Build(seed))
			r := w.Run()
			acks := map[string]map[uint64]int{}
			for _, a := range w.acks {
				if acks[a.Client] == nil {
					acks[a.Client] = map[uint64]int{}
				}
				acks[a.Client][a.Offsets.First] = len(a.Records)
			}
			acked, unsettled, read := 0, 0, 0
			for _, op := range r.History {
				if op.Outcome != history.Pending && (op.Return.Event <= op.Call.Event || op.Return.At < op.Call.At || op.Agent == "") {
					t.Fatalf("%s seed %d: %+v returned before its call", id, seed, op)
				}
				switch {
				case op.Kind == history.Append && op.Outcome == history.OK:
					acked++
					if n, ok := acks[op.Client][op.First]; !op.FirstUnknown && (!ok || n != len(op.Records)) {
						t.Fatalf("%s seed %d: %+v matches no ack", id, seed, op)
					}
				case op.Kind == history.Append:
					unsettled++
				case op.Outcome == history.OK:
					read += len(op.Records)
				}
			}
			if acked != len(w.acks) || unsettled != r.Unknown || read != r.Read {
				t.Fatalf("%s seed %d: %d of %d acks, %d of %d unknown, %d of %d reads", id, seed, acked, len(w.acks), unsettled, r.Unknown, read, r.Read)
			}
			for _, op := range r.History {
				if op.Outcome == history.Pending {
					pending++
				}
			}
			if again := sc.Run(seed); !reflect.DeepEqual(again.History, r.History) {
				t.Fatalf("%s seed %d: one seed, two histories", id, seed)
			}
		}
	}
	if pending == 0 {
		t.Fatal("no run left an operation pending")
	}
}
