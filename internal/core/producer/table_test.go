package producer

import (
	"math"
	"testing"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/format"
)

var (
	p0  = format.PartitionRef{Topic: "orders", Partition: 0}
	p1  = format.PartitionRef{Topic: "orders", Partition: 1}
	idA = format.UUID{0x01, 0x92, 15: 0xa}
	idB = format.UUID{0x01, 0x92, 15: 0xb}
	kA  = Key{Part: p0, ID: idA}
)

func TestDecideCoversEveryRow(t *testing.T) {
	recent := []Batch{{Seq: 3, First: 30, Last: 39}, {Seq: 4, First: 40, Last: 49}}
	e := &Entry{LastSeq: 4, Recent: recent}
	for _, tc := range []struct {
		name string
		e    *Entry
		seq  uint64
		want Decision
	}{
		{"new producer at 0", nil, 0, Decision{Verdict: Accept}},
		{"new producer not at 0", nil, 1, Decision{Verdict: UnknownProducer}},
		{"next", e, 5, Decision{Verdict: Accept}},
		{"last batch again", e, 4, Decision{Verdict: Duplicate, Original: recent[1]}},
		{"older in window", e, 3, Decision{Verdict: Duplicate, Original: recent[0]}},
		{"older than window", e, 2, Decision{Verdict: DuplicateOutOfWindow}},
		{"gap", e, 6, Decision{Verdict: OutOfOrderSequence}},
		{"sequence space exhausted", &Entry{LastSeq: math.MaxUint64}, 0, Decision{Verdict: DuplicateOutOfWindow}},
	} {
		if got := Decide(tc.e, tc.seq); got != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func commit(t *testing.T, tb *Table, k Key, b Batch, nowMs int64) {
	t.Helper()
	s := tb.Stage(nowMs)
	if d := s.Commit(k, b); d.Verdict != Accept {
		t.Fatalf("commit %+v: %v", b, d.Verdict)
	}
	tb.Merge(s)
}

func TestWindowKeepsTheLastFiveBatches(t *testing.T) {
	tb := NewTable(Config{})
	for seq := range uint64(8) {
		commit(t, tb, kA, Batch{Seq: seq, First: seq * 10, Last: seq*10 + 9}, 1)
	}
	for seq := range uint64(8) {
		d := tb.Decide(kA, seq, 1)
		if seq >= 3 && (d.Verdict != Duplicate || d.Original.First != seq*10) {
			t.Errorf("seq %d: %+v", seq, d)
		}
		if seq < 3 && d.Verdict != DuplicateOutOfWindow {
			t.Errorf("seq %d: %+v", seq, d)
		}
	}
	if got := tb.Snapshot()[0].Recent; len(got) != DefaultWindow {
		t.Fatalf("window holds %d batches", len(got))
	}
}

func TestExpiryIsMeasuredInCommitTime(t *testing.T) {
	tb := NewTable(Config{ExpiryMs: 100})
	commit(t, tb, kA, Batch{Seq: 0, First: 0, Last: 0}, 1000)
	if tb.Lookup(kA, 1099) == nil {
		t.Fatal("expired early")
	}
	if tb.Lookup(kA, 1100) != nil || tb.Decide(kA, 1, 1100).Verdict != UnknownProducer {
		t.Fatal("still live at the expiry")
	}
	if tb.Decide(kA, 0, 1100).Verdict != Accept {
		t.Fatal("an expired producer must be able to start over at 0")
	}
	tb.Expire(1099)
	if tb.Len() != 1 {
		t.Fatal("expire dropped a live key")
	}
	tb.Expire(1100)
	if tb.Len() != 0 {
		t.Fatal("expire kept an idle key")
	}
}

func TestStageIsIsolatedUntilMerged(t *testing.T) {
	tb := NewTable(Config{})
	commit(t, tb, kA, Batch{Seq: 0, First: 0, Last: 4}, 1)
	before := tb.Snapshot()
	s := tb.Stage(2)
	if d := s.Commit(kA, Batch{Seq: 1, First: 5, Last: 5}); d.Verdict != Accept {
		t.Fatal(d.Verdict)
	}
	if d := s.Commit(kA, Batch{Seq: 2, First: 6, Last: 6}); d.Verdict != Accept {
		t.Fatalf("a stage must see its own batches: %v", d.Verdict)
	}
	if d := s.Commit(kA, Batch{Seq: 1, First: 7, Last: 7}); d.Verdict != Duplicate || d.Original.First != 5 {
		t.Fatalf("staged duplicate: %+v", d)
	}
	if d := s.Commit(Key{Part: p1, ID: idB}, Batch{Seq: 3}); d.Verdict != UnknownProducer {
		t.Fatal(d.Verdict)
	}
	if diff := cmp.Diff(before, tb.Snapshot()); diff != "" {
		t.Fatalf("stage leaked into the table:\n%s", diff)
	}
	clone := tb.Clone()
	tb.Merge(s)
	if got := tb.Lookup(kA, 2); got.LastSeq != 2 || got.LastWriteMs != 2 || len(got.Recent) != 3 {
		t.Fatalf("after merge %+v", got)
	}
	if diff := cmp.Diff(before, clone.Snapshot()); diff != "" {
		t.Fatalf("merge changed a clone:\n%s", diff)
	}
}

func TestSnapshotIsSortedAndDeep(t *testing.T) {
	tb := NewTable(Config{})
	commit(t, tb, Key{Part: p1, ID: idA}, Batch{Seq: 0}, 1)
	commit(t, tb, Key{Part: p0, ID: idB}, Batch{Seq: 0}, 1)
	commit(t, tb, Key{Part: p0, ID: idA}, Batch{Seq: 0}, 1)
	snap := tb.Snapshot()
	want := []Key{{p0, idA}, {p0, idB}, {p1, idA}}
	for i, s := range snap {
		if s.Key != want[i] {
			t.Fatalf("snapshot order %v", snap)
		}
	}
	snap[0].Recent[0].First = 99
	if tb.Snapshot()[0].Recent[0].First == 99 {
		t.Fatal("snapshot aliases the table")
	}
}

// TestTableMatchesAShadowLedger checks the table against the full history
// of committed batches, which needs no window logic at all.
func TestTableMatchesAShadowLedger(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		tb := NewTable(Config{Window: rapid.IntRange(1, 6).Draw(t, "window")})
		window := tb.Config().Window
		keys := []Key{kA, {Part: p0, ID: idB}, {Part: p1, ID: idA}}
		ledger := map[Key][]Batch{}
		offset := uint64(0)
		for range rapid.IntRange(1, 60).Draw(t, "steps") {
			k := rapid.SampledFrom(keys).Draw(t, "key")
			n := uint64(len(ledger[k]))
			seq := rapid.OneOf(rapid.Just(n), rapid.Uint64Range(0, n+3)).Draw(t, "seq")
			var want Decision
			switch {
			case seq == n:
				want.Verdict = Accept
			case n == 0:
				want.Verdict = UnknownProducer
			case seq > n:
				want.Verdict = OutOfOrderSequence
			case seq+uint64(window) >= n:
				want = Decision{Verdict: Duplicate, Original: ledger[k][seq]}
			default:
				want.Verdict = DuplicateOutOfWindow
			}
			if got := tb.Decide(k, seq, 1); got != want {
				t.Fatalf("key %v seq %d after %d batches: got %+v, want %+v", k, seq, n, got, want)
			}
			if want.Verdict == Accept {
				b := Batch{Seq: seq, First: offset, Last: offset}
				offset++
				s := tb.Stage(1)
				s.Commit(k, b)
				tb.Merge(s)
				ledger[k] = append(ledger[k], b)
			}
		}
	})
}

func TestRestoreRebuildsASnapshot(t *testing.T) {
	tab := NewTable(Config{Window: 2})
	s := tab.Stage(100)
	k1 := Key{Part: format.PartitionRef{Topic: "orders"}, ID: format.UUID{1}}
	k2 := Key{Part: format.PartitionRef{Topic: "orders", Partition: 1}, ID: format.UUID{1}}
	for seq := range uint64(3) {
		s.Commit(k1, Batch{Seq: seq, First: seq * 2, Last: seq*2 + 1})
	}
	s.Commit(k2, Batch{Seq: 0, First: 0, Last: 0})
	tab.Merge(s)
	back, err := Restore(Config{Window: 2}, tab.Snapshot(), 100)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(back.Snapshot(), tab.Snapshot()); diff != "" {
		t.Fatalf("restored:\n%s", diff)
	}
	if d := back.Decide(k1, 1, 100); d.Verdict != Duplicate || d.Original.First != 2 {
		t.Fatalf("restored table decides %+v", d)
	}
	snap := tab.Snapshot()
	if _, err := Restore(Config{Window: 1}, snap, 100); err == nil {
		t.Fatal("a window smaller than the snapshot's must be refused")
	}
	if _, err := Restore(Config{Window: 2, ExpiryMs: 10}, snap, 200); err == nil {
		t.Fatal("expired state must be refused")
	}
	if _, err := Restore(Config{Window: 2}, []State{snap[1], snap[0]}, 100); err == nil {
		t.Fatal("keys out of order must be refused")
	}
	bad := snap[0]
	bad.LastSeq = 7
	if _, err := Restore(Config{Window: 2}, []State{bad}, 100); err == nil {
		t.Fatal("a last sequence that is not the last batch must be refused")
	}
}
