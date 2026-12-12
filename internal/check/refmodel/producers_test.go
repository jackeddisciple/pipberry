package refmodel

import "testing"

func TestDedupWindow(t *testing.T) {
	ch := newChain(t, Config{}, nil)
	for seq := range uint64(7) {
		ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, seq, 1}))
	}
	tests := []struct {
		seq  uint64
		want Decision
	}{
		{7, Decision{Verdict: Accept}},
		{6, Decision{Verdict: Duplicate, Original: Batch{Seq: 6, First: 6, Last: 6}}},
		{2, Decision{Verdict: Duplicate, Original: Batch{Seq: 2, First: 2, Last: 2}}},
		{1, Decision{Verdict: DuplicateOutOfWindow}},
		{0, Decision{Verdict: DuplicateOutOfWindow}},
		{9, Decision{Verdict: OutOfOrderSequence}},
	}
	for _, tt := range tests {
		if got := ch.m.CheckProducer(p0, prodA, tt.seq); got != tt.want {
			t.Errorf("seq %d: got %+v, want %+v", tt.seq, got, tt.want)
		}
	}
	if got := ch.m.CheckProducer(p0, prodB, 0); got.Verdict != Accept {
		t.Errorf("new producer at 0: %v", got.Verdict)
	}
	if got := ch.m.CheckProducer(p0, prodB, 3); got.Verdict != UnknownProducer {
		t.Errorf("new producer at 3: %v", got.Verdict)
	}
	if got := ch.m.CheckProducer(p1, prodA, 7); got.Verdict != UnknownProducer {
		t.Errorf("sequences are per partition: %v", got.Verdict)
	}
	if n := len(ch.m.State().Producers[0].Recent); n != DefaultDedupWindow {
		t.Errorf("recent batches kept = %d, want %d", n, DefaultDedupWindow)
	}
}

func TestProducerExpiry(t *testing.T) {
	const expiry = 10_000
	ch := newChain(t, Config{ProducerExpiryMs: expiry}, nil)
	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 0, 1})) // written at 1000

	// A write arriving after the idle limit finds no state, even before any sweep.
	late := ch.appendRec("agent-a", p0, blk{prodA, 1, 1})
	late.CreatedMs = 1000 + expiry
	ch.reject(late, ErrUnknownProducer)

	for ch.ms < 1000+expiry {
		ch.mustApply(ch.appendRec("agent-a", p1, blk{prodB, uint64(ch.ms/1000) - 2, 1}))
	}
	for _, p := range ch.m.State().Producers {
		if p.ID == prodA {
			t.Fatalf("expired producer still in the table: %+v", p)
		}
	}
	if got := ch.m.CheckProducer(p0, prodA, 1); got.Verdict != UnknownProducer {
		t.Fatalf("after expiry: %v", got.Verdict)
	}
	ch.reject(ch.appendRec("agent-a", p0, blk{prodA, 1, 1}), ErrUnknownProducer)
	ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, 0, 1}))
}

func TestCheckProducerAtDecidesAtCommitTime(t *testing.T) {
	const expiry = 10_000
	ch := newChain(t, Config{ProducerExpiryMs: expiry, DedupWindow: 2}, nil)
	for seq := range uint64(3) {
		ch.mustApply(ch.appendRec("agent-a", p0, blk{prodA, seq, 1}))
	}
	last := ch.m.State().Producers[0].LastWriteMs
	for _, tt := range []struct {
		seq  uint64
		at   int64
		want Decision
	}{
		{3, last + expiry - 1, Decision{Verdict: Accept}},
		{2, last + expiry - 1, Decision{Verdict: Duplicate, Original: Batch{Seq: 2, First: 2, Last: 2}}},
		{0, last + expiry - 1, Decision{Verdict: DuplicateOutOfWindow}},
		{5, last + expiry - 1, Decision{Verdict: OutOfOrderSequence}},
		{3, last + expiry, Decision{Verdict: UnknownProducer}},
		{2, last + expiry, Decision{Verdict: UnknownProducer}},
		{0, last + expiry, Decision{Verdict: Accept}},
	} {
		if got := ch.m.CheckProducerAt(p0, prodA, tt.seq, tt.at); got != tt.want {
			t.Errorf("seq %d at last+%d: got %+v, want %+v", tt.seq, tt.at-last, got, tt.want)
		}
	}
	if got, want := ch.m.CheckProducerAt(p0, prodA, 1, last), ch.m.CheckProducer(p0, prodA, 1); got != want {
		t.Errorf("a live producer: CheckProducerAt %+v, CheckProducer %+v", got, want)
	}
}

func TestVerdictString(t *testing.T) {
	for v, want := range map[Verdict]string{
		Accept: "ACCEPT", Duplicate: "DUPLICATE", DuplicateOutOfWindow: "DUPLICATE_OUT_OF_WINDOW",
		OutOfOrderSequence: "OUT_OF_ORDER_SEQUENCE", UnknownProducer: "UNKNOWN_PRODUCER",
	} {
		if v.String() != want {
			t.Errorf("%d.String() = %s", v, v.String())
		}
	}
}

func TestSequenceAtMaxIsNeverAccepted(t *testing.T) {
	e := &producerEntry{lastSeq: ^uint64(0)}
	if got := decide(e, 0); got.Verdict == Accept {
		t.Fatal("sequence wrapped around to 0 was accepted")
	}
}
