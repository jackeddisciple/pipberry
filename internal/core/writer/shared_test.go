package writer

import (
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/packer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const packerNode = "packer"

func sharedConfig() Config {
	cfg := testConfig()
	cfg.Shared = true
	return cfg
}

// share gives the cluster's shared writers a packer.
func (c *cluster) share(cfg packer.Config) {
	c.t.Helper()
	cfg.Agent = "agent-a"
	p, err := packer.New(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.d.Route = func(any) string { return packerNode }
	c.d.Add(packerNode, p, 99)
	c.d.Start(packerNode)
}

// The clock says when a batch is sealed, not its first request, so batches of
// other groups are sealed at the same moment.
func TestSharedWritersSealOnTheSameTicks(t *testing.T) {
	for _, tc := range []struct{ now, after time.Duration }{
		{0, 10 * time.Millisecond}, {time.Millisecond, 9 * time.Millisecond}, {23 * time.Millisecond, 7 * time.Millisecond},
		{30 * time.Millisecond, 10 * time.Millisecond}, {39*time.Millisecond + 999*time.Microsecond, time.Microsecond},
	} {
		s := newStepper(t, sharedConfig())
		s.started()
		s.env.Advance(tc.now)
		if timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})); timer.After != tc.after {
			t.Errorf("at %v a batch stays open for %v, want %v", tc.now, timer.After, tc.after)
		}
	}
}

// offered has a writer seal one batch and returns what it asks of the packer.
func (s *stepper) offered(p Produce) (core.Ask, packer.Offer) {
	s.t.Helper()
	timer := one[core.SetTimer](s.t, s.send(core.Request{From: core.ClientRef(p.Seq) + 1, Body: p}))
	ask := one[core.Ask](s.t, s.send(core.TimerFired{ID: timer.ID}))
	return ask, ask.Body.(packer.Offer)
}

// stored is an answer for o, whose blocks follow those of another group.
func stored(t *testing.T, o packer.Offer, slots ...format.Intent) (packer.Stored, []byte) {
	t.Helper()
	w, err := format.NewSegmentWriter(format.SegmentHeader{WriterEpoch: 5, CreatedMs: 9, WriterAgent: "agent-a", Intents: slots})
	if err != nil {
		t.Fatal(err)
	}
	front := w.Size()
	if _, err := w.Append(&format.Block{Topic: "clicks", Producer: prodB, Records: records(3, "x")}); err != nil {
		t.Fatal(err)
	}
	at, err := w.AppendEncoded(o.Raw, o.Index)
	if err != nil {
		t.Fatal(err)
	}
	body, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return packer.Stored{Outcome: store.OK, Key: format.SegmentKey(9, "agent-a", 5, format.NewULID(9, [10]byte{1})), Header: body[:front], At: at}, body
}

func TestASharedFlushCommitsWhereThePackerPutIt(t *testing.T) {
	s := newStepper(t, sharedConfig())
	s.started()
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 2)}))
	s.send(core.Request{From: 2, Body: produce(prodB, 0, 3)})
	effects := s.send(core.TimerFired{ID: timer.ID})
	ask := one[core.Ask](t, effects)
	if puts := all[core.StorePut](effects); len(puts) != 0 {
		t.Fatalf("a shared writer put %s itself", puts[0].Key)
	}
	o := ask.Body.(packer.Offer)
	if o.Intent != (format.Intent{CG: "orders.g0", Gen: 2}) || o.Epoch != 1 || len(o.Index) != 2 {
		t.Fatalf("offered %+v", o)
	}

	answer, body := stored(t, o, format.Intent{CG: "clicks.g0", Gen: 7}, o.Intent)
	put := one[core.StorePut](t, s.send(core.Answer{ID: ask.ID, Body: answer}))
	c := decoded(t, put)
	if c.Gen != 2 || c.Format != format.CommitFormat || len(c.Entries) != 1 {
		t.Fatalf("commit %+v", c)
	}
	b := bucket{answer.Key: body}
	for i, want := range []Produce{produce(prodA, 0, 2), produce(prodB, 0, 3)} {
		ref := c.Entries[0].Blocks[i]
		if ref.Segment != answer.Key {
			t.Fatalf("block %d is in %s", i, ref.Segment)
		}
		if err := sameRecords(b, ref, want.Records); err != nil {
			t.Fatalf("block %d: %v", i, err)
		}
	}
	if got := replies(s.send(core.StoreResult{ID: put.ID, Outcome: store.OK})); got[1].Code != core.Committed || got[2].Offsets != (format.OffsetRange{First: 2, Last: 4}) {
		t.Fatalf("acks %+v", got)
	}
}

// The next batch is offered while a commit is in flight, for the slot after.
func TestASharedBatchIsOfferedAheadOfTheCommit(t *testing.T) {
	s := newStepper(t, sharedConfig())
	s.started()
	ask, o := s.offered(produce(prodA, 0, 1))
	answer, _ := stored(t, o, o.Intent)
	first := one[core.StorePut](t, s.send(core.Answer{ID: ask.ID, Body: answer}))

	ask, o = s.offered(produce(prodA, 1, 1))
	if o.Intent.Gen != 3 {
		t.Fatalf("offered for slot %d", o.Intent.Gen)
	}
	answer, _ = stored(t, o, o.Intent)
	if got := s.send(core.Answer{ID: ask.ID, Body: answer}); len(got) != 0 {
		t.Fatalf("a second commit while one is in flight: %#v", got)
	}
	second := one[core.StorePut](t, s.send(core.StoreResult{ID: first.ID, Outcome: store.OK}))
	if c := decoded(t, second); c.Gen != 3 || c.Prev.SHA256 != format.SumSHA256(first.Body) {
		t.Fatalf("second commit %+v", c)
	}
}

func TestSmallBatchesGoInlineAndLargeOnesAreShared(t *testing.T) {
	cfg := sharedConfig()
	cfg.InlineBytes = encoded(produce(prodA, 0, 1))
	s := newStepper(t, cfg)
	s.started()
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	put := one[core.StorePut](t, s.send(core.TimerFired{ID: timer.ID}))
	if c := decoded(t, put); c.Format != format.InlineCommitFormat {
		t.Fatalf("commit %+v", c)
	}
	s.send(core.StoreResult{ID: put.ID, Outcome: store.OK})
	if _, o := s.offered(produce(prodA, 1, 5)); o.Intent.Gen != 3 {
		t.Fatalf("offered %+v", o)
	}
}

// A packer that lost track of a slot must not get its segment committed:
// the collector could take it.
func TestASegmentThatDoesNotListTheSlotIsNeverCommitted(t *testing.T) {
	for name, slot := range map[string]format.Intent{"another slot": {CG: "orders.g0", Gen: 3}, "another group": {CG: "orders.g1", Gen: 2}} {
		s := newStepper(t, sharedConfig())
		s.started()
		ask, o := s.offered(produce(prodA, 0, 1))
		answer, _ := stored(t, o, slot)
		effects := s.send(core.Answer{ID: ask.ID, Body: answer})
		if a := one[core.Alert](t, effects); a.Code != core.AlertImpossible || !strings.Contains(a.Reason, "not orders.g0 at 2") {
			t.Errorf("%s: %+v", name, a)
		}
		if puts := all[core.StorePut](effects); len(puts) != 0 || replies(effects)[1].Code != core.Unavailable {
			t.Errorf("%s: put %v, answered %+v", name, puts, replies(effects))
		}
	}
}

func TestWhatThePackerCouldNotStore(t *testing.T) {
	for _, tc := range []struct {
		outcome store.Outcome
		alert   core.AlertCode
		phase   string
	}{
		{store.Fatal, core.AlertStoreRefused, "halted"}, {store.Exhausted, core.AlertBudget, "halted"}, {store.PreconditionFailed, core.AlertStoreRefused, "halted"},
		{store.Ambiguous, "", "serving"}, {store.Throttled, "", "serving"},
	} {
		s := newStepper(t, sharedConfig())
		s.started()
		ask, _ := s.offered(produce(prodA, 0, 1))
		effects := s.send(core.Answer{ID: ask.ID, Body: packer.Stored{Outcome: tc.outcome}})
		if r := replies(effects)[1]; r.Code != core.Unavailable {
			t.Errorf("%v: answered %+v", tc.outcome, r)
		}
		var alert core.AlertCode
		for _, a := range all[core.Alert](effects) {
			alert = a.Code
		}
		if ph, _ := s.w.Phase(); ph != tc.phase || alert != tc.alert {
			t.Errorf("%v: %s with alert %q", tc.outcome, ph, alert)
		}
		if tc.phase == "serving" {
			if _, o := s.offered(produce(prodA, 0, 1)); o.Intent.Gen != 2 {
				t.Errorf("%v: the next batch is for slot %d", tc.outcome, o.Intent.Gen)
			}
		}
	}
}

func TestAnAnswerAfterTheDeadlineChangesNothing(t *testing.T) {
	s := newStepper(t, sharedConfig())
	s.started()
	timer := one[core.SetTimer](t, s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)}))
	effects := s.send(core.TimerFired{ID: timer.ID})
	ask, deadline := one[core.Ask](t, effects), one[core.SetTimer](t, effects)
	if deadline.After != DefaultCommitDeadline {
		t.Fatalf("deadline after %v", deadline.After)
	}
	if r := replies(s.send(core.TimerFired{ID: deadline.ID}))[1]; r.Code != core.Unavailable || r.Reason != "segment for slot 2 not stored within 1m0s" {
		t.Fatalf("answered %+v", r)
	}
	before := s.w.State()
	answer, _ := stored(t, ask.Body.(packer.Offer), ask.Body.(packer.Offer).Intent)
	if got := s.send(core.Answer{ID: ask.ID, Body: answer}); len(got) != 0 {
		t.Fatalf("a late answer did %#v", got)
	}
	if got := s.send(core.Answer{ID: ask.ID, Body: answer}); len(got) != 0 {
		t.Fatalf("a second one did %#v", got)
	}
	if diff := cmp.Diff(stateOf(before), stateOf(s.w.State())); diff != "" {
		t.Fatal(diff)
	}
}

// Groups that seal on one tick share an upload, and each has a chain of its own
// that the reference model accepts.
func TestGroupsThatSealTogetherShareUploads(t *testing.T) {
	c := newCluster(t, 4)
	c.share(packer.Config{})
	groups := []string{"orders.g0", "orders.g1", "orders.g2", "orders.g3"}
	for i, g := range groups {
		cfg := sharedConfig()
		cfg.CG, cfg.Partitions = g, []format.PartitionRef{{Topic: "orders", Partition: uint32(i)}}
		c.add(g, cfg, nil)
	}
	c.d.Settle()
	const rounds = 5
	for seq := range uint64(rounds) {
		for i, g := range groups {
			p := produce(prodA, seq, 2)
			p.Partition = uint32(i)
			c.d.Call(g, p)
			c.d.Advance(time.Millisecond)
		}
		// The next round begins on a tick too.
		c.d.Advance(46 * time.Millisecond)
	}
	b, segments := c.bucket(), 0
	for key, raw := range b {
		if !strings.HasPrefix(key, "seg/") {
			continue
		}
		segments++
		if h, _, err := format.DecodeSegmentHeader(raw); err != nil || len(h.Intents) != len(groups) {
			t.Errorf("%s: %v, for %v", key, err, h.Intents)
		}
	}
	if segments != rounds {
		t.Errorf("%d segments for %d rounds of %d groups", segments, rounds, len(groups))
	}
	for i, g := range groups {
		st, _, err := b.Replay(g, testConfig().Producers)
		if err != nil || st.Partitions[0].NextOffset != 2*rounds || st.Partitions[0].Partition != uint32(i) {
			t.Errorf("%s: %v, %+v", g, err, st.Partitions)
		}
	}
}
