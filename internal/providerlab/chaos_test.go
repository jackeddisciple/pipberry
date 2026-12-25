package providerlab

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestEveryKindOfDamageToTheLogIsSeen(t *testing.T) {
	t.Parallel()
	good := func() *history {
		h := newHistory()
		for i, v := range []string{"a", "b", "c"} {
			h.sending(0, v)
			h.acked(0, uint64(i), v)
			h.followed(0, uint64(i), v)
			h.stored(0, uint64(i), v)
		}
		// Sent, and nobody knows what became of it: both fates are fine.
		h.sending(0, "d")
		h.sending(0, "e")
		h.stored(0, 3, "d")
		return h
	}
	if p := good().problems(); len(p) > 0 {
		t.Fatalf("a sound log: %q", p)
	}
	for want, damage := range map[string]func(*history){
		`offset 2: "c" was acknowledged, and it holds nothing`: func(h *history) { h.log[0] = h.log[0][:2]; delete(h.tail, place{0, 2}) },
		`offset 1: "b" was acknowledged, and it holds "x"`:     func(h *history) { h.log[0][1] = "x" },
		`"b" was read while things broke, and it holds "x"`:    func(h *history) { h.log[0][1] = "x"; clear(h.acks) },
		`partition 0 holds "a" at 0 and at 4`:                  func(h *history) { h.stored(0, 4, "a") },
		`holds "z", which nobody sent there`:                   func(h *history) { h.stored(0, 4, "z") },
		`partition 0 goes from offset 4 to 5`:                  func(h *history) { h.stored(0, 5, "e") },
		`offset 1 was acknowledged for "b" and for "e"`:        func(h *history) { h.acked(0, 1, "e") },
	} {
		h := good()
		damage(h)
		if p := h.problems(); !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, want) }) {
			t.Errorf("want %q in %q", want, p)
		}
	}
}

func chaos(t *testing.T, tgt Target, lasts time.Duration) Result {
	t.Helper()
	tgt.Verifier = audittest.Program(t)
	return runOn(t, tgt, Params{Trials: 1, Writers: 6, EndToEnd: lasts, Seed: 1}, "PL-15")["PL-15"]
}

func TestTheLogSurvivesChaos(t *testing.T) {
	t.Parallel()
	r := chaos(t, Simulated(memory.S3Strong, 1), 12*time.Second)
	t.Logf("%s %v used %v of %v, %dms", r.Status, r.Counts, r.Used, r.Projected, r.TookMs)
	if r.Status != Pass || r.Trials < 3 || r.Counts["acknowledged"] == 0 || r.Counts["verified_commits"] == 0 {
		t.Fatalf("%+v", r)
	}
	if r.Used.Put > r.Projected.Put || r.Used.Get > r.Projected.Get || r.Used.List > r.Projected.List {
		t.Errorf("used %v, projected at most %v", r.Used, r.Projected)
	}
}

// What runs on MinIO used. Reads grow faster than time does, because each
// restarted agent reads its groups' chains from the start.
func TestALongChaosRunProjectsItsReplays(t *testing.T) {
	for lasts, gets := range map[time.Duration]uint64{time.Minute: 3963, 150 * time.Second: 11161, 10 * time.Minute: 86645} {
		if p := endToEnd.Project(Params{EndToEnd: lasts}); p.Get < gets*5/4 || p.Get > gets*3 {
			t.Errorf("%v of chaos took %d reads, projected %d", lasts, gets, p.Get)
		}
	}
}

// forgetful says yes to some commits and does not keep them.
type forgetful struct {
	Client
	n *atomic.Int64
	// chain is one with a third commit.
	chain *atomic.Pointer[string]
}

func (f *forgetful) Put(ctx context.Context, req store.PutRequest) store.Result {
	if strings.Contains(req.Key, "/log/") && f.n.Add(1)%20 == 0 {
		return store.Result{Outcome: store.OK, Status: 200, ETag: `"gone"`}
	}
	r := f.Client.Put(ctx, req)
	if chain, third := strings.CutSuffix(req.Key, "/log/00000000000000000003.json"); third && r.Outcome == store.OK {
		f.chain.CompareAndSwap(nil, &chain)
	}
	return r
}

func TestAStoreThatForgetsCommitsFailsTheChaosRun(t *testing.T) {
	t.Parallel()
	tgt := Simulated(memory.S3Strong, 1)
	open, verify, n, chain := tgt.Open, tgt.Audit, &atomic.Int64{}, &atomic.Pointer[string]{}
	tgt.Open = func(ctx context.Context, c ClientConfig) (Client, error) {
		s, err := open(ctx, c)
		return &forgetful{Client: s, n: n, chain: chain}, err
	}
	// Clients notice whichever commit is gone. A verifier cannot if it was the
	// last of its chain or lies below a checkpoint, as if it had been pruned. So
	// one more goes that others follow, and the checkpoints of its chain with it.
	tgt.Audit = func(ctx context.Context, program, prefix string) (*audit.Report, error) {
		s, err := open(ctx, ClientConfig{Prefix: prefix})
		if err != nil {
			return nil, err
		}
		gone := []string{*chain.Load() + "/log/00000000000000000002.json"}
		for _, o := range s.List(ctx, store.ListRequest{Prefix: *chain.Load() + "/ckpt/", Max: 1000}).Objects {
			gone = append(gone, o.Key)
		}
		for _, key := range gone {
			if r := s.Delete(ctx, key); r.Outcome != store.OK {
				t.Errorf("delete %s: %v", key, r)
			}
		}
		return verify(ctx, program, prefix)
	}
	// Building the verifier may take longer than the run.
	tgt.Verifier = audittest.Program(t)
	suites, err := Select([]string{"PL-15"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	r := Run(ctx, tgt, Params{Trials: 1, Writers: 6, EndToEnd: 6 * time.Second, Seed: 1}, suites[0], "lab")
	t.Logf("%s %q %v", r.Status, r.Messages, r.Counts)
	if seen := r.Counts["verifier_errors"]; r.Status != Fail || seen == 0 || r.Violations <= seen {
		t.Fatalf("a store that forgets commits: %+v", r)
	}
}

func TestChaosNeedsAVerifier(t *testing.T) {
	t.Parallel()
	r := runOn(t, Simulated(memory.S3Strong, 1), Params{Trials: 1, Writers: 2, EndToEnd: time.Second}, "PL-15")["PL-15"]
	if r.Status != Skipped || !strings.Contains(r.Messages[0], "no verifier") {
		t.Fatalf("%+v", r)
	}
}
