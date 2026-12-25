package writer

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// checkCheckpoints is INV-12 over a bucket: every checkpoint describes the
// state the chain has at its generation, lists exactly the appends after
// its manifest's start, naming inline data only, and links only to a stored
// checkpoint. It returns the generations checked.
func checkCheckpoints(t testing.TB, b bucket) []uint64 {
	t.Helper()
	raws := map[uint64][]byte{}
	for key, raw := range b {
		if !strings.HasPrefix(key, "cg/orders.g0/ckpt/") {
			continue
		}
		_, gen, err := format.ParseCheckpointKey(key)
		if err != nil {
			t.Fatal(err)
		}
		raws[gen] = raw
	}
	st := chain.New(producer.Config{})
	var recs []*format.Commit
	var gens []uint64
	for gen := uint64(1); len(gens) < len(raws); gen++ {
		body, ok := b[format.LogKey("orders.g0", gen)]
		if !ok {
			t.Fatalf("checkpoints past the head: %d of %d checked", len(gens), len(raws))
		}
		c, err := st.ApplyBytes(body)
		if err != nil {
			t.Fatal(err)
		}
		recs = append(recs, c)
		raw, ok := raws[gen]
		if !ok {
			continue
		}
		gens = append(gens, gen)
		ck, err := format.DecodeCheckpoint(raw)
		if err != nil {
			t.Fatalf("checkpoint %d: %v", gen, err)
		}
		got, err := chain.FromCheckpoint(ck, producer.Config{})
		if err != nil {
			t.Fatalf("checkpoint %d: %v", gen, err)
		}
		if diff := cmp.Diff(coretest.ModelState(st), coretest.ModelState(got)); diff != "" {
			t.Fatalf("INV-12: checkpoint %d differs from the chain (-chain +checkpoint):\n%s", gen, diff)
		}
		var want []format.ManifestCommit
		for _, r := range recs {
			if r.Kind == format.KindAppend && r.Gen > ck.Manifest.From {
				want = append(want, format.ManifestCommit{Gen: r.Gen, CreatedMs: r.CreatedMs, Entries: format.NamedEntries(r.Entries)})
			}
		}
		if diff := cmp.Diff(want, ck.Manifest.Commits); diff != "" {
			t.Fatalf("checkpoint %d manifest from %d (-chain +manifest):\n%s", gen, ck.Manifest.From, diff)
		}
		if p := ck.Prev; p != nil {
			if prev, ok := raws[p.Gen]; !ok || format.SumSHA256(prev) != p.SHA256 {
				t.Fatalf("checkpoint %d links to %d, which is not stored with that hash", gen, p.Gen)
			}
		}
	}
	return gens
}

func ckConfig(every uint64) Config {
	cfg := testConfig()
	cfg.CheckpointEvery = every
	return cfg
}

func TestTheOwnerCheckpointsEveryNCommits(t *testing.T) {
	c := newCluster(t, 71)
	c.add("a", ckConfig(5), nil)
	for seq := range uint64(23) {
		c.produce("a", produce(prodA, seq, 1+int(seq%3)))
	}
	c.d.RunUntilIdle(time.Minute)
	gens := checkCheckpoints(t, c.bucket())
	if !slices.Equal(gens, []uint64{5, 10, 15, 20}) {
		t.Fatalf("checkpoints at %v", gens)
	}
	for _, gen := range gens[1:] {
		ck, _ := format.DecodeCheckpoint(c.bucket()[format.CheckpointKey("orders.g0", gen)])
		if ck.Prev == nil || ck.Prev.Gen != gen-5 || ck.Manifest.From != gen-5 || len(ck.Manifest.Commits) != 5 {
			t.Fatalf("checkpoint %d: prev %+v, manifest from %d with %d", gen, ck.Prev, ck.Manifest.From, len(ck.Manifest.Commits))
		}
	}
	if st := c.call("a", Describe{}).(Status); st.Checkpoint != 20 {
		t.Fatalf("status %+v", st)
	}

	// A restart recovers from checkpoint 20, takes over at 25, which is
	// five past it, and carries on the chain of checkpoints.
	n := c.recoverWriter("b", ckConfig(5))
	c.d.RunUntilIdle(time.Minute)
	wantPhase(t, n, "serving")
	if st := c.call("b", Describe{}).(Status); st.Checkpoint != 25 || st.Head != 25 {
		t.Fatalf("status %+v", st)
	}
	for seq := range uint64(5) {
		c.produce("b", produce(prodB, seq, 1))
	}
	c.d.RunUntilIdle(time.Minute)
	if gens := checkCheckpoints(t, c.bucket()); !slices.Equal(gens, []uint64{5, 10, 15, 20, 25, 30}) {
		t.Fatalf("checkpoints at %v", gens)
	}
	ck, _ := format.DecodeCheckpoint(c.bucket()[format.CheckpointKey("orders.g0", 25)])
	if ck.Prev == nil || ck.Prev.Gen != 20 || ck.Epoch != 2 {
		t.Fatalf("checkpoint 25 %+v", ck)
	}
}

// A checkpoint names every append since the last one, so a group with many of
// them does not wait for the thousandth commit.
func TestTheOwnerCheckpointsEveryNBlocks(t *testing.T) {
	cfg := ckConfig(1000)
	cfg.CheckpointBlocks = 4
	c := newCluster(t, 78)
	c.add("a", cfg, nil)
	for seq := range uint64(11) {
		c.produce("a", produce(prodA, seq, 3))
	}
	c.d.RunUntilIdle(time.Minute)
	if gens := checkCheckpoints(t, c.bucket()); !slices.Equal(gens, []uint64{5, 9}) {
		t.Fatalf("checkpoints at %v", gens)
	}

	// Three are past the last one. The next owner counts on from there.
	c.recoverWriter("b", cfg)
	c.d.RunUntilIdle(time.Minute)
	c.produce("b", produce(prodB, 0, 1))
	c.d.RunUntilIdle(time.Minute)
	if gens := checkCheckpoints(t, c.bucket()); !slices.Equal(gens, []uint64{5, 9, 14}) {
		t.Fatalf("checkpoints at %v", gens)
	}

	// One that is refused waits for as many again.
	c = newCluster(t, 79)
	c.add("a", cfg, nil)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/ckpt/", Fault: memory.Fault{Reject: store.Fatal}})
	for seq := range uint64(11) {
		c.produce("a", produce(prodA, seq, 1))
	}
	if codes := alertCodes(c.d.Alerts()); len(codes) != 2 {
		t.Fatalf("one alert for each of two refused checkpoints: %v", codes)
	}
}

func TestCheckpointsOnAnIntervalOnlyAfterNewCommits(t *testing.T) {
	c := newCluster(t, 72)
	cfg := testConfig()
	cfg.CheckpointInterval = time.Minute
	c.add("a", cfg, nil)
	for seq := range uint64(3) {
		c.produce("a", produce(prodA, seq, 1))
	}
	c.d.Advance(59 * time.Second)
	if gens := checkCheckpoints(t, c.bucket()); len(gens) != 0 {
		t.Fatalf("checkpoints at %v before the interval", gens)
	}
	c.d.Advance(2 * time.Second)
	if gens := checkCheckpoints(t, c.bucket()); !slices.Equal(gens, []uint64{4}) {
		t.Fatalf("checkpoints at %v", gens)
	}
	if !c.d.RunUntilIdle(time.Hour) {
		t.Fatal("an idle owner keeps a checkpoint timer")
	}
	c.produce("a", produce(prodA, 3, 1))
	c.d.Advance(time.Minute)
	if gens := checkCheckpoints(t, c.bucket()); !slices.Equal(gens, []uint64{4, 5}) {
		t.Fatalf("checkpoints at %v", gens)
	}
}

func TestCheckpointFaultsNeverHoldUpCommits(t *testing.T) {
	c := newCluster(t, 73)
	c.add("a", ckConfig(2), nil)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/ckpt/", Times: 6, Fault: memory.Fault{Reject: store.Ambiguous}})
	for seq := range uint64(6) {
		if r := c.produce("a", produce(prodA, seq, 1)); r.Code != core.Committed {
			t.Fatalf("seq %d: %+v", seq, r)
		}
	}
	c.d.RunUntilIdle(time.Minute)
	if gens := checkCheckpoints(t, c.bucket()); len(gens) == 0 {
		t.Fatal("retries never stored a checkpoint")
	}

	c = newCluster(t, 74)
	w := c.add("a", ckConfig(2), nil)
	c.store.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/ckpt/", Fault: memory.Fault{Reject: store.Fatal}})
	for seq := range uint64(6) {
		if r := c.produce("a", produce(prodA, seq, 1)); r.Code != core.Committed {
			t.Fatalf("seq %d: %+v", seq, r)
		}
	}
	wantPhase(t, w, "serving")
	if codes := alertCodes(c.d.Alerts()); len(codes) != 3 || codes[0] != core.AlertStoreRefused {
		t.Fatalf("one alert per refused checkpoint, at most every 2 commits: %v", codes)
	}
}

// A checkpoint slot another writer filled with a checkpoint of the same
// record is as good as ours.
func TestA412OnACheckpointSlot(t *testing.T) {
	c := newCluster(t, 75)
	c.add("a", ckConfig(4), nil)
	for seq := range uint64(2) {
		c.produce("a", produce(prodA, seq, 1))
	}
	c.d.RunUntilIdle(time.Minute)
	// Commit 4 is next. Plant a checkpoint of it with a manifest that
	// starts later than the writer's would.
	var planted []byte
	c.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		p, ok := eff.(core.StorePut)
		if !ok || !strings.Contains(p.Key, "/ckpt/") || planted != nil {
			return store.Result{}, false
		}
		ck, _ := format.DecodeCheckpoint(p.Body)
		ck.Manifest = format.Manifest{From: 3, Commits: ck.Manifest.Commits[len(ck.Manifest.Commits)-1:]}
		planted, _ = format.EncodeCheckpoint(ck)
		c.store.Put(context.Background(), store.PutRequest{Key: p.Key, Body: planted})
		return store.Result{Outcome: store.PreconditionFailed}, true
	}
	for seq := uint64(2); seq < 7; seq++ {
		c.produce("a", produce(prodA, seq, 1))
	}
	c.d.RunUntilIdle(time.Minute)
	ck, err := format.DecodeCheckpoint(c.bucket()[format.CheckpointKey("orders.g0", 8)])
	if err != nil {
		t.Fatal(err)
	}
	if ck.Prev == nil || ck.Prev.SHA256 != format.SumSHA256(planted) || len(c.d.Alerts()) != 0 {
		t.Fatalf("the next checkpoint must link to the other one: %+v", ck.Prev)
	}
	checkCheckpoints(t, c.bucket())
}

// Anything else in the slot is reported and never linked to. The next
// checkpoint goes back to the last good one, or readers would miss what lies
// between the two.
func TestADamagedCheckpointLeavesNoGap(t *testing.T) {
	for _, bad := range []uint64{4, 8} {
		c := newCluster(t, 76)
		c.add("a", ckConfig(4), nil)
		key := format.CheckpointKey("orders.g0", bad)
		c.store.Put(t.Context(), store.PutRequest{Key: key, Body: []byte(`{"format":1}`)})
		for seq := range uint64(15) {
			c.produce("a", produce(prodA, seq, 1))
		}
		c.d.RunUntilIdle(time.Minute)
		if codes := alertCodes(c.d.Alerts()); !slices.Equal(codes, []core.AlertCode{core.AlertCorruptCheckpoint}) {
			t.Fatalf("alerts %v", codes)
		}
		b := c.bucket()
		delete(b, key)
		if gens := checkCheckpoints(t, b); len(gens) != 3 {
			t.Fatalf("checkpoints at %v", gens)
		}
		ck, _ := format.DecodeCheckpoint(b[format.CheckpointKey("orders.g0", bad+4)])
		if ck.Manifest.From != bad-4 || (ck.Prev != nil) != (bad > 4) {
			t.Fatalf("with %d damaged, the next one starts at %d and links to %+v", bad, ck.Manifest.From, ck.Prev)
		}
	}
}

// The checkpoint is fine and only the answer that shows it is damaged.
func TestADamagedAnswerIsNoDamagedCheckpoint(t *testing.T) {
	c := newCluster(t, 77)
	c.add("a", ckConfig(4), nil)
	key := format.CheckpointKey("orders.g0", 4)
	c.store.Inject(memory.Rule{Op: store.OpPut, Key: key, Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}})
	c.store.Inject(memory.Rule{Op: store.OpGet, Key: key, Times: 2, Fault: memory.Fault{Corrupt: true}})
	for seq := range uint64(9) {
		c.produce("a", produce(prodA, seq, 1))
	}
	c.d.RunUntilIdle(time.Minute)
	if codes := alertCodes(c.d.Alerts()); len(codes) != 0 {
		t.Fatalf("alerts %v", codes)
	}
	checkCheckpoints(t, c.bucket())
	ck, err := format.DecodeCheckpoint(c.bucket()[format.CheckpointKey("orders.g0", 8)])
	if err != nil || ck.Prev == nil || ck.Prev.Gen != 4 {
		t.Fatalf("checkpoint 8 links to %+v, %v", ck.Prev, err)
	}
}

// TestCheckpointsEqualTheChainThroughCrashes is INV-12 over random
// workloads: writers checkpoint at random intervals, crash at random points
// with requests in flight and restart from the newest checkpoint, and every
// checkpoint in the bucket equals the chain, and recovery from them equals
// recovery from genesis.
func TestCheckpointsEqualTheChainThroughCrashes(t *testing.T) {
	for run := range uint64(streams() / 25) {
		seed := run / 2
		r := rand.New(rand.NewPCG(seed, 0x12))
		c := newCluster(t, seed)
		c.d.Shuffle = true
		cfg := ckConfig(1 + r.Uint64N(6))
		if run%2 == 1 {
			cfg.InlineBytes = []int{100, 250, format.MaxInline}[seed%3]
		}
		if r.IntN(2) == 0 {
			cfg.CheckpointInterval = time.Duration(1+r.IntN(5)) * 100 * time.Millisecond
		}
		c.add("w", cfg, nil)
		seq := map[format.UUID]uint64{}
		for range 20 + r.IntN(60) {
			switch x := r.IntN(20); {
			case x < 12:
				id := []format.UUID{prodA, prodB}[r.IntN(2)]
				c.d.Call("w", produce(id, seq[id], 1+r.IntN(3)))
				seq[id]++
			case x < 17:
				for range r.IntN(6) {
					c.d.Step()
				}
			case x < 19:
				c.d.Advance(time.Duration(r.IntN(300)) * time.Millisecond)
			default:
				c.d.Crash("w", func(core.Effect) bool { return r.IntN(2) == 0 })
				c.recoverWriter("w", cfg)
				seq = map[format.UUID]uint64{}
			}
		}
		c.d.RunUntilIdle(time.Minute)
		b := c.bucket()
		if gens := checkCheckpoints(t, b); testing.Verbose() {
			t.Logf("seed %d: %d checkpoints", seed, len(gens))
		}
		final, _ := replay(t, b)
		n := c.recoverWriter(fmt.Sprintf("check%d", seed), agentConfig("agent-z"))
		c.d.RunUntilIdle(time.Minute)
		if diff := cmp.Diff(final, stateOf(n.State())); diff != "" {
			t.Fatalf("seed %d: recovery from checkpoints differs from replay:\n%s", seed, diff)
		}
		if t.Failed() {
			t.Fatalf("seed %d failed", seed)
		}
	}
}
