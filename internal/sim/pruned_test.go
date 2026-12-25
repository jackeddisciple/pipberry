package sim

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// prunedRun is a finished run whose logs were pruned, one that lost records
// and kept an epoch change among them, with its bucket.
func prunedRun(t *testing.T) (*World, coretest.Bucket, string) {
	t.Helper()
	sc, _ := Lookup("SC-15")
	for seed := range uint64(40) {
		w := NewWorld(sc.Build(seed))
		if r := w.Run(); !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		for cg, p := range w.watch.pruned {
			recs := w.watch.l.groups[cg].recs
			change := slices.IndexFunc(recs, func(c *format.Commit) bool {
				return c.Kind == format.KindEpochChange && w.cfg.Stride.Milestone(c.Gen) != 0 && c.Gen < p.anchor()
			})
			if len(p.gone) > 20 && change > 0 {
				b := coretest.Bucket(w.Store().Memory().Snapshot())
				if v := w.check(b); len(v) != 0 {
					t.Fatalf("clean bucket: %v", v)
				}
				return w, b, cg
			}
		}
	}
	t.Fatal("no run pruned enough")
	return nil, nil, ""
}

func TestDeletesThatPruningMayNotDoAreCaught(t *testing.T) {
	w, _, cg := prunedRun(t)
	p, recs := w.watch.pruned[cg], w.watch.l.groups[cg].recs
	k, anchor := uint64(w.cfg.Stride), p.anchor()
	change := uint64(0)
	for _, c := range recs {
		if c.Kind == format.KindEpochChange && w.cfg.Stride.Milestone(c.Gen) != 0 && c.Gen < anchor {
			change = c.Gen
		}
	}
	open := anchor/k*k + 1 // the first record whose milestone is past the anchor
	gone := slices.Min(slices.Collect(maps.Keys(p.gone)))
	for name, tc := range map[string]struct{ key, inv, why string }{
		"genesis":              {format.LogKey(cg, 1), "INV-08", "every chain keeps"},
		"a milestone":          {format.LogKey(cg, k), "INV-08", "every chain keeps"},
		"an epoch change":      {format.LogKey(cg, change), "INV-08", "began an epoch"},
		"a record still open":  {format.LogKey(cg, open), "INV-08", "past the third newest checkpoint"},
		"the third newest":     {format.CheckpointKey(cg, anchor), "INV-12", "one of the three newest"},
		"the newest":           {format.CheckpointKey(cg, slices.Max(p.ckpts)), "INV-12", "one of the three newest"},
		"an older checkpoint":  {format.CheckpointKey(cg, slices.Min(p.ckpts)), "", ""},
		"what was pruned once": {format.LogKey(cg, gone), "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			x := NewWorld(w.cfg)
			x.watch.l = newLedger(w.watch.l.rules, func(key string) ([]byte, bool) {
				raw, collected := w.watch.gone[key]
				if !collected {
					raw = w.watch.segs[key]
				}
				return raw, raw != nil
			}, x.violate)
			for i, raw := range w.watch.l.groups[cg].raws {
				x.watch.l.record(cg, uint64(i)+1, raw)
			}
			for _, gen := range p.ckpts {
				x.watch.prunedLog(cg).landed(gen)
			}
			x.watch.prunedLog(cg).gone[gone] = nil
			if len(x.violations) != 0 {
				t.Fatalf("the log itself: %v", x.violations)
			}
			x.st.created[tc.key] = true
			x.watch.deleting(tc.key)
			switch v := x.violations; {
			case tc.inv == "" && len(v) != 0:
				t.Fatalf("got %v", v)
			case tc.inv != "" && (len(v) != 1 || v[0].Invariant != tc.inv || !strings.Contains(v[0].Detail, tc.why)):
				t.Fatalf("want %s %q, got %v", tc.inv, tc.why, v)
			}
		})
	}
}

func TestDeletingARecordWithLiveInlineDataIsCaught(t *testing.T) {
	const cg = "orders.g0"
	ref := format.PartitionRef{Topic: "orders"}
	for _, inline := range []int{0, format.MaxInline} {
		w := NewWorld(Config{Seed: 1, Agents: []string{"agent-a"}, Topics: []Topic{{Name: "orders", Partitions: 1}}, Producers: 1, Batches: [2]int{12, 12}, Records: [2]int{1, 1}, Stride: 2, Writer: writer.Config{InlineBytes: inline, CheckpointEvery: 2}})
		if r := w.Run(); !r.OK() {
			t.Fatal(r.Violations)
		}
		gen := w.watch.pruned[cg].anchor() / 2 * 2
		for gen--; w.watch.l.groups[cg].recs[gen-1].Kind != format.KindAppend; gen -= 2 {
		}
		e := w.watch.l.groups[cg].recs[gen-1].Entries[0]
		w.watch.l.starts[ref] = e.Offsets.Last + 1
		w.watch.deleting(format.LogKey(cg, gen))
		if len(w.violations) != 0 {
			t.Fatalf("inline %d: it was trimmed: %v", inline, w.violations)
		}
		delete(w.watch.pruned[cg].gone, gen)
		w.watch.l.starts[ref] = e.Offsets.Last
		w.watch.deleting(format.LogKey(cg, gen))
		if inline == 0 && len(w.violations) != 0 || inline > 0 && (len(w.violations) != 1 || w.violations[0].Invariant != "INV-10") {
			t.Fatalf("inline %d: %v", inline, w.violations)
		}
	}
}

// Whatever lands where a record was pruned is in no log, but it is accounted
// for: a stray record that nobody saw land is not.
func TestCreatesThatComeTooLateAreNotTheLog(t *testing.T) {
	w, b, cg := prunedRun(t)
	gone := slices.Min(slices.Collect(maps.Keys(w.watch.pruned[cg].gone)))
	key, raw := format.LogKey(cg, gone), w.watch.l.groups[cg].raws[gone-1]
	w.watch.pruned[cg].gone[gone] = nil
	b[key] = raw
	caught(t, w.check(b), "INV-08")
	w.violations = nil
	w.watch.landed(key, raw)
	if v := w.check(b); len(v) != 0 || len(w.violations) != 0 {
		t.Fatalf("got %v and %v", v, w.violations)
	}
}

func TestOnlyWhatPruningIsRidOfIsLeftBehind(t *testing.T) {
	w, _, cg := prunedRun(t)
	p := w.watch.pruned[cg]
	gen := slices.Min(slices.Collect(maps.Keys(p.gone)))
	key, raw := format.LogKey(cg, gen), w.watch.l.groups[cg].raws[gen-1]
	delete(p.gone, gen)
	delete(p.asked, gen)
	w.st.created[key] = true
	for _, step := range []struct {
		what string
		do   func()
		want bool
	}{
		{"nobody asked for its delete", func() {}, false},
		{"its delete is on its way", func() { w.sent("gc", "delete", key) }, true},
		{"the delete landed", func() { w.watch.deleting(key) }, false},
		{"a create came late", func() { w.watch.landed(key, raw) }, true},
		{"that one was deleted too", func() { w.watch.deleting(key) }, false},
	} {
		if step.do(); w.LeftBehind(cg, gen) != step.want || len(w.violations) != 0 {
			t.Fatalf("%s: left behind is %v, %v", step.what, !step.want, w.violations)
		}
	}
}

func TestCheckCatchesAPrunedLogThatCannotBeReadAgain(t *testing.T) {
	w, whole, cg := prunedRun(t)
	ckpts := keys(whole, "cg/"+cg+"/ckpt/")
	for name, tc := range map[string]struct {
		inv    string
		change func(coretest.Bucket)
	}{
		"no checkpoints left": {"INV-11", func(b coretest.Bucket) {
			for _, key := range ckpts {
				delete(b, key)
			}
		}},
		"the newest leads nowhere": {"INV-11", func(b coretest.Bucket) {
			for _, key := range ckpts[1:] {
				delete(b, key)
			}
			ck, err := format.DecodeCheckpoint(b[ckpts[0]])
			if err != nil {
				t.Fatal(err)
			}
			ck.Prev, ck.Manifest = nil, format.Manifest{From: ck.Gen - 1}
			raw, err := format.EncodeCheckpoint(ck)
			if err != nil {
				t.Fatal(err)
			}
			b[ckpts[0]] = raw
		}},
		"a kept record is missing": {"INV-08", func(b coretest.Bucket) {
			logs := keys(b, "cg/"+cg+"/log/")
			delete(b, logs[len(logs)-2])
		}},
		"a kept record has other bytes": {"INV-08", func(b coretest.Bucket) {
			key := keys(b, "cg/"+cg+"/log/")[1]
			b[key] = bytes.Replace(b[key], []byte(`"kind"`), []byte(`"kin"`), 1)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			b := maps.Clone(whole)
			tc.change(b)
			caught(t, w.check(b), tc.inv)
		})
	}
}
