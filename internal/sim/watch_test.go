package sim

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// relanded feeds b's objects to a new watcher in the order a run would
// land them, after change has had its way with each.
func relanded(w *World, b coretest.Bucket, change func(key string, body []byte) (string, []byte)) []Violation {
	x := NewWorld(w.cfg)
	land := func(key string) {
		if k, body := change(key, b[key]); k != "" {
			x.watch.landed(k, body)
		}
	}
	for _, part := range []string{"seg/", "/log/", "/ckpt/"} {
		for _, key := range keys(b, part) {
			land(key)
		}
	}
	return x.violations
}

func same(key string, body []byte) (string, []byte) { return key, body }

func TestWatcherChecksEachWriteAsItLands(t *testing.T) {
	w, b := checked(t)
	cg := busiest(w)
	if v := relanded(w, b, same); len(v) != 0 {
		t.Fatalf("a clean run's own objects: %v", v)
	}
	third := format.LogKey(cg, 3)
	edit := func(f func(*format.Commit)) func(string, []byte) (string, []byte) {
		return func(key string, body []byte) (string, []byte) {
			if key != third {
				return key, body
			}
			c, err := format.DecodeCommit(body)
			if err != nil {
				t.Fatal(err)
			}
			f(c)
			raw, err := format.EncodeCommit(c)
			if err != nil {
				t.Fatal(err)
			}
			return key, raw
		}
	}
	for name, tc := range map[string]struct {
		inv    string
		change func(string, []byte) (string, []byte)
	}{
		"a hole": {"INV-08", func(key string, body []byte) (string, []byte) {
			if key == third {
				return "", nil
			}
			return key, body
		}},
		"garbage": {"INV-08", func(key string, body []byte) (string, []byte) {
			if key == third {
				return key, []byte("{}")
			}
			return key, body
		}},
		"a broken link":  {"INV-08", edit(func(c *format.Commit) { c.Prev.SHA256[0] ^= 1 })},
		"another writer": {"INV-13", edit(func(c *format.Commit) { c.Writer.Agent = "agent-z" })},
		"a later epoch":  {"INV-07", edit(func(c *format.Commit) { c.Epoch++ })},
		"a gap in offsets": {"INV-02", edit(func(c *format.Commit) {
			c.Entries[0].Offsets.First++
			c.Entries[0].Offsets.Last++
		})},
		"a sequence skipped": {"INV-06", edit(func(c *format.Commit) { c.Entries[0].Blocks[0].Producer.Seq += 9 })},
		"no segment": {"INV-09", func(key string, body []byte) (string, []byte) {
			if strings.HasPrefix(key, "seg/") {
				return "", nil
			}
			return key, body
		}},
		"a checkpoint of another state": {"INV-12", func(key string, body []byte) (string, []byte) {
			if !strings.Contains(key, "/ckpt/") {
				return key, body
			}
			ck, err := format.DecodeCheckpoint(body)
			if err != nil {
				t.Fatal(err)
			}
			ck.Partitions[0].Next++
			raw, err := format.EncodeCheckpoint(ck)
			if err != nil {
				t.Fatal(err)
			}
			return key, raw
		}},
	} {
		t.Run(name, func(t *testing.T) {
			v := relanded(w, b, tc.change)
			if len(v) == 0 || v[0].Invariant != tc.inv {
				t.Fatalf("want %s first, got %v", tc.inv, v)
			}
		})
	}
}

// A store that lets a slot be written twice is caught at the second write.
func TestWatcherCatchesASlotWrittenTwice(t *testing.T) {
	w, b := checked(t)
	key := format.LogKey(busiest(w), 2)
	w.watch.landed(key, b[key])
	if len(w.violations) != 1 || w.violations[0].Invariant != "INV-08" {
		t.Fatalf("%v", w.violations)
	}
	w.watch.landed(key, b[key])
	if len(w.violations) != 1 {
		t.Fatalf("a broken group reported again: %v", w.violations)
	}
}

// A state asked for at an older head is the one the model had there.
func TestLedgerRecallsEveryPastState(t *testing.T) {
	w, _ := checked(t)
	l := w.watch.l
	cg := busiest(w)
	again := newLedger(l.rules, l.object, func(inv, detail string) { t.Fatal(inv, detail) })
	for i, raw := range l.groups[cg].raws {
		gen := uint64(i + 1)
		again.record(cg, gen, raw)
		if d := l.agrees(cg, gen, fmt.Sprintf("the state at %d", gen), again.groups[cg].model.State()); d != "" {
			t.Fatal(d)
		}
	}
	if _, ok := l.stateAt(cg, uint64(len(l.groups[cg].raws))+1); ok {
		t.Fatal("a state past the head")
	}
}

// The end of the run trusts what the watcher replayed only while the
// bucket still holds exactly that.
func TestEndCheckReplaysOnlyGroupsThatChanged(t *testing.T) {
	w, b := checked(t)
	for _, cg := range w.groups() {
		c := &checker{w: w, b: b, logs: map[string][]string{cg: keys(b, "cg/"+cg+"/log/")}}
		g := w.watch.l.groups[cg]
		if !c.intact(g) {
			t.Fatalf("%s changed on its own", cg)
		}
		if len(g.recs) < 2 {
			continue
		}
		var seg string
		for _, r := range g.recs {
			for _, e := range r.Entries {
				seg = e.Blocks[0].Segment
			}
		}
		for _, key := range []string{format.LogKey(cg, 2), seg} {
			whole := b[key]
			b[key] = append([]byte("x"), whole[1:]...)
			if c.intact(g) {
				t.Fatalf("%s changed and the group is still intact", key)
			}
			b[key] = whole
		}
	}
}

func TestWatcherChecksWhatAFetchAnswers(t *testing.T) {
	w, _ := checked(t)
	ref := w.obs[0].Ref
	log := w.watch.l.logs[ref]
	if len(log) < 4 {
		t.Fatalf("%v holds %d records", ref, len(log))
	}
	fetch := reader.Fetch{Topic: ref.Topic, Partition: ref.Partition, Offset: 1}
	answer := func() *reader.Result {
		return &reader.Result{Code: core.OK, HighWatermark: uint64(len(log)), Records: []reader.Record{
			{Offset: 1, Key: log[1].Key, Value: log[1].Value}, {Offset: 2, Key: log[2].Key, Value: log[2].Value},
		}}
	}
	for name, tc := range map[string]struct {
		inv    string
		change func(*reader.Result)
	}{
		"as committed":       {"", func(*reader.Result) {}},
		"a refusal":          {"", func(r *reader.Result) { r.Code, r.HighWatermark = core.Unavailable, 1<<40 }},
		"a hole":             {"INV-05", func(r *reader.Result) { r.Records[1].Offset++ }},
		"the wrong start":    {"INV-05", func(r *reader.Result) { r.Records = r.Records[1:] }},
		"another record":     {"INV-04", func(r *reader.Result) { r.Records[1].Value = []byte("x") }},
		"past the log's end": {"INV-04", func(r *reader.Result) { r.HighWatermark++ }},
	} {
		t.Run(name, func(t *testing.T) {
			w.violations = nil
			r := answer()
			tc.change(r)
			w.watch.served("client "+name, "agent-a", fetch, r)
			w.watch.served("client "+name, "agent-a", fetch, r)
			switch {
			case tc.inv == "" && len(w.violations) != 0:
				t.Fatal(w.violations)
			case tc.inv != "" && (len(w.violations) != 1 || w.violations[0].Invariant != tc.inv):
				t.Fatalf("want one %s, got %v", tc.inv, w.violations)
			}
		})
	}
	w.violations = nil
	fetch.Offset = uint64(len(log))
	w.watch.served("early", "agent-a", fetch, &reader.Result{Code: core.OK, Records: []reader.Record{{Offset: fetch.Offset}}, HighWatermark: fetch.Offset + 1})
	caught(t, w.violations, "INV-04")
}

func TestWatcherChecksAnAckAsItIsHeard(t *testing.T) {
	w, _ := checked(t)
	a := w.acks[0]
	a.Client, a.Seq = "someone", a.Seq+1000
	w.watch.acked(&a)
	caught(t, w.violations, "INV-01")
}

func TestWatcherChecksOffsetCommitsAsTheyLand(t *testing.T) {
	for name, tc := range map[string]struct {
		gen uint64
		c   OffsetCommit
		ok  bool
	}{
		"the next one":   {1, OffsetCommit{Gen: 1, Offset: 1}, true},
		"a skipped slot": {2, OffsetCommit{Gen: 2, Offset: 1}, false},
		"another slot's": {1, OffsetCommit{Gen: 2, Offset: 1}, false},
		"past the log":   {1, OffsetCommit{Gen: 1, Offset: 1 << 40}, false},
	} {
		t.Run(name, func(t *testing.T) {
			w, _, g := checkedGroups(t)
			// The group starts over, on the same log.
			w.watch.follow(g)
			w.watch.landed(format.OffsetKey(g.name, g.ref.Topic, g.ref.Partition, tc.gen), tc.c.encode())
			if tc.ok != (len(w.violations) == 0) {
				t.Fatalf("%v", w.violations)
			}
			if !tc.ok {
				caught(t, w.violations, "INV-14")
			}
		})
	}
	w, _, g := checkedGroups(t)
	x := w.watch.offsets[offsetPrefix(g.name, g.ref)]
	w.watch.landed(format.OffsetKey(g.name, g.ref.Topic, g.ref.Partition, x.gen+1), OffsetCommit{Gen: x.gen + 1, Offset: x.offset - 1}.encode())
	caught(t, w.violations, "INV-14")
}
