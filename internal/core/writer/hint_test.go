package writer

import (
	"context"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

var hintKey = format.HintKey("orders.g0")

func (c *cluster) hint() (*format.Hint, string) {
	c.t.Helper()
	r := c.store.Get(context.Background(), store.GetRequest{Key: hintKey})
	if r.Outcome == store.NotFound {
		return nil, ""
	}
	h, err := format.DecodeHint(r.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return h, r.ETag
}

// hintPuts returns the conditions of every hint write, in order.
func (c *cluster) hintPuts() []store.Condition {
	var out []store.Condition
	for _, e := range c.d.Log() {
		for _, eff := range e.Effects {
			if p, ok := eff.(core.StorePut); ok && p.Key == hintKey {
				out = append(out, p.Cond)
			}
		}
	}
	return out
}

func hintConfig(every uint64) Config {
	cfg := testConfig()
	cfg.HintEvery = every
	return cfg
}

func TestTheOwnerKeepsTheHintNearTheHead(t *testing.T) {
	c := newCluster(t, 81)
	c.d.Record = true
	cfg := hintConfig(4)
	cfg.CheckpointEvery = 3
	c.add("a", cfg, nil)
	for seq := range uint64(9) {
		c.produce("a", produce(prodA, seq, 1))
	}
	c.d.RunUntilIdle(time.Minute)
	h, etag := c.hint()
	// Written at heads 4 and 8; checkpoints are at 3, 6 and 9.
	if h == nil || h.HeadAtLeast != 8 || h.LatestCkpt != 6 || h.Epoch != 1 || h.Owner != "agent-a" || h.Cluster != "c1" {
		t.Fatalf("hint %+v", h)
	}
	puts := c.hintPuts()
	if len(puts) != 2 || !puts[0].IsIfAbsent() {
		t.Fatalf("hint writes %v", puts)
	}
	if e, ok := puts[1].ETag(); !ok || e == "" || e == etag {
		t.Fatalf("the second write must be If-Match the first: %v", puts[1])
	}
}

func TestTheHintIntervalWritesOnlyAfterNewCommits(t *testing.T) {
	c := newCluster(t, 82)
	cfg := testConfig()
	cfg.HintInterval = 10 * time.Second
	c.add("a", cfg, nil)
	c.produce("a", produce(prodA, 0, 1))
	if h, _ := c.hint(); h != nil {
		t.Fatalf("hint %+v before the interval", h)
	}
	c.d.Advance(10 * time.Second)
	if h, _ := c.hint(); h == nil || h.HeadAtLeast != 2 {
		t.Fatalf("hint %+v", h)
	}
	if !c.d.RunUntilIdle(time.Hour) {
		t.Fatal("an idle owner keeps a hint timer")
	}
}

// A restarted owner replaces a stale or garbled hint with If-Match on the
// ETag its recovery read, and the stale one changed nothing it recovered.
func TestAStaleOrGarbledHintIsHarmlessAndReplaced(t *testing.T) {
	for name, body := range map[string][]byte{
		"stale":   nil,
		"garbled": []byte(`{"format":1,"head_at`),
		"foreign": nil,
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, 83)
			c.d.Record = true
			c.add("old", testConfig(), nil)
			for seq := range uint64(12) {
				c.produce("old", produce(prodA, seq, 1))
			}
			c.d.RunUntilIdle(time.Minute)
			switch name {
			case "stale":
				body, _ = format.EncodeHint(&format.Hint{Format: format.HintFormat, Cluster: "c1", CG: "orders.g0", HeadAtLeast: 2, Epoch: 1, Owner: "agent-a"})
			case "foreign":
				body, _ = format.EncodeHint(&format.Hint{Format: format.HintFormat, Cluster: "c9", CG: "orders.g0", HeadAtLeast: 900, Epoch: 7, Owner: "agent-x"})
			}
			c.store.Put(context.Background(), store.PutRequest{Key: hintKey, Body: body, Cond: store.Unconditional()})
			_, planted := c.hint2()
			w := c.recoverWriter("new", hintConfig(2))
			c.d.RunUntilIdle(time.Minute)
			final, _ := replay(t, c.bucket())
			if st := stateOf(w.State()); st.Head != final.Head || final.Head != 14 {
				t.Fatalf("recovered head %d, chain %d", st.Head, final.Head)
			}
			if r := c.produce("new", produce(prodA, 12, 1)); r.Code != core.Committed || r.Offsets.First != 12 {
				t.Fatalf("got %+v", r)
			}
			c.d.RunUntilIdle(time.Minute)
			// Written right after the takeover at 14, two or more past
			// whatever the planted hint said.
			h, _ := c.hint()
			if h == nil || h.HeadAtLeast != 14 || h.Epoch != 2 {
				t.Fatalf("hint %+v", h)
			}
			puts := c.hintPuts()
			if e, ok := puts[0].ETag(); !ok || e != planted {
				t.Fatalf("the first write must be If-Match the planted hint %q: %v", planted, puts)
			}
		})
	}
}

// hint2 returns the stored hint's ETag whether or not it decodes.
func (c *cluster) hint2() ([]byte, string) {
	r := c.store.Get(context.Background(), store.GetRequest{Key: hintKey})
	return r.Body, r.ETag
}

func TestAHintChangedUnderTheOwnerIsReadOnce(t *testing.T) {
	for _, newer := range []bool{false, true} {
		c := newCluster(t, 84)
		c.d.Record = true
		c.add("a", hintConfig(2), nil)
		c.produce("a", produce(prodA, 0, 1))
		c.d.RunUntilIdle(time.Minute)
		head := uint64(1)
		if newer {
			head = 50
		}
		other, _ := format.EncodeHint(&format.Hint{Format: format.HintFormat, Cluster: "c1", CG: "orders.g0", HeadAtLeast: head, Epoch: 3, Owner: "agent-q"})
		c.store.Put(context.Background(), store.PutRequest{Key: hintKey, Body: other, Cond: store.Unconditional()})
		c.produce("a", produce(prodA, 1, 1))
		c.produce("a", produce(prodA, 2, 1))
		c.d.RunUntilIdle(time.Minute)
		h, _ := c.hint()
		switch {
		case newer && (h.HeadAtLeast != 50 || h.Owner != "agent-q"):
			t.Fatalf("a hint naming a later head must be left alone: %+v", h)
		case !newer && (h.HeadAtLeast != 4 || h.Owner != "agent-a"):
			t.Fatalf("an older hint must be replaced: %+v", h)
		}
		if n := len(c.hintPuts()); (newer && n != 2) || (!newer && n != 3) {
			t.Fatalf("newer %v: %d hint writes", newer, n)
		}
	}
}

func TestHintFailuresNeverTouchCommits(t *testing.T) {
	c := newCluster(t, 85)
	w := c.add("a", hintConfig(1), nil)
	c.store.Inject(memory.Rule{Op: store.OpPut, Key: hintKey, Fault: memory.Fault{Reject: store.Fatal}})
	for seq := range uint64(5) {
		if r := c.produce("a", produce(prodA, seq, 1)); r.Code != core.Committed {
			t.Fatalf("got %+v", r)
		}
	}
	wantPhase(t, w, "serving")
	if len(c.d.Alerts()) != 0 {
		t.Fatalf("alerts %v", alertCodes(c.d.Alerts()))
	}
	c.store.ClearFaults()
	c.produce("a", produce(prodA, 5, 1))
	c.d.RunUntilIdle(time.Minute)
	if h, _ := c.hint(); h == nil || h.HeadAtLeast != 7 {
		t.Fatalf("hint %+v after the store healed", h)
	}
}
