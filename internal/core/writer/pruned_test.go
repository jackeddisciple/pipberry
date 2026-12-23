package writer

import (
	"bytes"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	stride = 8
	group  = "orders.g0"
)

func pruning(agent string) Config {
	cfg := agentConfig(agent)
	cfg.CheckpointEvery, cfg.Stride = 12, stride
	return cfg
}

// history is a chain by two owners with every record it ever had and the
// state after each, and what is left of it once it was pruned.
type history struct {
	full, left map[string][]byte
	states     []*chain.State // by head
	head       uint64
	seq        uint64
}

// replay reads the chain as it would be had nothing been pruned.
func (h *history) replay(t *testing.T, c *cluster) (*chain.State, []*format.Commit) {
	t.Helper()
	all := map[string][]byte(c.bucket())
	maps.Copy(all, h.full)
	_, recs, err := coretest.Bucket(all).Replay(group, producer.Config{})
	if err != nil {
		t.Fatal(err)
	}
	st := chain.New(producer.Config{})
	for _, r := range recs {
		if _, err := st.ApplyBytes(all[format.LogKey(group, r.Gen)]); err != nil {
			t.Fatal(err)
		}
	}
	return st, recs
}

func longHistory(t *testing.T) *history {
	t.Helper()
	c := newCluster(t, 5)
	h := &history{states: []*chain.State{nil}}
	for i, agent := range []string{"agent-a", "agent-b", "agent-a", "agent-b"} {
		name := string(rune('p' + i))
		var from *chain.State
		if i > 0 {
			from = c.recoverState()
		}
		c.add(name, pruning(agent), from)
		if i > 0 {
			if r := c.takeOver(name); r.Code != core.OK {
				t.Fatalf("%+v", r)
			}
		}
		for range 20 {
			if r := c.produce(name, produce(prodA, h.seq, 1)); r.Code != core.Committed {
				t.Fatalf("%+v", r)
			}
			h.seq++
		}
		c.d.RunUntilIdle(time.Second)
	}
	h.full = maps.Clone(map[string][]byte(c.bucket()))
	st := chain.New(producer.Config{})
	for gen := uint64(1); ; gen++ {
		raw, ok := h.full[format.LogKey(group, gen)]
		if !ok {
			break
		}
		if _, err := st.ApplyBytes(raw); err != nil {
			t.Fatal(err)
		}
		h.states, h.head = append(h.states, st.Clone()), gen
	}
	if gone := coretest.Prune(t, c.store, group, stride, 48); len(gone) < 35 {
		t.Fatalf("pruned only %v", gone)
	}
	h.left = maps.Clone(map[string][]byte(c.bucket()))
	return h
}

func (c *cluster) recoverState() *chain.State {
	c.t.Helper()
	st := chain.New(producer.Config{})
	b := c.bucket()
	for gen := uint64(1); ; gen++ {
		raw, ok := b[format.LogKey(group, gen)]
		if !ok {
			return st
		}
		if _, err := st.ApplyBytes(raw); err != nil {
			c.t.Fatal(err)
		}
	}
}

// upTo is the bucket as it was when the chain ended at head.
func (h *history) upTo(head uint64) map[string][]byte {
	out := map[string][]byte{}
	for key, raw := range h.full {
		_, gen, err := format.ParseLogKey(key)
		if err != nil {
			_, gen, err = format.ParseCheckpointKey(key)
		}
		if err == nil && gen <= head {
			out[key] = raw
		}
	}
	return out
}

func load(t *testing.T, c *cluster, objects map[string][]byte) {
	t.Helper()
	for key := range c.bucket() {
		c.store.Delete(t.Context(), key)
	}
	for _, key := range slices.Sorted(maps.Keys(objects)) {
		if r := c.store.Put(t.Context(), store.PutRequest{Key: key, Body: objects[key], Cond: store.Unconditional()}); r.Outcome != store.OK {
			t.Fatal(r)
		}
	}
}

// An agent reads the chain, decides to take over and sleeps before its
// epoch change is sent. By then the slot was filled and pruned, so the
// create succeeds. It has to notice, and serve only from where the chain
// really ends.
func TestATakeoverThatLandsInAPrunedSlotIsNotBelieved(t *testing.T) {
	h := longHistory(t)
	zombies := 0
	for head := uint64(1); head <= h.head; head++ {
		c := newCluster(t, head)
		load(t, c, h.upTo(head))
		slot := format.LogKey(group, head+1)
		c.d.Intercept = func(_ string, e core.Effect) (store.Result, bool) {
			if p, ok := e.(core.StorePut); ok && p.Key == slot {
				c.d.Intercept = nil
				load(t, c, h.left)
			}
			return store.Result{}, false
		}
		c.add("late", pruning("agent-c"), h.states[head])
		took := c.takeOver("late")
		if took.Code == core.NotOwner && h.left[slot] != nil {
			// It lost the slot to an epoch change, which is never pruned.
			took = c.takeOver("late")
		}
		if took.Code != core.OK || took.Epoch != 5 {
			t.Fatalf("from %d: %+v", head, took)
		}
		r := c.produce("late", produce(prodA, h.seq, 2))
		if r.Code != core.Committed {
			t.Fatalf("from %d: %+v", head, r)
		}
		c.d.RunUntilIdle(time.Second)
		st, recs := h.replay(t, c)
		if st.Head() != h.head+2 || recs[h.head].Kind != format.KindEpochChange || recs[h.head].Writer.Agent != "agent-c" {
			t.Fatalf("from %d: the chain ends at %d", head, st.Head())
		}
		if p, _ := st.Partition(p0); r.Offsets.Last+1 != p.Next {
			t.Fatalf("from %d: acknowledged %v, the log goes to %d", head, r.Offsets, p.Next)
		}
		epochWriters(t, recs)
		if n := len(c.d.Alerts()); n != 0 {
			t.Fatalf("from %d: alerts %v", head, c.d.Alerts())
		}
		if raw, ok := c.bucket()[slot]; ok && head < h.head && !bytes.Equal(raw, h.full[slot]) {
			zombies++
		}
	}
	if zombies < 35 {
		t.Fatalf("only %d takeovers landed in a pruned slot", zombies)
	}
}

// An owner whose append landed, unheard, stops for so long that the log goes
// on without it and is pruned. What it answers then has to be true.
func TestAnOwnerThatSleptThroughPruningAnswersTruly(t *testing.T) {
	for name, tc := range map[string]struct {
		slept  time.Duration
		refuse bool // a late 412 to the retry, from before the record was pruned
		want   core.Code
	}{
		"the retry lands again":     {time.Millisecond, false, core.Committed},
		"the retry hears 412":       {time.Millisecond, true, core.UnknownResult},
		"the deadline passed":       {time.Hour, false, core.UnknownResult},
		"the deadline passed, 412s": {time.Hour, true, core.UnknownResult},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, 9)
			old := c.add("old", pruning("agent-a"), nil)
			for i := range uint64(9) {
				if r := c.produce("old", produce(prodA, i, 1)); r.Code != core.Committed {
					t.Fatalf("%+v", r)
				}
			}
			c.d.RunUntilIdle(time.Second)
			slot := format.LogKey(group, 11)
			c.d.Intercept = func(_ string, e core.Effect) (store.Result, bool) {
				if p, ok := e.(core.StorePut); ok && p.Key == slot {
					c.store.Put(t.Context(), p.Request())
					c.d.Pause("old")
					return store.Result{Outcome: store.Ambiguous}, true
				}
				return store.Result{}, false
			}
			ref := c.d.Call("old", produce(prodA, 9, 1))
			for !c.d.Paused("old") {
				if !c.d.Step() {
					c.d.Advance(time.Millisecond)
				}
			}
			c.d.Intercept = nil
			c.add("new", pruning("agent-b"), c.recoverState())
			if r := c.takeOver("new"); r.Code != core.OK {
				t.Fatalf("%+v", r)
			}
			for i := uint64(10); i < 70; i++ {
				if r := c.produce("new", produce(prodA, i, 1)); r.Code != core.Committed {
					t.Fatalf("%+v", r)
				}
			}
			c.d.RunUntilIdle(time.Second)
			h := &history{full: maps.Clone(map[string][]byte(c.bucket()))}
			if gone := coretest.Prune(t, c.store, group, stride, 36); !slices.Contains(gone, 11) {
				t.Fatalf("pruned %v", gone)
			}
			if tc.refuse {
				c.d.Intercept = func(_ string, e core.Effect) (store.Result, bool) {
					if p, ok := e.(core.StorePut); ok && p.Key == slot {
						return store.Result{Outcome: store.PreconditionFailed}, true
					}
					return store.Result{}, false
				}
			}
			c.d.Advance(tc.slept)
			c.d.Resume("old")
			c.d.RunUntilIdle(time.Minute)
			got, ok := c.d.Reply(ref)
			if r, _ := got.(Result); !ok || r.Code != tc.want || r.Code == core.Committed && r.Offsets != (format.OffsetRange{First: 9, Last: 9}) {
				t.Fatalf("answered %+v", got)
			}
			if r := c.produce("old", produce(prodA, 70, 1)); r.Code != core.NotOwner || r.Owner != "agent-b" {
				phase, why := old.Phase()
				t.Fatalf("answered %+v while %s: %s", r, phase, why)
			}
			if st, _ := h.replay(t, c); st.Head() != 72 {
				t.Fatalf("the chain ends at %d", st.Head())
			}
			for _, a := range c.d.Alerts() {
				if a.Code != core.AlertUncertain {
					t.Fatalf("alert %v", a)
				}
			}
		})
	}
}

// Slots after the newest milestone were never pruned: there a 412 and then a
// 404 is still the store losing a write.
func TestALostWriteIsStillFoundInAPrunableChain(t *testing.T) {
	c := newCluster(t, 9)
	c.add("a", pruning("agent-a"), nil)
	c.produce("a", produce(prodA, 0, 1))
	slot := format.LogKey(group, 3)
	c.d.Intercept = func(_ string, e core.Effect) (store.Result, bool) {
		if p, ok := e.(core.StorePut); ok && p.Key == slot {
			return store.Result{Outcome: store.PreconditionFailed}, true
		}
		return store.Result{}, false
	}
	if r := c.produce("a", produce(prodA, 1, 1)); r.Code != core.UnknownResult {
		t.Fatalf("answered %+v", r)
	}
	if al := c.d.Alerts(); len(al) != 1 || al[0].Code != core.AlertReadAfterWrite {
		t.Fatalf("alerts %v", al)
	}
}
