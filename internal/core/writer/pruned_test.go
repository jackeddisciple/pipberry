package writer

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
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
		zombie bool // a takeover that arrived even later has the slot
		want   core.Code
	}{
		"the retry lands again":       {time.Millisecond, false, false, core.Committed},
		"the retry hears 412":         {time.Millisecond, true, false, core.UnknownResult},
		"the deadline passed":         {time.Hour, false, false, core.UnknownResult},
		"the deadline passed, 412s":   {time.Hour, true, false, core.UnknownResult},
		"a takeover is there":         {time.Millisecond, false, true, core.UnknownResult},
		"a takeover, deadline passed": {time.Hour, false, true, core.UnknownResult},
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
			before := old.State()
			if gone := coretest.Prune(t, c.store, group, stride, 36); !slices.Contains(gone, 11) {
				t.Fatalf("pruned %v", gone)
			}
			if tc.zombie {
				coretest.Zombie(t, c.store, before, "agent-z")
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

// An agent that had the group before remembers a checkpoint of its own. By
// the time it is back that may have been pruned, so its next one links to the
// newest in the bucket.
func TestACheckpointAfterAnotherOwnerLinksToOneThatIsThere(t *testing.T) {
	for name, damage := range map[string]func(*testing.T, *cluster, []uint64){
		"its own is gone": func(*testing.T, *cluster, []uint64) {},
		"the newest is unreadable": func(t *testing.T, c *cluster, gens []uint64) {
			c.store.Put(t.Context(), store.PutRequest{Key: format.CheckpointKey(group, gens[len(gens)-1]), Body: []byte(`{}`), Cond: store.Unconditional()})
		},
		"it reads back damaged at first": func(_ *testing.T, c *cluster, gens []uint64) {
			n, key := 0, format.CheckpointKey(group, gens[len(gens)-1])
			c.d.Intercept = func(node string, e core.Effect) (store.Result, bool) {
				if g, ok := e.(core.StoreGet); ok && node == "a" && g.Key == key && n < 2 {
					n++
					return store.Result{Outcome: store.OK, Body: []byte("{}")}, true
				}
				return store.Result{}, false
			}
		},
		"reads fail at first": func(_ *testing.T, c *cluster, _ []uint64) {
			c.store.Inject(memory.Rule{Op: store.OpList, Prefix: "cg/" + group + "/ckpt/", Times: 2, Fault: memory.Fault{Reject: store.Throttled}})
			c.store.Inject(memory.Rule{Op: store.OpGet, Prefix: "cg/" + group + "/ckpt/", Times: 2, Fault: memory.Fault{Reject: store.Throttled}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, 3)
			c.add("a", pruning("agent-a"), nil)
			seq := uint64(0)
			grow := func(name string, n int) {
				for range n {
					if r := c.produce(name, produce(prodA, seq, 1)); r.Code != core.Committed {
						t.Fatalf("%+v", r)
					}
					seq++
				}
				c.d.RunUntilIdle(time.Second)
			}
			ckpts := func() (out []uint64) {
				for key := range c.bucket() {
					if _, gen, err := format.ParseCheckpointKey(key); err == nil {
						out = append(out, gen)
					}
				}
				slices.Sort(out)
				return out
			}
			grow("a", 14)
			own := ckpts()
			c.add("b", pruning("agent-b"), nil)
			c.d.RunUntilIdle(time.Second)
			if r := c.takeOver("b"); r.Code != core.OK {
				t.Fatalf("%+v", r)
			}
			grow("b", 50)
			for _, gen := range own {
				c.store.Delete(t.Context(), format.CheckpointKey(group, gen))
			}
			before := ckpts()
			damage(t, c, before)
			if r := c.produce("a", produce(prodA, seq, 1)); r.Code != core.NotOwner {
				t.Fatalf("%+v", r)
			}
			if r := c.takeOver("a"); r.Code != core.OK {
				t.Fatalf("%+v", r)
			}
			grow("a", 14)
			b := c.bucket()
			gens := ckpts()
			first := gens[len(before)]
			ck, err := format.DecodeCheckpoint(b[format.CheckpointKey(group, first)])
			if err != nil {
				t.Fatal(err)
			}
			want := before[len(before)-1]
			if name == "the newest is unreadable" {
				want = before[len(before)-2]
			}
			if ck.Prev == nil || ck.Prev.Gen != want || ck.Manifest.From != want || ck.Prev.SHA256 != format.SumSHA256(b[format.CheckpointKey(group, want)]) {
				t.Fatalf("checkpoint %d links to %+v from %d, want %d of %v", first, ck.Prev, ck.Manifest.From, want, before)
			}
			if got := ck.Manifest.Commits; len(got) == 0 || got[0].Gen > want+2 {
				t.Fatalf("the manifest leaves out what came after %d", want)
			}
		})
	}
}

// The slot an owner tries can hold a late takeover that links to another one.
func TestAnOwnerThatFindsTwoLateTakeoversCarriesOn(t *testing.T) {
	c := newCluster(t, 9)
	old := c.add("old", pruning("agent-a"), nil)
	for i := range uint64(9) {
		c.produce("old", produce(prodA, i, 1))
	}
	c.d.RunUntilIdle(time.Second)
	at10 := old.State()
	c.d.Pause("old")
	c.add("new", pruning("agent-b"), c.recoverState())
	if r := c.takeOver("new"); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	for i := uint64(9); i < 70; i++ {
		c.produce("new", produce(prodA, i, 1))
	}
	c.d.RunUntilIdle(time.Second)
	coretest.Prune(t, c.store, group, stride, 36)
	// Slot 11 has the takeover that fenced agent-a, which stays.
	c.d.Resume("old")
	if r := c.produce("old", produce(prodA, 70, 1)); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("%+v", r)
	}
	behind := old.State()
	if behind.Head() != at10.Head()+1 {
		t.Fatalf("it read on to %d", behind.Head())
	}
	coretest.Zombie(t, c.store, coretest.Zombie(t, c.store, behind, "agent-y"), "agent-z")
	if r := c.takeOver("old"); r.Code != core.OK || r.Epoch != 3 {
		phase, why := old.Phase()
		t.Fatalf("%+v while %s: %s", r, phase, why)
	}
	if r := c.produce("old", produce(prodA, 70, 1)); r.Code != core.Committed || r.Offsets.First != 70 {
		t.Fatalf("%+v", r)
	}
	if a := c.d.Alerts(); len(a) != 0 {
		t.Fatalf("alerts %v", a)
	}
}

// The same goes for a checkpoint a slow recovery started from, or none.
func TestACheckpointAfterASlowRecoveryLinksToOneThatIsThere(t *testing.T) {
	for name, first := range map[string]int{"from a checkpoint": 14, "from genesis": 5} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, 3)
			c.add("a", pruning("agent-a"), nil)
			seq := uint64(0)
			grow := func(name string, n int) {
				for range n {
					if r := c.produce(name, produce(prodA, seq, 1)); r.Code != core.Committed {
						t.Fatalf("%+v", r)
					}
					seq++
				}
				c.d.RunUntilIdle(time.Second)
			}
			grow("a", first)
			b, err := Recover(pruning("agent-b"))
			if err != nil {
				t.Fatal(err)
			}
			c.d.Intercept = func(node string, e core.Effect) (store.Result, bool) {
				if l, ok := e.(core.StoreList); ok && node == "b" && strings.HasSuffix(l.Prefix, "/log/") {
					c.d.Pause("b")
				}
				return store.Result{}, false
			}
			c.d.Add("b", b, 7)
			c.d.Start("b")
			for !c.d.Paused("b") {
				if !c.d.Step() {
					c.d.Advance(time.Millisecond)
				}
			}
			c.d.Intercept = nil
			grow("a", 50)
			var gens []uint64
			for key := range c.bucket() {
				if _, gen, err := format.ParseCheckpointKey(key); err == nil {
					gens = append(gens, gen)
				}
			}
			slices.Sort(gens)
			if gens[0] < 20 {
				c.store.Delete(t.Context(), format.CheckpointKey(group, gens[0]))
			}
			c.d.Resume("b")
			c.d.RunUntilIdle(time.Second)
			if r := c.takeOver("b"); r.Code != core.OK {
				t.Fatalf("%+v", r)
			}
			grow("b", 14)
			newest := gens[len(gens)-1]
			for gen := newest + 1; ; gen++ {
				raw, ok := c.bucket()[format.CheckpointKey(group, gen)]
				if !ok {
					continue
				}
				ck, err := format.DecodeCheckpoint(raw)
				if err != nil {
					t.Fatal(err)
				}
				if ck.Prev == nil || ck.Prev.Gen != newest || ck.Manifest.From != newest {
					t.Fatalf("checkpoint %d links to %+v, want %d of %v", gen, ck.Prev, newest, gens)
				}
				return
			}
		})
	}
}

// An answer can take so long that others wrote newer checkpoints and pruning
// took the one it is about. The store lost nothing then. It did if there are
// too few newer ones for that.
func TestACheckpointThatIsGoneWhenItIsReadBack(t *testing.T) {
	for name, tc := range map[string]struct {
		stride format.Stride
		newer  int
		alerts []core.AlertCode
	}{
		"three newer ones":            {stride, 3, nil},
		"two newer ones":              {stride, 2, []core.AlertCode{core.AlertReadAfterWrite}},
		"none":                        {stride, 0, []core.AlertCode{core.AlertReadAfterWrite}},
		"a cluster that never prunes": {0, 3, []core.AlertCode{core.AlertReadAfterWrite}},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, 3)
			for _, name := range []string{"a", "b"} {
				cfg := pruning("agent-" + name)
				cfg.Stride = tc.stride
				c.add(name, cfg, nil)
			}
			c.d.RunUntilIdle(time.Second)
			if c.takeOver("a"); len(c.d.Alerts()) != 0 {
				t.Fatalf("alerts %v", c.d.Alerts())
			}
			seq := uint64(0)
			grow := func(name string, n int) {
				for range n {
					if r := c.produce(name, produce(prodA, seq, 1)); r.Code != core.Committed {
						t.Fatalf("%+v", r)
					}
					seq++
				}
				c.d.RunUntilIdle(time.Second)
			}
			ckpts := func() (out []uint64) {
				for key := range c.bucket() {
					if _, gen, err := format.ParseCheckpointKey(key); err == nil {
						out = append(out, gen)
					}
				}
				slices.Sort(out)
				return out
			}
			slot, hangs := "", true
			c.d.Intercept = func(node string, e core.Effect) (store.Result, bool) {
				switch e := e.(type) {
				case core.StorePut:
					if node == "a" && slot == "" && strings.Contains(e.Key, "/ckpt/") {
						slot = e.Key
						c.store.Put(t.Context(), store.PutRequest{Key: e.Key, Body: e.Body, Cond: e.Cond})
						return store.Result{Outcome: store.Ambiguous}, true
					}
				case core.StoreGet:
					if node == "a" && e.Key == slot && hangs {
						return store.Result{Outcome: store.Ambiguous}, true
					}
				}
				return store.Result{}, false
			}
			grow("a", 14)
			if tc.newer > 0 {
				if r := c.takeOver("b"); r.Code != core.OK {
					t.Fatalf("%+v", r)
				}
				for len(ckpts()) <= tc.newer {
					grow("b", 1)
				}
			}
			c.store.Delete(t.Context(), slot)
			before := ckpts()
			hangs = false
			c.d.RunUntilIdle(time.Minute)
			if got := alertCodes(c.d.Alerts()); !slices.Equal(got, tc.alerts) {
				t.Fatalf("alerts %v with %v left, want %v", got, before, tc.alerts)
			}
			if tc.alerts != nil {
				return
			}
			c.produce("a", produce(prodA, seq, 1))
			if r := c.takeOver("a"); r.Code != core.OK {
				t.Fatalf("%+v", r)
			}
			grow("a", 14)
			gens, newest := ckpts(), before[len(before)-1]
			if len(gens) == len(before) {
				t.Fatalf("no checkpoint after %v", before)
			}
			ck, err := format.DecodeCheckpoint(c.bucket()[format.CheckpointKey(group, gens[len(before)])])
			if err != nil || ck.Prev == nil || ck.Prev.Gen != newest {
				t.Fatalf("the next checkpoint links to %+v, want %d: %v", ck.Prev, newest, err)
			}
		})
	}
}

// A recovery that began at the newest checkpoint has read it already.
func TestTheCheckpointARecoveryBeganAtIsNotReadAgain(t *testing.T) {
	c := newCluster(t, 3)
	c.add("a", pruning("agent-a"), nil)
	for seq := range uint64(16) {
		c.produce("a", produce(prodA, seq, 1))
	}
	c.d.RunUntilIdle(time.Second)
	b, err := Recover(pruning("agent-b"))
	if err != nil {
		t.Fatal(err)
	}
	c.d.Add("b", b, 7)
	c.d.Start("b")
	c.d.RunUntilIdle(time.Second)
	if r := c.takeOver("b"); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	reads := 0
	c.d.Intercept = func(_ string, e core.Effect) (store.Result, bool) {
		if g, ok := e.(core.StoreGet); ok && strings.Contains(g.Key, "/ckpt/") {
			reads++
		}
		return store.Result{}, false
	}
	for seq := uint64(16); seq < 30; seq++ {
		if r := c.produce("b", produce(prodA, seq, 1)); r.Code != core.Committed {
			t.Fatalf("%+v", r)
		}
	}
	c.d.RunUntilIdle(time.Second)
	for key, raw := range c.bucket() {
		if _, gen, err := format.ParseCheckpointKey(key); err != nil || gen == 12 {
			continue
		}
		ck, err := format.DecodeCheckpoint(raw)
		if err != nil {
			t.Fatal(err)
		}
		if ck.Prev == nil || ck.Prev.Gen != 12 || reads != 0 {
			t.Fatalf("checkpoint %d links to %+v after %d reads", ck.Gen, ck.Prev, reads)
		}
		return
	}
	t.Fatal("no new checkpoint")
}
