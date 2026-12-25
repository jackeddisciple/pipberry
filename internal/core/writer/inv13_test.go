package writer

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// fencingFaults is every kind of fault the memory store can inject.
var fencingFaults = []struct {
	name string
	f    memory.Fault
}{
	{"none", memory.Fault{}},
	{"lost reply", memory.Fault{Mask: store.Ambiguous}},
	{"500 after apply", memory.Fault{Mask: store.Transient}},
	{"409 after apply", memory.Fault{Mask: store.Conflict}},
	{"timeout before apply", memory.Fault{Reject: store.Ambiguous}},
	{"500 before apply", memory.Fault{Reject: store.Transient}},
	{"503 slow down", memory.Fault{Reject: store.Throttled}},
	{"409 before apply", memory.Fault{Reject: store.Conflict}},
	{"403", memory.Fault{Reject: store.Fatal}},
	{"false 404", memory.Fault{Reject: store.NotFound}},
	{"false 412", memory.Fault{Reject: store.PreconditionFailed}},
	{"delayed apply", memory.Fault{Delay: 40 * time.Millisecond}},
	{"long delayed apply", memory.Fault{Delay: 3 * time.Second}},
	{"bit flip on read", memory.Fault{Corrupt: true}},
	{"all of them", memory.Fault{}},
}

var fencingAgents = []string{"agent-a", "agent-b", "agent-c"}

type fencedAck struct {
	ref   core.ClientRef
	agent string
	id    format.UUID
}

// TestFencingHoldsUnderEveryFault is INV-13 under store faults: three
// agents take over, hand off, pause, crash and restart while clients
// produce, and every epoch's records come from its one owner, every
// COMMITTED is in the chain once, written by the agent that answered it,
// and no writer serves an epoch it does not own.
func TestFencingHoldsUnderEveryFault(t *testing.T) {
	seeds := streams() / 20
	for k, fault := range fencingFaults {
		t.Run(fault.name, func(t *testing.T) {
			t.Parallel()
			for i := range seeds {
				seed := uint64(k*100000 + i)
				runFencing(t, seed, k)
				if t.Failed() {
					t.Fatalf("seed %d failed; rerun with that seed to reproduce", seed)
				}
			}
		})
	}
}

// outcomesHold compares what writers told their hosts with the chain.
func outcomesHold(t *testing.T, seed uint64, tried map[string][]Attempt, recs []*format.Commit) {
	t.Helper()
	at := map[uint64]string{}
	for _, rec := range recs {
		at[rec.Gen] = rec.Writer.Attempt
	}
	for name, as := range tried {
		for _, a := range as {
			switch a.Outcome {
			case Committed, ReadBackOurs:
				if at[a.Gen] != a.ID {
					t.Errorf("seed %d: %s says %s of %s, but record %d is %s", seed, name, a.Outcome, a.ID, a.Gen, at[a.Gen])
				}
			case Fenced, Refused:
				if at[a.Gen] == a.ID {
					t.Errorf("seed %d: %s says %s of %s, and it is record %d", seed, name, a.Outcome, a.ID, a.Gen)
				}
			case Impossible, Uncertain:
			}
		}
	}
}

func runFencing(t *testing.T, seed uint64, kind int) {
	r := rand.New(rand.NewPCG(seed, 0x13))
	c := newCluster(t, seed)
	c.d.Shuffle = true
	tried := attempts(c)

	configFor := func(agent string) Config {
		cfg := agentConfig(agent)
		cfg.CommitDeadline = time.Duration(1+r.IntN(4)) * time.Second
		cfg.RecheckBase, cfg.RecheckMax = 100*time.Millisecond, time.Second
		if r.IntN(2) == 0 {
			cfg.IdleProbe = time.Duration(50+r.IntN(500)) * time.Millisecond
		}
		return cfg
	}
	writers := map[string]*Writer{}
	start := func(name string, fresh bool) {
		var w *Writer
		var err error
		if fresh {
			w, err = New(configFor(name), nil)
		} else {
			w, err = Recover(configFor(name))
		}
		if err != nil {
			t.Fatal(err)
		}
		writers[name] = w
		c.d.Add(name, w, r.Uint64())
		c.d.Start(name)
	}
	start("agent-a", true)
	start("agent-b", false)
	start("agent-c", false)

	hr := rand.New(rand.NewPCG(seed, 0xfa))
	c.store.SetHook(func(memory.Call) memory.Fault {
		if kind == 0 || hr.IntN(100) >= 12 {
			return memory.Fault{}
		}
		if fencingFaults[kind].name == "all of them" {
			return fencingFaults[1+hr.IntN(len(fencingFaults)-2)].f
		}
		return fencingFaults[kind].f
	})

	var acks []fencedAck
	var producers uint64
	pick := func() string { return fencingAgents[r.IntN(len(fencingAgents))] }
	for range 30 + r.IntN(50) {
		switch x := r.IntN(100); {
		case x < 40:
			producers++
			id := format.UUID{0x01, 0x95, 8: byte(producers >> 8), 15: byte(producers)}
			name := pick()
			acks = append(acks, fencedAck{ref: c.d.Call(name, Produce{Topic: "orders", Producer: id, Records: records(1, "f")}), agent: name, id: id})
		case x < 48:
			c.d.Call(pick(), TakeOver{})
		case x < 52:
			succ := pick()
			if r.IntN(3) == 0 {
				succ = ""
			}
			from := pick()
			if succ == from {
				succ = ""
			}
			c.d.Call(from, HandOff{Successor: succ, Force: r.IntN(2) == 0})
		case x < 56:
			c.d.Pause(pick())
		case x < 62:
			for _, n := range fencingAgents {
				c.d.Resume(n)
			}
		case x < 65:
			name := pick()
			c.d.Crash(name, func(core.Effect) bool { return r.IntN(2) == 0 })
			start(name, false)
		case x < 85:
			for range r.IntN(8) {
				c.d.Step()
			}
		default:
			c.d.Advance(time.Duration(r.IntN(400)) * time.Millisecond)
		}
	}

	c.store.ClearFaults()
	for _, n := range fencingAgents {
		c.d.Resume(n)
	}
	c.d.RunUntilIdle(5 * time.Minute)
	c.store.Flush()
	c.d.RunUntilIdle(5 * time.Minute)

	final, recs := replay(t, c.bucket())
	epochWriters(t, recs)
	outcomesHold(t, seed, tried, recs)
	type at struct {
		gen   uint64
		agent string
		count int
	}
	blocks := map[format.UUID]*at{}
	for _, rec := range recs {
		for _, e := range rec.Entries {
			for _, b := range e.Blocks {
				if blocks[b.Producer.ID] == nil {
					blocks[b.Producer.ID] = &at{gen: rec.Gen, agent: rec.Writer.Agent}
				}
				blocks[b.Producer.ID].count++
			}
		}
	}
	for _, b := range blocks {
		if b.count != 1 {
			t.Errorf("seed %d: a batch is in the chain %d times", seed, b.count)
		}
	}
	for _, a := range acks {
		got, ok := c.d.Reply(a.ref)
		if !ok {
			continue
		}
		res := got.(Result)
		if res.Code != core.Committed {
			continue
		}
		b := blocks[a.id]
		if b == nil {
			t.Errorf("seed %d: %s answered COMMITTED for a batch the chain does not hold", seed, a.agent)
			continue
		}
		if b.agent != a.agent {
			t.Errorf("seed %d: %s answered COMMITTED for a batch %s wrote at gen %d", seed, a.agent, b.agent, b.gen)
		}
	}
	for name, w := range writers {
		ph, _ := w.Phase()
		st := w.State()
		if ph == "serving" && st.Epoch() == final.Epoch && name != final.Owner {
			t.Errorf("seed %d: %s serves epoch %d, which %s owns", seed, name, final.Epoch, final.Owner)
		}
		if ph == "serving" && st.Epoch() > final.Epoch {
			t.Errorf("seed %d: %s serves epoch %d past the chain's %d", seed, name, st.Epoch(), final.Epoch)
		}
	}
	if testing.Verbose() {
		codes := map[core.Code]int{}
		for _, a := range acks {
			if got, ok := c.d.Reply(a.ref); ok {
				codes[got.(Result).Code]++
			}
		}
		t.Logf("seed %d: head %d epoch %d alerts %d outstanding %d codes %v", seed, final.Head, final.Epoch, len(c.d.Alerts()), c.d.Outstanding(), codes)
	}
	if kind == 0 {
		if n := len(c.d.Alerts()); n != 0 {
			t.Errorf("seed %d: %d alerts without faults, first %+v", seed, n, c.d.Alerts()[0])
		}
		if c.d.Outstanding() != 0 {
			t.Errorf("seed %d: %d requests never answered", seed, c.d.Outstanding())
		}
	}
}
