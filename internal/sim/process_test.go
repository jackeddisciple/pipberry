package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// toy puts "boot" on Start, then answers a get request with the outcome of
// a read and a wait request after a timer.
type toy struct {
	ids     core.IDs
	pending map[uint64]core.ClientRef
	results []store.Outcome
	busy    bool
}

type get struct{ key string }
type wait struct{ d time.Duration }

func newToy() *toy { return &toy{pending: map[uint64]core.ClientRef{}} }

func (m *toy) Handle(ev core.Event, _ env.Env) []core.Effect {
	if m.busy {
		panic("toy: handled re-entrantly")
	}
	m.busy = true
	defer func() { m.busy = false }()
	switch ev := ev.(type) {
	case core.Start:
		return []core.Effect{core.StorePut{ID: m.ids.Next(), Key: "boot", Body: []byte("x"), Cond: store.IfAbsent()}}
	case core.Request:
		id := m.ids.Next()
		m.pending[id] = ev.From
		switch b := ev.Body.(type) {
		case get:
			return []core.Effect{core.StoreGet{ID: id, Key: b.key}}
		case wait:
			return []core.Effect{core.SetTimer{ID: id, After: b.d}}
		}
	case core.StoreResult:
		m.results = append(m.results, ev.Outcome)
		if to, ok := m.pending[ev.ID]; ok {
			delete(m.pending, ev.ID)
			return []core.Effect{core.Reply{To: to, Body: ev.Outcome}}
		}
	case core.TimerFired:
		to := m.pending[ev.ID]
		delete(m.pending, ev.ID)
		return []core.Effect{core.Reply{To: to, Body: "woke"}}
	}
	return nil
}

type hostRig struct {
	*rig
	p      *Process
	alerts []string
}

func newHost(seed uint64, cfg StoreConfig) *hostRig {
	r := &hostRig{rig: newRig(seed, cfg)}
	r.p = NewProcess(r.s, "agent-a")
	r.p.Wire(Wiring{Store: r.st, Trace: r.tr, Entropy: r.e, Alert: func(node, machine string, a core.Alert) {
		r.alerts = append(r.alerts, node+"/"+machine+":"+string(a.Code))
	}})
	return r
}

func TestHostedMachineRunsUnchangedOnVirtualTime(t *testing.T) {
	r := newHost(1, DefaultStoreConfig())
	m := newToy()
	h := r.p.Host("toy", m)
	var got []any
	h.Call(get{key: "boot"}, func(b any) { got = append(got, b) })
	r.s.Run(func() bool { return len(got) == 1 }, Limits{})
	h.Call(wait{d: time.Second}, func(b any) { got = append(got, b) })
	start := r.s.Now()
	r.s.Run(nil, Limits{})
	if len(got) != 2 || got[1] != "woke" || r.s.Now()-start < time.Second {
		t.Fatalf("got %v after %v", got, r.s.Now()-start)
	}
	if got[0] != store.OK && got[0] != store.NotFound {
		t.Fatalf("get answered %v", got[0])
	}
	for _, want := range []string{"agent-a handle machine=toy ev=start", "agent-a effect machine=toy eff=put id=1 key=boot", "agent-a effect machine=toy eff=timer id=3"} {
		if !strings.Contains(r.tr.Text(), want) {
			t.Fatalf("trace lacks %q:\n%s", want, r.tr.Text())
		}
	}
}

func TestCrashedNodesWritesStillLandButNothingAnswersIt(t *testing.T) {
	cfg := DefaultStoreConfig()
	cfg.Put = Latency{Min: time.Second, Typical: time.Second}
	cfg.Get = cfg.Put
	r := newHost(1, cfg)
	m := newToy()
	h := r.p.Host("toy", m)
	answered := false
	h.Call(get{key: "boot"}, func(any) { answered = true })
	r.s.At(100*time.Millisecond, r.p.Crash)
	r.s.Run(nil, Limits{})
	if r.p.Up() || h.Live() || answered || len(m.results) != 0 {
		t.Fatalf("up %v live %v answered %v results %v", r.p.Up(), h.Live(), answered, m.results)
	}
	if !r.has("boot") {
		t.Fatal("the put sent before the crash never landed")
	}
	if !strings.Contains(r.tr.Text(), "agent-a crash inc=1") {
		t.Fatal("crash not traced")
	}
}

func TestPausedNodeLetsItsRequestsCompleteWithoutIt(t *testing.T) {
	r := newHost(1, DefaultStoreConfig())
	m := newToy()
	r.p.Host("toy", m)
	r.s.At(time.Microsecond, r.p.Pause)
	r.s.Run(func() bool { return r.st.InFlight() == 0 && r.s.Now() > time.Second }, Limits{})
	if !r.has("boot") || len(m.results) != 0 {
		t.Fatalf("paused: stored %v, machine saw %v", r.has("boot"), m.results)
	}
	r.p.Resume()
	r.s.Run(nil, Limits{})
	if len(m.results) != 1 || m.results[0] != store.OK {
		t.Fatalf("after resume %v", m.results)
	}
}

func TestSlowNodeStretchesProcessing(t *testing.T) {
	r := newHost(1, DefaultStoreConfig())
	r.p.Wire(Wiring{Store: r.st, Trace: r.tr, Entropy: r.e, Cost: time.Millisecond})
	r.p.Slow(10)
	var at []time.Duration
	for range 5 {
		r.p.Deliver(func() { at = append(at, r.s.Now()) })
	}
	r.s.Run(nil, Limits{})
	for i, d := range at {
		if d != time.Duration(i)*10*time.Millisecond {
			t.Fatalf("handled at %v", at)
		}
	}
	r.p.Slow(1)
	start := r.s.Now()
	r.p.Deliver(func() {})
	r.p.Deliver(func() { at = append(at, r.s.Now()-start) })
	r.s.Run(nil, Limits{})
	if got := at[len(at)-1]; got != 10*time.Millisecond+time.Millisecond {
		t.Fatalf("second event at %v", got)
	}
}

func TestBudgetRefusalsNeverReachTheStore(t *testing.T) {
	r := newHost(1, DefaultStoreConfig())
	r.p.Wire(Wiring{Store: r.st, Trace: r.tr, Entropy: r.e, Budget: store.Budget{ClassA: 1}})
	m := newToy()
	h := r.p.Host("toy", m)
	var got any
	r.s.Run(func() bool { return len(m.results) == 1 }, Limits{})
	h.Call(get{key: "x"}, func(b any) { got = b })
	r.s.Run(nil, Limits{})
	if got != store.NotFound || r.st.Ops() != 2 {
		t.Fatalf("got %v, store saw %d", got, r.st.Ops())
	}
	m2 := newToy()
	r.p.Host("toy2", m2)
	r.s.Run(nil, Limits{})
	if len(m2.results) != 1 || m2.results[0] != store.Exhausted || r.st.Ops() != 2 {
		t.Fatalf("refused put: %v, store saw %d", m2.results, r.st.Ops())
	}
}

func TestUnhostedMachineHearsNothingMore(t *testing.T) {
	r := newHost(2, DefaultStoreConfig())
	m := newToy()
	r.p.Host("toy", m)
	r.p.Unhost("toy")
	r.s.Run(nil, Limits{})
	if len(m.results) != 0 || r.p.Hosted("toy") != nil {
		t.Fatalf("results %v", m.results)
	}
}

var parts = []format.PartitionRef{{Topic: "orders", Partition: 0}}

type relay struct{ to core.ClientRef }

func (m *relay) Handle(ev core.Event, _ env.Env) []core.Effect {
	switch ev := ev.(type) {
	case core.Request:
		m.to = ev.From
		return []core.Effect{core.Ask{ID: 7, Body: ev.Body}}
	case core.Answer:
		return []core.Effect{core.Reply{To: m.to, Body: ev.Body}}
	}
	return nil
}

func TestAMachineMayAskAnother(t *testing.T) {
	r := newHost(3, DefaultStoreConfig())
	w := r.p.w
	w.Route = func(body any) string {
		if _, ok := body.(wait); ok {
			return "toy"
		}
		return "nobody"
	}
	r.p.Wire(w)
	r.p.Host("toy", newToy())
	h := r.p.Host("relay", &relay{})
	var got []any
	h.Call(wait{time.Second}, func(a any) { got = append(got, a) })
	r.s.Run(nil, Limits{})
	if len(got) != 1 || got[0] != "woke" {
		t.Fatalf("heard %v", got)
	}
	text := string(r.tr.JSONL())
	for _, want := range []string{`"machine":"relay","eff":"ask","id":7,"body":"sim.wait"`, `"machine":"relay","ev":"answer","id":7,"body":"string"`} {
		if !strings.Contains(text, want) {
			t.Errorf("no %s in the trace", want)
		}
	}

	h.Call(get{"k"}, func(a any) { got = append(got, a) })
	h.Call(wait{time.Second}, func(a any) { got = append(got, a) })
	r.s.After(500*time.Millisecond, func() { r.p.Unhost("toy") })
	r.s.Run(nil, Limits{})
	if len(got) != 1 {
		t.Fatalf("heard %v from nobody", got[1:])
	}
}

func writerConfig(agent string) writer.Config {
	return writer.Config{Cluster: "sim", CG: "orders.g0", Agent: agent, Partitions: parts, MaxBatchDelay: 5 * time.Millisecond}
}

// A restart boots a new incarnation that recovers the group from the
// bucket and fences the one before it with an epoch change.
func TestRestartRunsRecovery(t *testing.T) {
	r := newHost(1, DefaultStoreConfig())
	var w *writer.Writer
	r.p.Boot(func() {
		var err error
		if w, err = writer.Recover(writerConfig("agent-a")); err != nil {
			t.Fatal(err)
		}
		r.p.Host("writer", w)
	})
	acked := 0
	for i := range 5 {
		r.s.At(time.Duration(i)*100*time.Millisecond+time.Second, func() {
			r.p.Hosted("writer").Call(writer.Produce{Topic: "orders", Producer: format.UUID{1, 2, 3}, Seq: uint64(i),
				Records: []format.Record{{Value: []byte("v")}}}, func(b any) {
				if b.(writer.Result).Code == core.Committed {
					acked++
				}
			})
		})
	}
	r.s.Run(func() bool { return acked == 5 }, Limits{Time: time.Minute})
	before := w.State()
	r.p.Crash()
	r.s.At(r.s.Now()+time.Second, r.p.Restart)
	r.s.Run(func() bool {
		ph, _ := w.Phase()
		return ph == "serving" && w.State().Epoch() == 2
	}, Limits{Time: r.s.Now() + time.Minute})
	after := w.State()
	if acked != 5 || after.Epoch() != 2 || after.Head() != before.Head()+1 || r.p.Incarnation() != 2 {
		t.Fatalf("acked %d, before head %d epoch %d, after head %d epoch %d, inc %d", acked, before.Head(), before.Epoch(), after.Head(), after.Epoch(), r.p.Incarnation())
	}
	if p, _ := after.Partition(parts[0]); p.Next != 5 {
		t.Fatalf("next offset %d", p.Next)
	}
	if !strings.Contains(r.tr.Text(), "agent-a restart inc=2") || len(r.alerts) != 0 {
		t.Fatalf("alerts %v", r.alerts)
	}
}
