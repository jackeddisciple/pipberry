package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

type rig struct {
	s  *Scheduler
	e  *Entropy
	tr *Trace
	st *Store
}

func newRig(seed uint64, cfg StoreConfig) *rig {
	e := NewEntropy(seed)
	s := NewScheduler(e.Stream("sched/ties"))
	tr := NewTrace(s, true)
	return &rig{s: s, e: e, tr: tr, st: NewStore(s, e, tr, cfg)}
}

func create(key, body string) core.StorePut {
	return core.StorePut{Key: key, Body: []byte(body), Cond: store.IfAbsent()}
}

func TestStoreAppliesAfterLatencyAndAnswersLater(t *testing.T) {
	r := newRig(1, DefaultStoreConfig())
	var got store.Result
	var at time.Duration
	r.st.Do("agent-a", create("k/1", "v"), func(res store.Result) { got, at = res, r.s.Now() })
	if r.st.InFlight() != 1 {
		t.Fatalf("in flight %d", r.st.InFlight())
	}
	r.s.Run(func() bool { return r.st.InFlight() == 0 }, Limits{})
	applied := r.s.Now()
	if applied <= 0 || len(r.st.Memory().Snapshot()) != 1 {
		t.Fatalf("not applied at %v", applied)
	}
	r.s.Run(nil, Limits{})
	if got.Outcome != store.OK || at <= applied {
		t.Fatalf("answered %v at %v, applied at %v", got.Outcome, at, applied)
	}
	for _, want := range []string{"agent-a store.send op=put key=k/1", "store apply op=put key=k/1 n=1 outcome=ok", "agent-a store.reply n=1 outcome=ok"} {
		if !strings.Contains(r.tr.Text(), want) {
			t.Fatalf("trace lacks %q:\n%s", want, r.tr.Text())
		}
	}
}

func completion(seed uint64) string {
	r := newRig(seed, DefaultStoreConfig())
	var b strings.Builder
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		r.st.Do("agent-a", core.StoreGet{Key: k}, func(store.Result) { b.WriteString(k) })
	}
	r.s.Run(nil, Limits{})
	return b.String()
}

// Effects from one Handle call complete in any order, and a seed always
// picks the same one.
func TestCompletionOrderIsSeeded(t *testing.T) {
	seen := map[string]bool{}
	for seed := range uint64(40) {
		o := completion(seed)
		if len(o) != 5 || o != completion(seed) {
			t.Fatalf("seed %d: %q", seed, o)
		}
		seen[o] = true
	}
	if len(seen) < 10 {
		t.Fatalf("only %d completion orders", len(seen))
	}
}

func TestConcurrentCreatesAreDecidedWhenApplied(t *testing.T) {
	for seed := range uint64(50) {
		r := newRig(seed, DefaultStoreConfig())
		var outs []store.Outcome
		for _, body := range []string{"x", "y", "z"} {
			r.st.Do("agent-"+body, create("cg/g/log/2", body), func(res store.Result) { outs = append(outs, res.Outcome) })
		}
		r.s.Run(nil, Limits{})
		ok := 0
		for _, o := range outs {
			if o == store.OK {
				ok++
			} else if o != store.PreconditionFailed {
				t.Fatalf("seed %d: %v", seed, o)
			}
		}
		if ok != 1 || len(outs) != 3 {
			t.Fatalf("seed %d: %v", seed, outs)
		}
	}
}

func TestBrokenProfilesPassThrough(t *testing.T) {
	cfg := DefaultStoreConfig()
	cfg.Profile = memory.NonatomicCreate
	cfg.Put = Latency{Min: time.Millisecond, Typical: time.Millisecond}
	r := newRig(1, cfg)
	ok := 0
	for _, body := range []string{"x", "y"} {
		r.st.Do("agent-"+body, create("cg/g/log/2", body), func(res store.Result) {
			if res.Outcome == store.OK {
				ok++
			}
		})
	}
	r.s.Run(nil, Limits{})
	if ok != 2 {
		t.Fatalf("nonatomic-create let %d of 2 racing creates succeed", ok)
	}

	cfg = DefaultStoreConfig()
	cfg.Profile = memory.ListLag
	cfg.MaxLag = time.Hour
	r = newRig(1, cfg)
	r.st.Do("agent-a", create("cg/g/log/1", "x"), func(store.Result) {})
	r.s.Run(nil, Limits{})
	var listed []string
	var got store.Outcome
	r.st.Do("agent-a", core.StoreList{Prefix: "cg/g/log/"}, func(res store.Result) { listed = res.Keys() })
	r.st.Do("agent-a", core.StoreGet{Key: "cg/g/log/1"}, func(res store.Result) { got = res.Outcome })
	r.s.Run(nil, Limits{})
	if len(listed) != 0 || got != store.OK {
		t.Fatalf("list-lag listed %v and got %v", listed, got)
	}
}

// Past the timeout the caller hears ambiguous, once; the request still
// lands, as one already on the wire would.
func TestTimeoutAnswersAmbiguousAndTheWriteStillLands(t *testing.T) {
	cfg := DefaultStoreConfig()
	cfg.Timeout = 100 * time.Millisecond
	cfg.Put = Latency{Min: time.Second, Typical: time.Second}
	r := newRig(1, cfg)
	var outs []store.Outcome
	var at time.Duration
	r.st.Do("agent-a", create("k", "v"), func(res store.Result) { outs, at = append(outs, res.Outcome), r.s.Now() })
	r.s.Run(nil, Limits{})
	if len(outs) != 1 || outs[0] != store.Ambiguous || at != 100*time.Millisecond {
		t.Fatalf("answers %v at %v", outs, at)
	}
	if string(r.st.Memory().Snapshot()["k"]) != "v" || r.st.InFlight() != 0 {
		t.Fatal("the timed out write never landed")
	}
	if !strings.Contains(r.tr.Text(), "agent-a store.timeout n=1") {
		t.Fatalf("trace:\n%s", r.tr.Text())
	}
}

func TestLatencyStaysInItsBoundsAndGrowsWithSize(t *testing.T) {
	l := Latency{Min: 10 * time.Millisecond, Typical: 20 * time.Millisecond, Max: time.Second, Tail: Percent(5)}
	s := NewEntropy(1).Stream("t")
	tail := 0
	for range 10000 {
		d := l.Draw(s)
		if d < l.Min || d > l.Max {
			t.Fatalf("draw %v", d)
		}
		if d > l.Typical {
			tail++
		}
	}
	if tail < 300 || tail > 700 {
		t.Fatalf("tail drawn %d times in 10000 at 5%%", tail)
	}

	cfg := DefaultStoreConfig()
	cfg.Put = Latency{Min: time.Millisecond, Typical: time.Millisecond}
	cfg.PerMiB = 10 * time.Millisecond
	r := newRig(1, cfg)
	var small, big time.Duration
	r.st.Do("a", create("s", "x"), func(store.Result) { small = r.s.Now() })
	r.s.Run(nil, Limits{})
	start := r.s.Now()
	r.st.Do("a", core.StorePut{Key: "b", Body: make([]byte, 4<<20), Cond: store.IfAbsent()}, func(store.Result) { big = r.s.Now() - start })
	r.s.Run(nil, Limits{})
	if small < time.Millisecond || small > time.Millisecond+10*time.Nanosecond || big != time.Millisecond+40*time.Millisecond {
		t.Fatalf("small %v big %v", small, big)
	}
}

func TestAWriteThatLandsAfterANewerOneIsLate(t *testing.T) {
	const key = "agents/a.json"
	r := newRig(1, DefaultStoreConfig())
	put := func(body string) {
		r.st.Do("agent-a", core.StorePut{ID: 1, Key: key, Body: []byte(body), Cond: store.Unconditional()}, func(store.Result) {})
	}
	r.st.SetFaults(StoreFaults{MaxApplyDelay: time.Minute, Rules: []StoreRule{{Kind: DelayedApply, P: Percent(100), Op: store.OpPut}}})
	put("old")
	r.s.Run(func() bool { return r.st.Faults() == 1 }, Limits{})
	r.st.SetFaults(StoreFaults{})
	put("new")
	for i, want := range []struct {
		body string
		late bool
	}{{"new", false}, {"old", true}, {"newest", false}} {
		if want.body == "newest" {
			put(want.body)
		}
		left := r.st.InFlight() - 1
		r.s.Run(func() bool { return r.st.InFlight() == left }, Limits{})
		if got := string(r.st.Memory().Snapshot()[key]); got != want.body || r.st.Late(key) != want.late {
			t.Fatalf("landing %d: holds %q, late %v, want %+v", i, got, r.st.Late(key), want)
		}
	}
}
