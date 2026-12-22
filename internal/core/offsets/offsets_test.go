package offsets

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

var billing = format.OffsetChain{Group: "billing", Topic: "orders", Partition: 2}

type world struct {
	t *testing.T
	d *coretest.Driver
	s *memory.Store
}

func newWorld(t *testing.T, nodes ...string) *world {
	clock := env.NewManual(1)
	s := memory.New(memory.Config{Clock: clock})
	w := &world{t: t, d: coretest.New(s, clock, 7), s: s}
	w.d.Record = true
	for i, n := range nodes {
		w.add(n, Config{}, uint64(i+1))
	}
	return w
}

func (w *world) add(node string, cfg Config, seed uint64) {
	w.t.Helper()
	cfg.Cluster, cfg.Agent = "c1", "agent-"+node
	m, err := New(cfg)
	if err != nil {
		w.t.Fatal(err)
	}
	w.d.Add(node, m, seed)
	w.d.Start(node)
}

func (w *world) result(ref core.ClientRef) Result {
	w.t.Helper()
	r, ok := w.d.Reply(ref)
	if !ok {
		w.t.Fatal("no reply")
	}
	return r.(Result)
}

func (w *world) want(node string, body any, code core.Code) Result {
	w.t.Helper()
	ref := w.d.Call(node, body)
	w.d.RunUntilIdle(5 * time.Minute)
	r := w.result(ref)
	if r.Code != code {
		w.t.Fatalf("%+v answered %v (%s), want %v", body, r.Code, r.Reason, code)
	}
	return r
}

// calls counts the store effects a function causes, as "2 get 1 put".
func (w *world) calls(fn func()) string {
	n := len(w.d.Log())
	fn()
	var gets, puts int
	for _, e := range w.d.Log()[n:] {
		for _, eff := range e.Effects {
			switch eff.(type) {
			case core.StoreGet:
				gets++
			case core.StorePut:
				puts++
			case core.StoreList:
				w.t.Fatal("offsets are never listed")
			}
		}
	}
	return fmt.Sprintf("%d get %d put", gets, puts)
}

func (w *world) wantCalls(want string, fn func()) {
	w.t.Helper()
	if got := w.calls(fn); got != want {
		w.t.Fatalf("took %s, want %s", got, want)
	}
}

// chain decodes what the store holds, checking that it is one linked chain.
func (w *world) chain(id format.OffsetChain) []*format.OffsetCommit {
	w.t.Helper()
	files := w.s.Snapshot()
	var out []*format.OffsetCommit
	var prev []byte
	for gen := uint64(1); files[id.Key(gen)] != nil; gen++ {
		raw := files[id.Key(gen)]
		c, err := format.DecodeOffsetCommit(raw)
		if err != nil || c.Gen != gen || c.Chain() != id || gen > 1 && c.Prev.SHA256 != format.SumSHA256(prev) {
			w.t.Fatalf("gen %d: %s: %v", gen, raw, err)
		}
		out, prev = append(out, c), raw
	}
	for key := range files {
		if c, gen, err := format.ParseOffsetKey(key); err == nil && c == id && gen > uint64(len(out)) {
			w.t.Fatalf("%s is past a hole at gen %d", key, len(out)+1)
		}
	}
	return out
}

func on(gen uint64) *uint64 { return &gen }

func commit(offset uint64, member string, base *uint64) Commit {
	return Commit{Chain: billing, Offset: offset, Member: member, On: base}
}

func TestCommitThenRead(t *testing.T) {
	w := newWorld(t, "a", "b")
	if r := w.want("a", Read{Chain: billing}, core.OK); r.Commit != nil {
		t.Fatalf("a group that never committed has %+v", r.Commit)
	}
	first := w.want("a", Commit{Chain: billing, Offset: 10, Member: "m1", Metadata: "x", On: on(0)}, core.OK)
	if c := first.Commit; c.Gen != 1 || c.Offset != 10 || c.Member != "m1" || c.Metadata != "x" || c.Agent != "agent-a" || c.Cluster != "c1" {
		t.Fatalf("committed %+v", c)
	}
	w.want("a", commit(20, "m1", on(1)), core.OK)
	for _, n := range []string{"a", "b"} {
		if r := w.want(n, Read{Chain: billing}, core.OK); r.Commit.Gen != 2 || r.Commit.Offset != 20 {
			t.Fatalf("%s reads %+v", n, r.Commit)
		}
	}
	// Going back is the group's own business.
	w.want("b", commit(5, "m1", on(2)), core.OK)
	if r := w.want("a", Read{Chain: billing}, core.OK); r.Commit.Offset != 5 {
		t.Fatalf("a reads %+v after b committed", r.Commit)
	}
	if n := len(w.chain(billing)); n != 3 {
		t.Fatalf("%d generations", n)
	}
	other := billing
	other.Partition = 3
	if r := w.want("a", Read{Chain: other}, core.OK); r.Commit != nil {
		t.Fatalf("partition 3 reads %+v", r.Commit)
	}
}

func TestRequestsCostWhatTheyShould(t *testing.T) {
	w := newWorld(t, "a", "b", "c", "d")
	w.wantCalls("0 get 1 put", func() { w.want("a", commit(1, "m", on(0)), core.OK) })
	for i := uint64(1); i < 100; i++ {
		w.wantCalls("0 get 1 put", func() { w.want("a", commit(1+i, "m", on(i)), core.OK) })
	}
	w.wantCalls("1 get 0 put", func() { w.want("a", Read{Chain: billing}, core.OK) })
	// Steps of 1, 2, 4 ... 64 end at 127, then 6 halvings down from there.
	w.wantCalls("13 get 0 put", func() {
		if r := w.want("b", Read{Chain: billing}, core.OK); r.Commit.Gen != 100 {
			t.Fatalf("found gen %d", r.Commit.Gen)
		}
	})
	w.wantCalls("1 get 1 put", func() { w.want("c", commit(101, "m", on(100)), core.OK) })
	w.wantCalls("1 get 1 put", func() { w.want("c", commit(102, "m", nil), core.OK) })
	w.wantCalls("0 get 0 put", func() { w.want("d", Commit{Chain: billing, Offset: 1}, core.InvalidRequest) })
}

func TestTheHeadIsFoundAtEveryLength(t *testing.T) {
	w := newWorld(t, "a")
	for n := range uint64(70) {
		w.add(fmt.Sprintf("r%d", n), Config{}, n)
		r := w.want(fmt.Sprintf("r%d", n), Read{Chain: billing}, core.OK)
		if n == 0 && r.Commit != nil || n > 0 && (r.Commit == nil || r.Commit.Gen != n) {
			t.Fatalf("with %d generations a reader found %+v", n, r.Commit)
		}
		w.want("a", commit(n, "m", on(n)), core.OK)
	}
}

func TestTwoMembersOnOnePartitionConflict(t *testing.T) {
	w := newWorld(t, "a", "b")
	w.want("a", commit(10, "m1", on(0)), core.OK)
	r := w.want("b", commit(12, "m2", on(0)), core.OffsetConflict)
	if r.Commit.Member != "m1" || r.Commit.Gen != 1 || !strings.Contains(r.Reason, "m1") {
		t.Fatalf("conflict says %+v %q", r.Commit, r.Reason)
	}
	w.want("b", commit(12, "m2", on(1)), core.OK)
	// Agent a still remembers gen 1 as the newest; the store says otherwise.
	if r := w.want("a", commit(11, "m1", on(1)), core.OffsetConflict); r.Commit.Member != "m2" || r.Commit.Gen != 2 {
		t.Fatalf("conflict says %+v", r.Commit)
	}
	if r := w.want("a", commit(11, "m1", on(9)), core.OffsetConflict); r.Commit.Gen != 2 {
		t.Fatalf("a base that does not exist answers %+v", r.Commit)
	}
	if n := len(w.chain(billing)); n != 2 {
		t.Fatalf("%d generations", n)
	}
}

func TestARepeatedCommitIsRecognized(t *testing.T) {
	w := newWorld(t, "a", "b")
	c := commit(10, "m1", on(0))
	w.want("a", c, core.OK)
	for _, n := range []string{"a", "b"} {
		if r := w.want(n, c, core.OK); r.Commit.Gen != 1 {
			t.Fatalf("%s: retry answered %+v", n, r.Commit)
		}
	}
	for i := uint64(1); i < 5; i++ {
		w.want("b", commit(10+i, "m2", on(i)), core.OK)
	}
	// Others committed since. This one did land, at gen 1.
	if r := w.want("a", c, core.OK); r.Commit.Gen != 1 || r.Commit.Member != "m1" {
		t.Fatalf("late retry answered %+v", r.Commit)
	}
	w.want("a", Commit{Chain: billing, Offset: 10, Member: "m1", Metadata: "other", On: on(0)}, core.OffsetConflict)
	// The same position again, on top of itself or of whatever is newest, writes nothing.
	w.want("b", commit(14, "m2", on(5)), core.OK)
	w.want("b", commit(14, "m2", nil), core.OK)
	if n := len(w.chain(billing)); n != 5 {
		t.Fatalf("%d generations", n)
	}
}

func TestACommitWithoutABaseGoesOnTop(t *testing.T) {
	w := newWorld(t, "a", "b")
	w.want("a", commit(1, "m1", nil), core.OK)
	w.want("b", commit(2, "m2", nil), core.OK)
	// Both race for the same slot; the loser takes the next one.
	x, y := w.d.Call("a", commit(3, "m1", nil)), w.d.Call("b", commit(4, "m2", nil))
	w.d.RunUntilIdle(time.Minute)
	if rx, ry := w.result(x), w.result(y); rx.Code != core.OK || ry.Code != core.OK || rx.Commit.Gen == ry.Commit.Gen {
		t.Fatalf("%+v %+v", rx, ry)
	}
	if n := len(w.chain(billing)); n != 4 {
		t.Fatalf("%d generations", n)
	}
}

func TestLostAnswersAreSettled(t *testing.T) {
	key := billing.Key(1)
	for name, tc := range map[string]struct {
		rules []memory.Rule
		code  core.Code
		gens  int
	}{
		"landed, answer lost":        {[]memory.Rule{{Op: store.OpPut, Key: key, Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}}}, core.OK, 1},
		"never landed":               {[]memory.Rule{{Op: store.OpPut, Key: key, Times: 3, Fault: memory.Fault{Reject: store.Transient}}}, core.OK, 1},
		"lands late":                 {[]memory.Rule{{Op: store.OpPut, Key: key, Times: 1, Fault: memory.Fault{Delay: time.Second}}}, core.OK, 1},
		"conflict then free":         {[]memory.Rule{{Op: store.OpPut, Key: key, Times: 1, Fault: memory.Fault{Reject: store.Conflict}}}, core.OK, 1},
		"read back fails for a time": {[]memory.Rule{{Op: store.OpPut, Key: key, Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}}, {Op: store.OpGet, Key: key, Times: 4, Fault: memory.Fault{Reject: store.Throttled}}}, core.OK, 1},
		"store stays down":           {[]memory.Rule{{Op: store.OpPut, Key: key, Fault: memory.Fault{Reject: store.Transient}}}, core.UnknownResult, 0},
		"landed, never confirmed":    {[]memory.Rule{{Op: store.OpPut, Key: key, Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}}, {Op: store.OpGet, Fault: memory.Fault{Reject: store.Transient}}}, core.UnknownResult, 1},
		"refused":                    {[]memory.Rule{{Op: store.OpPut, Key: key, Fault: memory.Fault{Reject: store.Fatal}}}, core.Unavailable, 0},
		"over budget":                {[]memory.Rule{{Op: store.OpPut, Key: key, Fault: memory.Fault{Reject: store.Exhausted}}}, core.Unavailable, 0},
		"lost, then refused":         {[]memory.Rule{{Op: store.OpPut, Key: key, Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}}, {Op: store.OpPut, Key: key, Fault: memory.Fault{Reject: store.Fatal}}}, core.UnknownResult, 1},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, "a")
			for _, r := range tc.rules {
				w.s.Inject(r)
			}
			r := w.want("a", commit(7, "m", on(0)), tc.code)
			if got := len(w.chain(billing)); got != tc.gens {
				t.Fatalf("%d generations after %v (%s)", got, r.Code, r.Reason)
			}
			if tc.code != core.OK && r.Reason == "" {
				t.Fatal("no reason")
			}
		})
	}
}

// A commit whose answer was lost sends the same bytes again: if someone
// else took the slot in between, it did not land and says so.
func TestARetryNeverMovesToAnotherSlot(t *testing.T) {
	w := newWorld(t, "a", "b")
	w.s.Inject(memory.Rule{Op: store.OpPut, Key: billing.Key(1), Times: 1, Fault: memory.Fault{Reject: store.Transient}})
	ref := w.d.Call("a", commit(7, "m1", on(0)))
	w.d.Settle()
	other := w.d.Call("b", commit(8, "m2", on(0)))
	w.d.RunUntilIdle(time.Minute)
	if r := w.result(other); r.Code != core.OK {
		t.Fatalf("b: %+v", r)
	}
	if r := w.result(ref); r.Code != core.OffsetConflict || r.Commit.Member != "m2" {
		t.Fatalf("a: %+v", r)
	}
	var bodies []string
	for _, e := range w.d.Log() {
		for _, eff := range e.Effects {
			if p, ok := eff.(core.StorePut); ok && e.Node == "a" {
				bodies = append(bodies, p.Key+string(p.Body))
				if p.Cond != store.IfAbsent() {
					t.Fatalf("%s was not created if absent", p.Key)
				}
			}
		}
	}
	if len(bodies) != 2 || bodies[0] != bodies[1] {
		t.Fatalf("a sent %q", bodies)
	}
}

func TestOneChainDoesNotHoldUpAnother(t *testing.T) {
	w := newWorld(t, "a")
	w.s.Inject(memory.Rule{Prefix: "groups/billing/", Fault: memory.Fault{Reject: store.Transient}})
	stuck := []core.ClientRef{w.d.Call("a", commit(1, "m", on(0))), w.d.Call("a", Read{Chain: billing})}
	other := format.OffsetChain{Group: "search", Topic: "orders", Partition: 2}
	ref := w.d.Call("a", Commit{Chain: other, Offset: 3, Member: "m", On: on(0)})
	w.d.Settle()
	if r := w.result(ref); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	w.d.RunUntilIdle(5 * time.Minute)
	for i, want := range []core.Code{core.UnknownResult, core.Unavailable} {
		if r := w.result(stuck[i]); r.Code != want {
			t.Fatalf("stuck request %d: %+v", i, r)
		}
	}
}

func TestWaitingReadsShareOneLook(t *testing.T) {
	w := newWorld(t, "a")
	w.want("a", commit(1, "m", on(0)), core.OK)
	w.wantCalls("2 get 0 put", func() {
		var refs []core.ClientRef
		for range 50 {
			refs = append(refs, w.d.Call("a", Read{Chain: billing}))
		}
		w.d.RunUntilIdle(time.Minute)
		for _, ref := range refs {
			if r := w.result(ref); r.Code != core.OK || r.Commit.Gen != 1 {
				t.Fatalf("%+v", r)
			}
		}
	})
}

func TestTheQueueAndTheCacheAreBounded(t *testing.T) {
	w := newWorld(t)
	w.add("a", Config{MaxQueue: 2, MaxChains: 3}, 1)
	var refs []core.ClientRef
	for i := range uint64(4) {
		refs = append(refs, w.d.Call("a", commit(i, "m", nil)))
	}
	if r := w.result(refs[3]); r.Code != core.Unavailable {
		t.Fatalf("over the queue limit: %+v", r)
	}
	w.d.RunUntilIdle(time.Minute)
	for _, ref := range refs[:3] {
		if r := w.result(ref); r.Code != core.OK {
			t.Fatalf("%+v", r)
		}
	}
	m, err := New(Config{Cluster: "c1", Agent: "agent-x", MaxChains: 3})
	if err != nil {
		t.Fatal(err)
	}
	w.d.Add("x", m, 9)
	at := func(p uint32) format.OffsetChain {
		return format.OffsetChain{Group: "g", Topic: "t", Partition: p}
	}
	for p := range uint32(10) {
		w.want("x", Commit{Chain: at(p), Offset: 1, Member: "m", On: on(0)}, core.OK)
		w.want("x", Read{Chain: at(0)}, core.OK)
	}
	if len(m.chains) != 3 || m.chains[at(0)] == nil || m.chains[at(9)] == nil {
		t.Fatalf("remembers %d chains", len(m.chains))
	}
	w.want("x", Commit{Chain: at(4), Offset: 2, Member: "m", On: on(1)}, core.OK)
}

func TestABrokenChainIsNotServed(t *testing.T) {
	good := func(mutate func(*format.OffsetCommit)) []byte {
		c := &format.OffsetCommit{Format: 1, Cluster: "c1", Group: "billing", Topic: "orders", Partition: 2, Gen: 1, Offset: 4, Member: "m", Agent: "agent-z"}
		mutate(c)
		b, err := format.EncodeOffsetCommit(c)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	for name, body := range map[string][]byte{
		"not json":          []byte("nope"),
		"another cluster":   good(func(c *format.OffsetCommit) { c.Cluster = "c2" }),
		"another partition": good(func(c *format.OffsetCommit) { c.Partition = 1 }),
		"another gen":       good(func(c *format.OffsetCommit) { c.Gen, c.Prev = 2, &format.PrevLink{Gen: 1} }),
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, "a")
			if r := w.s.Put(t.Context(), store.PutRequest{Key: billing.Key(1), Body: body, Cond: store.IfAbsent()}); r.Outcome != store.OK {
				t.Fatal(r)
			}
			w.want("a", Read{Chain: billing}, core.Unavailable)
			w.want("a", commit(5, "m", nil), core.Unavailable)
			w.want("a", commit(5, "m", on(0)), core.UnknownResult)
			if a := w.d.Alerts(); len(a) != 3 || a[0].Code != core.AlertCorruptChain || a[0].Objects[0].Key != billing.Key(1) {
				t.Fatalf("alerts %+v", a)
			}
		})
	}
	t.Run("another history", func(t *testing.T) {
		w := newWorld(t, "a")
		w.want("a", commit(1, "m", on(0)), core.OK)
		next := good(func(c *format.OffsetCommit) {
			c.Gen, c.Prev = 2, &format.PrevLink{Gen: 1, SHA256: format.SumSHA256([]byte("x"))}
		})
		w.s.Put(t.Context(), store.PutRequest{Key: billing.Key(2), Body: next, Cond: store.IfAbsent()})
		w.want("a", Read{Chain: billing}, core.Unavailable)
	})
}

// A store that answers 412 and then 404, or loses a generation, broke its
// contract. Nothing is claimed about the commit and an operator hears of it.
func TestAStoreThatBreaksItsContractIsReported(t *testing.T) {
	gone := func(node string, eff core.Effect) (store.Result, bool) {
		g, ok := eff.(core.StoreGet)
		return store.Result{Outcome: store.NotFound}, ok && node == "b" && g.Key == billing.Key(1)
	}
	w := newWorld(t, "a", "b")
	w.want("a", commit(1, "m1", on(0)), core.OK)
	w.d.Intercept = gone
	w.want("b", commit(2, "m2", on(0)), core.UnknownResult)
	w.d.Intercept = nil
	for i := uint64(1); i < 4; i++ {
		w.want("b", commit(1+i, "m2", on(i)), core.OK)
	}
	w.d.Intercept = gone
	w.want("b", commit(9, "m1", on(0)), core.Unavailable)
	a := w.d.Alerts()
	if len(a) != 2 || a[0].Code != core.AlertReadAfterWrite || a[1].Code != core.AlertImpossible {
		t.Fatalf("alerts %+v", a)
	}
}

func TestBadRequests(t *testing.T) {
	w := newWorld(t, "a")
	long := commit(1, "m", nil)
	long.Metadata = strings.Repeat("x", format.MaxOffsetMetadata+1)
	for name, body := range map[string]any{
		"group": Read{Chain: format.OffsetChain{Group: "a/b", Topic: "t"}}, "topic": Commit{Chain: format.OffsetChain{Group: "g"}, Member: "m"},
		"member": commit(1, "", nil), "metadata": long, "type": 7,
	} {
		if r := w.want("a", body, core.InvalidRequest); r.Reason == "" {
			t.Errorf("%s: no reason", name)
		}
	}
	for _, cfg := range []Config{{Cluster: "c"}, {Agent: "a"}, {Cluster: "c 1", Agent: "a"}} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%+v accepted", cfg)
		}
	}
}
