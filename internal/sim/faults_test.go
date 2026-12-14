package sim

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func faulty(seed uint64, f StoreFaults) *rig {
	cfg := DefaultStoreConfig()
	cfg.Timeout = time.Second
	cfg.Faults = f
	return newRig(seed, cfg)
}

func always(kind FaultKind) StoreFaults {
	return StoreFaults{Rules: []StoreRule{{Kind: kind, P: Certain}}}
}

// do sends eff and runs until it is answered and every write has landed.
func (r *rig) do(eff core.Effect) store.Result {
	var got *store.Result
	r.st.Do("agent-a", eff, func(res store.Result) { got = &res })
	r.s.Run(func() bool { return got != nil && r.st.InFlight() == 0 }, Limits{Time: r.s.Now() + 10*time.Minute})
	if got == nil {
		panic("never answered")
	}
	return *got
}

func (r *rig) has(key string) bool {
	_, ok := r.st.Memory().Snapshot()[key]
	return ok
}

func (r *rig) traced(t *testing.T, want string) {
	t.Helper()
	if !strings.Contains(r.tr.Text(), want) {
		t.Fatalf("trace lacks %q:\n%s", want, r.tr.Text())
	}
}

func TestLostReplyAppliesAndTimesOut(t *testing.T) {
	r := faulty(1, always(LostReply))
	if res := r.do(create("k", "v")); res.Outcome != store.Ambiguous || !r.has("k") {
		t.Fatalf("%v, stored %v", res.Outcome, r.has("k"))
	}
	r.traced(t, "store fault kind=lost_reply n=1")
}

func TestDelayedApplyLandsAfterTheTimeoutWithPreconditionsThen(t *testing.T) {
	f := always(DelayedApply)
	f.Rules[0].Match = "late"
	r := faulty(2, f)
	var res store.Result
	var at time.Duration
	r.st.Do("agent-a", create("late", "old"), func(x store.Result) { res, at = x, r.s.Now() })
	r.s.Run(func() bool { return at > 0 }, Limits{})
	if res.Outcome != store.Ambiguous || r.has("late") || r.st.InFlight() != 1 {
		t.Fatalf("at the timeout: %v stored %v in flight %d", res.Outcome, r.has("late"), r.st.InFlight())
	}
	// Healing stops new faults but not a write already on the wire.
	r.st.SetFaults(StoreFaults{})
	r.st.Do("agent-b", create("late", "new"), func(store.Result) {})
	r.s.Run(nil, Limits{})
	if got := string(r.st.Memory().Snapshot()["late"]); got != "new" {
		t.Fatalf("the delayed create overwrote a newer one: %q", got)
	}
	if r.s.Now() > at+2*time.Minute+time.Second {
		t.Fatalf("landed at %v, more than 120s past the timeout at %v", r.s.Now(), at)
	}
	r.traced(t, "store fault kind=delayed_apply n=1")
	r.traced(t, "store apply op=put key=late n=1 outcome=precondition_failed")
}

func TestErrorsBeforeAndAfterTheApply(t *testing.T) {
	for _, c := range []struct {
		kind    FaultKind
		applied bool
	}{{ErrorBefore, false}, {ErrorAfter, true}} {
		for seed := range uint64(20) {
			r := faulty(seed, always(c.kind))
			res := r.do(create("k", "v"))
			if res.Outcome != store.Transient && res.Outcome != store.Throttled {
				t.Fatalf("%v: %v", c.kind, res.Outcome)
			}
			if r.has("k") != c.applied {
				t.Fatalf("%v: applied %v", c.kind, r.has("k"))
			}
			r.traced(t, "store fault kind="+c.kind.String())
		}
	}
}

func TestConflictsHitConditionalPutsOnly(t *testing.T) {
	for _, c := range []struct {
		kind    FaultKind
		applied bool
	}{{ConflictBefore, false}, {ConflictAfter, true}} {
		r := faulty(1, always(c.kind))
		if res := r.do(create("k", "v")); res.Outcome != store.Conflict || r.has("k") != c.applied {
			t.Fatalf("%v: %v applied %v", c.kind, res.Outcome, r.has("k"))
		}
		if res := r.do(core.StoreGet{Key: "k"}); res.Outcome == store.Conflict {
			t.Fatalf("%v hit a read", c.kind)
		}
	}
}

func TestHangNeverAppliesOrAnswers(t *testing.T) {
	r := faulty(1, always(Hang))
	if res := r.do(create("k", "v")); res.Outcome != store.Ambiguous || r.has("k") {
		t.Fatalf("%v applied %v", res.Outcome, r.has("k"))
	}
	r.traced(t, "store fault kind=hang n=1")
}

func TestCorruptionFlipsOneBitOfAReadOnly(t *testing.T) {
	f := always(Corrupt)
	f.Rules[0].Op = store.OpGet
	r := faulty(1, f)
	body := bytes.Repeat([]byte{0xa5}, 64)
	r.do(core.StorePut{Key: "k", Body: body, Cond: store.IfAbsent()})
	res := r.do(core.StoreGet{Key: "k"})
	diff := 0
	for i := range body {
		for x := res.Body[i] ^ body[i]; x != 0; x &= x - 1 {
			diff++
		}
	}
	if res.Outcome != store.OK || diff != 1 {
		t.Fatalf("%v with %d bits flipped", res.Outcome, diff)
	}
	if !bytes.Equal(r.st.Memory().Snapshot()["k"], body) {
		t.Fatal("stored bytes changed")
	}
	r.traced(t, "store fault kind=corrupt n=2")
}

func TestRulesMatchByOpAndKey(t *testing.T) {
	r := faulty(1, StoreFaults{Rules: []StoreRule{{Kind: ErrorBefore, P: Certain, Op: store.OpPut, Match: "/log/"}}})
	if res := r.do(create("cg/g/log/1", "x")); res.Outcome == store.OK {
		t.Fatal("matching put not faulted")
	}
	if res := r.do(create("seg/a", "x")); res.Outcome != store.OK {
		t.Fatalf("other key faulted: %v", res.Outcome)
	}
	if res := r.do(core.StoreGet{Key: "cg/g/log/1"}); res.Outcome != store.NotFound {
		t.Fatalf("get faulted: %v", res.Outcome)
	}
}

func TestThrottlingSlowsDownABusyPrefix(t *testing.T) {
	r := faulty(1, StoreFaults{ThrottleRate: 5})
	var outs []store.Outcome
	for i := range 10 {
		r.st.Do("agent-a", create(fmt.Sprintf("cg/g/log/%d", i), "x"), func(res store.Result) { outs = append(outs, res.Outcome) })
	}
	var other store.Outcome
	r.st.Do("agent-a", create("seg/x", "x"), func(res store.Result) { other = res.Outcome })
	r.s.Run(nil, Limits{})
	count := map[store.Outcome]int{}
	for _, o := range outs {
		count[o]++
	}
	ok, slow := count[store.OK], count[store.Throttled]
	if ok != 5 || slow != 5 || other != store.OK || len(r.st.Memory().Snapshot()) != 6 {
		t.Fatalf("ok %d throttled %d other %v stored %d", ok, slow, other, len(r.st.Memory().Snapshot()))
	}
	r.s.At(r.s.Now()+time.Second, func() {})
	r.s.Run(nil, Limits{})
	if res := r.do(create("cg/g/log/x", "x")); res.Outcome != store.OK {
		t.Fatalf("still throttled a second later: %v", res.Outcome)
	}
	r.traced(t, "store fault kind=throttle")
}

func TestOutageWindowsFailOrHangEveryOp(t *testing.T) {
	for _, kind := range []WindowKind{OutageFail, OutageHang} {
		r := faulty(1, StoreFaults{Windows: []Window{{Kind: kind, From: time.Second, Until: 10 * time.Second}}})
		if res := r.do(create("before", "x")); res.Outcome != store.OK {
			t.Fatalf("%v before: %v", kind, res.Outcome)
		}
		r.s.At(2*time.Second, func() {})
		r.s.Run(nil, Limits{Time: 2 * time.Second})
		res := r.do(core.StoreGet{Key: "before"})
		want := store.Ambiguous
		if kind == OutageFail {
			want = res.Outcome
			if want != store.Transient && want != store.Throttled {
				t.Fatalf("fail outage answered %v", want)
			}
		}
		if res.Outcome != want || r.do(create("during", "x")).Outcome == store.OK || r.has("during") {
			t.Fatalf("%v during: %v", kind, res.Outcome)
		}
		r.s.At(11*time.Second, func() {})
		r.s.Run(nil, Limits{Time: 11 * time.Second})
		if res := r.do(create("after", "x")); res.Outcome != store.OK {
			t.Fatalf("%v after: %v", kind, res.Outcome)
		}
		r.traced(t, "store fault kind="+kind.String())
	}
}

// Under quorum loss the quorum-skip store stops evaluating preconditions,
// the MinIO bug class: a second create of one key succeeds.
func TestQuorumLossBreaksOnlyTheQuorumSkipProfile(t *testing.T) {
	for _, p := range []memory.Profile{memory.S3Strong, memory.QuorumSkip} {
		cfg := DefaultStoreConfig()
		cfg.Profile = p
		cfg.Faults = StoreFaults{Windows: []Window{{Kind: QuorumLoss, From: time.Second, Until: 2 * time.Second}}}
		r := newRig(1, cfg)
		r.do(create("k", "a"))
		r.s.At(1500*time.Millisecond, func() {})
		r.s.Run(nil, Limits{Time: 1500 * time.Millisecond})
		second := r.do(create("k", "b")).Outcome
		r.s.At(3*time.Second, func() {})
		r.s.Run(nil, Limits{Time: 3 * time.Second})
		third := r.do(create("k", "c")).Outcome
		if p == memory.QuorumSkip && (second != store.OK || third != store.PreconditionFailed) {
			t.Fatalf("quorum-skip: %v then %v", second, third)
		}
		if p == memory.S3Strong && (second != store.PreconditionFailed || third != store.PreconditionFailed) {
			t.Fatalf("s3-strong: %v then %v", second, third)
		}
	}
}

func TestHealStopsEveryFault(t *testing.T) {
	r := faulty(1, StoreFaults{
		Rules:        []StoreRule{{Kind: Hang, P: Certain}},
		Windows:      []Window{{Kind: OutageFail, From: 0, Until: time.Hour}},
		ThrottleRate: 1,
	})
	r.st.SetFaults(StoreFaults{})
	for i := range 5 {
		if res := r.do(create(fmt.Sprintf("cg/g/%d", i), "x")); res.Outcome != store.OK {
			t.Fatalf("healed store answered %v", res.Outcome)
		}
	}
}

// Every fault kind is deterministic: one seed, one trace.
func TestEveryFaultReplaysExactly(t *testing.T) {
	all := StoreFaults{ThrottleRate: 20, Windows: []Window{
		{Kind: OutageFail, From: 2 * time.Second, Until: 3 * time.Second},
		{Kind: OutageHang, From: 4 * time.Second, Until: 5 * time.Second},
	}}
	for k := LostReply; k <= Corrupt; k++ {
		all.Rules = append(all.Rules, StoreRule{Kind: k, P: Percent(5)})
	}
	run := func(seed uint64) string {
		r := faulty(seed, all)
		w := r.e.Stream("workload")
		for i := range 400 {
			r.s.At(w.Between(0, 8*time.Second), func() {
				key := fmt.Sprintf("cg/g%d/log/%d", w.IntN(3), w.IntN(20))
				if i%2 == 0 {
					r.st.Do("agent-a", create(key, "x"), func(store.Result) {})
				} else {
					r.st.Do("agent-b", core.StoreGet{Key: key}, func(store.Result) {})
				}
			})
		}
		r.s.Run(nil, Limits{})
		for k := LostReply; k <= Corrupt; k++ {
			if !strings.Contains(r.tr.Text(), "kind="+k.String()) {
				t.Fatalf("seed %d: %v never fired", seed, k)
			}
		}
		return r.tr.Sum()
	}
	first, again := run(7), run(7)
	if first != again {
		t.Fatal("one seed, two traces")
	}
	if first == run(8) {
		t.Fatal("two seeds, one trace")
	}
}

func TestGuardRefusesPastTheBudgetAndKeepsTheReserve(t *testing.T) {
	g := NewGuard(store.Budget{ClassA: 2, ClassB: 3, Reserve: 1})
	puts := []store.Outcome{}
	for range 3 {
		puts = append(puts, g.Admit(create("k", "v")).Outcome)
	}
	gets := []store.Outcome{}
	for range 3 {
		gets = append(gets, g.Admit(core.StoreGet{Key: "k"}).Outcome)
	}
	reserved := g.Admit(core.StoreGet{Key: "k", Reserved: true}).Outcome
	again := g.Admit(core.StoreGet{Key: "k", Reserved: true}).Outcome
	want := []store.Outcome{store.OK, store.OK, store.Exhausted}
	if !slices.Equal(puts, want) || !slices.Equal(gets, want) || reserved != store.OK || again != store.Exhausted {
		t.Fatalf("puts %v gets %v reserved %v then %v", puts, gets, reserved, again)
	}
	if a, b := g.Spent(); a != 2 || b != 3 {
		t.Fatalf("spent %d %d", a, b)
	}
	if NewGuard(store.Budget{}).Admit(create("k", "v")).Outcome != store.OK {
		t.Fatal("a zero budget refused")
	}
}
