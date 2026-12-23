package recovery_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestAnEmptyGroupRecoversToHeadZero(t *testing.T) {
	w := newWorld(t, memory.Config{})
	r := w.recover(config())
	ok(t, r)
	if r.State.Head() != 0 || r.Report.Hint != recovery.HintMissing || r.Report.Probes != 1 {
		t.Fatalf("empty group: head %d, %+v", r.State.Head(), r.Report)
	}
}

func TestColdRecoveryListsThenFetchesEveryRecordOnce(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(40)
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
	rep := r.Report
	if rep.Hint != recovery.HintMissing || rep.Lists != 2 || rep.Gets != 1+41 || rep.Probes != 1 || rep.Applied != 41 {
		t.Fatalf("report %+v", rep)
	}
}

func TestTheHintOnlyChangesWhichRequestsAreSent(t *testing.T) {
	cases := []struct {
		name      string
		hint      *format.Hint
		raw       []byte
		use       recovery.HintUse
		lists     int
		maxGets   int
		maxProbes int
	}{
		{name: "honest", hint: &format.Hint{HeadAtLeast: 31}, use: recovery.HintUsed, lists: 1, maxGets: 1 + 31, maxProbes: 1},
		{name: "stale", hint: &format.Hint{HeadAtLeast: 10}, use: recovery.HintUsed, lists: 1, maxGets: 1 + 10, maxProbes: 22},
		{name: "too high", hint: &format.Hint{HeadAtLeast: 1 << 40}, use: recovery.HintUsed, lists: 1, maxGets: 1 + 31 + recovery.DefaultParallel, maxProbes: 1},
		{name: "other group", hint: &format.Hint{HeadAtLeast: 31, CG: "orders.g7"}, use: recovery.HintIgnored, lists: 2, maxGets: 1 + 31, maxProbes: 1},
		{name: "other cluster", hint: &format.Hint{HeadAtLeast: 31, Cluster: "c2"}, use: recovery.HintIgnored, lists: 2, maxGets: 1 + 31, maxProbes: 1},
		{name: "garbled", raw: []byte(`{"format":1,"head_at_least":`), use: recovery.HintIgnored, lists: 2, maxGets: 1 + 31, maxProbes: 1},
		{name: "future format", raw: []byte(`{"format":2}`), use: recovery.HintIgnored, lists: 2, maxGets: 1 + 31, maxProbes: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t, memory.Config{})
			w.seed(30)
			if tc.hint != nil {
				w.hint(*tc.hint)
			} else {
				w.put(format.HintKey(cg), tc.raw)
			}
			r := w.recover(config())
			ok(t, r)
			sameState(t, w.model(), r.State)
			rep := r.Report
			if rep.Hint != tc.use || rep.Lists != tc.lists || rep.Gets > tc.maxGets || rep.Probes > tc.maxProbes {
				t.Fatalf("report %+v", rep)
			}
			if r.HintETag == "" {
				t.Fatal("the stored hint's ETag is needed to replace it")
			}
		})
	}
}

func TestARetryableHintErrorFallsBackToListingAtOnce(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(5)
	w.hint(format.Hint{HeadAtLeast: 6})
	w.s.Inject(memory.Rule{Op: store.OpGet, Key: format.HintKey(cg), Fault: memory.Fault{Reject: store.Throttled}})
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
	if r.Report.Hint != recovery.HintIgnored || r.Report.Lists != 2 {
		t.Fatalf("report %+v", r.Report)
	}
}

func TestLaggingListsAreCoveredByProbes(t *testing.T) {
	w := newWorld(t, memory.Config{Profile: memory.ListLag})
	w.seed(25)
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
}

func TestListPagesAreFollowedAndFetchesStayWithinParallel(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(50)
	cfg := config()
	cfg.ListPage, cfg.Parallel = 7, 3
	m, err := recovery.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	name := w.node(m)
	ref := w.d.Call(name, recovery.Recover{})
	peak := 0
	w.d.Intercept = func(string, core.Effect) (store.Result, bool) {
		inFlight := 0
		for _, e := range w.d.Pending() {
			if g, isGet := e.(core.StoreGet); isGet && strings.Contains(g.Key, "/log/") {
				inFlight++
			}
		}
		peak = max(peak, inFlight+1)
		return store.Result{}, false
	}
	r := w.await(ref).(recovery.Result)
	ok(t, r)
	sameState(t, w.model(), r.State)
	if r.Report.Lists != 1+8 {
		t.Fatalf("%d lists for 51 keys in pages of 7", r.Report.Lists)
	}
	if peak > cfg.Parallel+1 {
		t.Fatalf("%d record GETs in flight, parallel is %d", peak-1, cfg.Parallel)
	}
}

func TestALostListingKeyStopsTrustingTheListing(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(10)
	w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		if l, isList := eff.(core.StoreList); isList && strings.HasSuffix(l.Prefix, "/log/") {
			r := w.s.List(t.Context(), l.Request())
			r.Objects = append(r.Objects[:5], append([]store.ObjectInfo{{Key: format.LogKey(cg, 6)}, {Key: format.LogKey(cg, 7)}}, r.Objects[5:]...)...)
			return r, true
		}
		return store.Result{}, false
	}
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
}

func TestWarmRecoveryProbesFromAGivenState(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(8)
	first := w.recover(config())
	ok(t, first)
	w.grow("n1", 5)
	var ids core.IDs
	run, effects := recovery.Start(config(), first.State, &ids, w.d.Clock())
	for {
		if res, done := run.Done(); done {
			ok(t, *res)
			sameState(t, w.model(), res.State)
			if res.Report.Hint != recovery.HintNotRead || res.Report.Lists != 0 || res.Report.Probes != 6 || res.Report.Applied != 5 {
				t.Fatalf("report %+v", res.Report)
			}
			if first.State.Head() != 9 {
				t.Fatal("a run changed the state it was given")
			}
			return
		}
		var next []core.Effect
		for _, eff := range effects {
			g := eff.(core.StoreGet)
			next = append(next, run.Handle(core.ResultFor(g.ID, w.s.Get(t.Context(), g.Request())), w.d.Clock())...)
		}
		effects = next
	}
}

func TestTransientErrorsAreRetriedUntilTheyClear(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(10)
	w.s.Inject(
		memory.Rule{Op: store.OpGet, Prefix: "cg/" + cg + "/log/", Times: 6, Fault: memory.Fault{Reject: store.Transient}},
		memory.Rule{Op: store.OpList, Times: 2, Fault: memory.Fault{Reject: store.Throttled}},
		memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 11), Times: 3, Fault: memory.Fault{Reject: store.Ambiguous}},
	)
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
}

func TestABitFlipInTransitIsCaughtByTheNextLink(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(6)
	w.s.Inject(memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 3), Fault: memory.Fault{Corrupt: true}})
	r := w.recover(config())
	if r.Code != core.Unavailable || !strings.Contains(r.Reason, "breaks the chain") {
		t.Fatalf("got %+v", r)
	}
	alerts := w.d.Alerts()
	if len(alerts) != 1 || alerts[0].Code != core.AlertCorruptChain || len(alerts[0].Objects) != 1 {
		t.Fatalf("alerts %+v", alerts)
	}
}

func TestCorruptRecordsHalt(t *testing.T) {
	for name, damage := range map[string]func(w *world){
		"unparsable": func(w *world) { w.put(format.LogKey(cg, 4), []byte("{not json")) },
		"bit flip": func(w *world) {
			b := bytes.Clone(w.bucket()[format.LogKey(cg, 4)])
			b[len(b)/2] ^= 0x01
			w.put(format.LogKey(cg, 4), b)
		},
		"broken link": func(w *world) {
			b := w.bucket()[format.LogKey(cg, 5)]
			c, _ := format.DecodeCommit(b)
			c.Prev.SHA256[0] ^= 0xff
			raw, _ := format.EncodeCommit(c)
			w.put(format.LogKey(cg, 5), raw)
		},
		"hole": func(w *world) {
			if r := w.s.Delete(t.Context(), format.LogKey(cg, 4)); r.Outcome != store.OK {
				t.Fatal(r)
			}
		},
		"foreign genesis": func(w *world) {
			c, _ := format.DecodeCommit(w.bucket()[format.LogKey(cg, 1)])
			c.Cluster = "c2"
			raw, _ := format.EncodeCommit(c)
			w.put(format.LogKey(cg, 1), raw)
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, memory.Config{})
			w.seed(7)
			damage(w)
			for _, h := range []*format.Hint{nil, {HeadAtLeast: 8}} {
				if h != nil {
					w.hint(*h)
				}
				r := w.recover(config())
				if r.Code != core.Unavailable || r.Reason == "" {
					t.Fatalf("hint %v: recovered a damaged chain: %+v", h, r)
				}
				if r.State.Head() >= 8 {
					t.Fatalf("hint %v: applied past the damage to %d", h, r.State.Head())
				}
			}
			for _, a := range w.d.Alerts() {
				if a.Code != core.AlertCorruptChain {
					t.Fatalf("alert %+v", a)
				}
			}
		})
	}
}

func TestARefusedReadFailsTheRun(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(3)
	w.s.Inject(memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 2), Fault: memory.Fault{Reject: store.Fatal}})
	r := w.recover(config())
	if r.Code != core.Unavailable || !strings.Contains(r.Reason, "record 2") {
		t.Fatalf("got %+v", r)
	}
	if a := w.d.Alerts(); len(a) != 1 || a[0].Code != core.AlertStoreRefused {
		t.Fatalf("alerts %+v", a)
	}
}

func TestRequestsDuringARunWaitForTheNextOne(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(4)
	m, err := recovery.New(config())
	if err != nil {
		t.Fatal(err)
	}
	runs := 0
	w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		if g, isGet := eff.(core.StoreGet); isGet && g.Key == format.HintKey(cg) {
			runs++
		}
		return store.Result{}, false
	}
	name := w.node(m)
	first := w.d.Call(name, recovery.Recover{})
	second := w.d.Call(name, recovery.Recover{})
	third := w.d.Call(name, recovery.Recover{})
	a, b, c := w.await(first).(recovery.Result), w.await(second).(recovery.Result), w.await(third).(recovery.Result)
	for _, r := range []recovery.Result{a, b, c} {
		ok(t, r)
		sameState(t, w.model(), r.State)
	}
	if runs != 2 || b.State == c.State {
		t.Fatalf("%d runs; the two requests that waited must share one run but not one state", runs)
	}
	if r := w.await(w.d.Call(name, "nope")).(recovery.Result); r.Code != core.InvalidRequest {
		t.Fatalf("got %+v", r)
	}
	if _, err := recovery.New(recovery.Config{Cluster: "c 1", CG: cg}); err == nil {
		t.Fatal("accepted a bad cluster id")
	}
}

func TestAStateForAnotherGroupIsRefused(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(2)
	r := w.recover(config())
	cfg := config()
	cfg.CG = "orders.g1"
	var ids core.IDs
	run, effects := recovery.Start(cfg, r.State, &ids, w.d.Clock())
	res, done := run.Done()
	if !done || res.Code != core.Unavailable || len(effects) != 1 {
		t.Fatalf("got %+v %v", res, effects)
	}
}

func TestAListedRecordPastTheEndCostsOneGet(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(5)
	w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		if l, isList := eff.(core.StoreList); isList && strings.HasSuffix(l.Prefix, "/log/") {
			r := w.s.List(t.Context(), l.Request())
			r.Objects = append(r.Objects, store.ObjectInfo{Key: format.LogKey(cg, 9)})
			return r, true
		}
		return store.Result{}, false
	}
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
	if r.Report.Probes != 2 {
		t.Fatalf("report %+v", r.Report)
	}
}

func TestARefusedListLeavesProbingToFindEveryRecord(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(6)
	w.s.Inject(memory.Rule{Op: store.OpList, Fault: memory.Fault{Reject: store.Fatal}})
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
	if r.Report.Probes != 8 || r.Report.Checkpoint != "" {
		t.Fatalf("report %+v", r.Report)
	}
}

func TestHoleChecksAndProbesRetryAndRefuse(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(5)
	ghost := format.LogKey(cg, 9)
	w.d.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		if l, isList := eff.(core.StoreList); isList && strings.HasSuffix(l.Prefix, "/log/") {
			r := w.s.List(t.Context(), l.Request())
			r.Objects = append(r.Objects, store.ObjectInfo{Key: ghost})
			return r, true
		}
		return store.Result{}, false
	}
	w.s.Inject(
		memory.Rule{Op: store.OpGet, Key: ghost, Times: 2, Fault: memory.Fault{Reject: store.Transient}},
		memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 7), Times: 2, Fault: memory.Fault{Reject: store.Ambiguous}},
		memory.Rule{Op: store.OpGet, Key: ghost, Fault: memory.Fault{Reject: store.Fatal}},
	)
	r := w.recover(config())
	if r.Code != core.Unavailable || !strings.Contains(r.Reason, "record 9") {
		t.Fatalf("got %+v", r)
	}
	w.s.ClearFaults()
	w.s.Inject(memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 7), Fault: memory.Fault{Reject: store.Fatal}})
	if r := w.recover(config()); r.Code != core.Unavailable || !strings.Contains(r.Reason, "probing for record 7") {
		t.Fatalf("got %+v", r)
	}
}

func TestHintUseNames(t *testing.T) {
	for want, h := range map[string]recovery.HintUse{"not_read": recovery.HintNotRead, "missing": recovery.HintMissing, "ignored": recovery.HintIgnored, "used": recovery.HintUsed} {
		if h.String() != want {
			t.Errorf("%d is %q", h, h)
		}
	}
}

func TestADeltaKeepsAsManyAppendsAsAskedFor(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(12)
	for limit, want := range map[int]int{3: 3, 100: 12} {
		cfg := config()
		cfg.DeltaLimit, cfg.NoCheckpoints = limit, true
		r := w.recover(cfg)
		ok(t, r)
		if n := len(r.Delta.Commits); n != want || r.Delta.From != uint64(13-want) && want != 12 {
			t.Fatalf("limit %d: %d commits from %d", limit, n, r.Delta.From)
		}
	}
}
