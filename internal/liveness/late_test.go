package liveness

import (
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func heartbeatOf(agent, node string, eff core.Effect) (core.StorePut, bool) {
	put, ok := eff.(core.StorePut)
	return put, ok && node == agent && put.Key == format.AgentKey(agent)
}

// late keeps agent's next heartbeat on the wire, its reply lost. The result
// lets it arrive.
func (f *farm) late(agent string) (arrive func()) {
	var held *core.StorePut
	f.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if put, ok := heartbeatOf(agent, node, eff); ok && held == nil {
			held = &put
			return store.Result{Outcome: store.Ambiguous}, true
		}
		return store.Result{}, false
	}
	return func() {
		f.t.Helper()
		if held == nil {
			f.t.Fatalf("%s sent no heartbeat", agent)
		}
		f.Store().Put(f.t.Context(), store.PutRequest{Key: held.Key, Body: held.Body, Cond: held.Cond, SHA256: held.SHA256})
	}
}

// The last heartbeat of an agent that left may be all that names the groups
// it gave up.
func TestALateHeartbeatDoesNotReplaceTheLastOne(t *testing.T) {
	f := newFarm(t, 21, "a", "b")
	f.Advance(3 * list)
	arrive := f.late("a")
	f.Advance(beat * 3 / 2)
	groups := f.create("a", "orders", 6)
	f.Call("a", Leave{})
	f.Settle()
	arrive()
	f.crash("a")
	f.boot("a")
	f.Advance(noticed + 2*DefaultLease)
	for _, cg := range groups {
		if st := f.chain(cg); st.Sealed || st.Epoch < 2 {
			t.Fatalf("%s has no owner: %+v", cg, st)
		}
	}
}

func TestALateHeartbeatFromBeforeARestartIsStillRead(t *testing.T) {
	f := newFarm(t, 22, "a")
	f.Advance(3 * list)
	arrive := f.late("a")
	groups := f.create("a", "orders", 3)
	f.Advance(beat / 2)
	stale := f.heartbeat("a")
	if len(stale.Owned) != 0 {
		t.Fatalf("%+v was to be held up", stale)
	}
	f.crash("a")
	hold := f.Intercept
	f.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if _, ok := heartbeatOf("a", node, eff); ok && arrive != nil {
			arrive()
			arrive = nil
		}
		return hold(node, eff)
	}
	f.boot("a")
	f.Advance(list)
	if h := f.heartbeat("a"); h.Incarnation == stale.Incarnation || len(h.Owned) != len(groups) {
		t.Fatalf("a says %+v", h)
	}
}

func TestAnAgentDoesNotFightAHeartbeatOfItsOwn(t *testing.T) {
	f := newFarm(t, 23, "a", "b")
	f.Advance(3 * list)
	lost := 0
	f.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		put, ok := heartbeatOf("a", node, eff)
		if !ok {
			return store.Result{}, false
		}
		if put.Cond == store.Unconditional() {
			t.Errorf("heartbeat %d would replace whatever is there", lost)
		}
		if lost++; lost%2 == 0 {
			return store.Result{}, false
		}
		f.Store().Put(t.Context(), store.PutRequest{Key: put.Key, Body: put.Body, Cond: put.Cond, SHA256: put.SHA256})
		return store.Result{Outcome: store.Ambiguous}, true
	}
	for range 20 {
		before := f.heartbeat("a").Seq
		f.Advance(beat * 5 / 4)
		if now := f.heartbeat("a").Seq; now <= before {
			t.Fatalf("stuck at heartbeat %d", now)
		}
		if s := f.state("b", "a"); s != Live {
			t.Fatalf("b takes a for %s", s)
		}
		if s := f.state("a", "a"); s != Live {
			t.Fatalf("a takes itself for %s", s)
		}
	}
	if lost < 20 {
		t.Fatalf("only %d heartbeats were written", lost)
	}
}

func TestStoresWithoutIfMatchGetHeartbeatsToo(t *testing.T) {
	for name, refusal := range map[string]store.Result{
		"not implemented": {Outcome: store.Fatal, Status: 501, Code: "NotImplemented"},
		"never matches":   {Outcome: store.PreconditionFailed, Status: 412},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFarm(t, 24, "a", "b")
			refused := 0
			f.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
				put, ok := eff.(core.StorePut)
				if !ok || put.Cond != store.IfMatch(f.etag(put.Key)) || put.Cond == store.IfMatch("") {
					return store.Result{}, false
				}
				refused++
				return refusal, true
			}
			f.Advance(5 * lease)
			before := f.heartbeat("a").Seq
			f.Advance(lease)
			if now := f.heartbeat("a").Seq; now < before+4 {
				t.Fatalf("%d heartbeats in %v", now-before, lease)
			}
			if s := f.state("b", "a"); s != Live {
				t.Fatalf("b takes a for %s", s)
			}
			if refused == 0 || refused > 8 {
				t.Fatalf("%d writes were refused", refused)
			}
		})
	}
}

func (f *farm) etag(key string) string {
	return f.Store().Get(f.t.Context(), store.GetRequest{Key: key}).ETag
}

// A store that refuses everything for a while says nothing about conditions.
func TestARefusalOfEverythingDoesNotTurnConditionsOff(t *testing.T) {
	for beats := 1; beats <= 6; beats++ {
		f := newFarm(t, 25, "a")
		f.Advance(3 * list)
		refused, sent := 0, 0
		f.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
			put, ok := heartbeatOf("a", node, eff)
			if !ok {
				return store.Result{}, false
			}
			if refused < beats {
				refused++
				return store.Result{Outcome: store.Fatal, Status: 403, Code: "AccessDenied"}, true
			}
			// One may still go without, to find out.
			if sent++; sent > 1 && put.Cond == store.Unconditional() {
				t.Errorf("after %d refusals heartbeat %d would replace whatever is there", beats, sent)
			}
			return store.Result{}, false
		}
		f.Advance(4 * lease)
		if sent < 5 {
			t.Fatalf("only %d heartbeats after %d refusals", sent, beats)
		}
	}
}

// Whoever sends the write may repeat it after a lost answer, and is refused
// because of itself.
func TestAHeartbeatRefusedBecauseItLandedCounts(t *testing.T) {
	f := newFarm(t, 26, "a", "b")
	f.Advance(3 * list)
	n := 0
	f.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		put, ok := heartbeatOf("a", node, eff)
		if !ok {
			return store.Result{}, false
		}
		n++
		if put.Cond == store.Unconditional() {
			t.Errorf("heartbeat %d would replace whatever is there", n)
		}
		if n > 1000 {
			t.Fatal("a does nothing but write heartbeats")
		}
		f.Store().Put(t.Context(), store.PutRequest{Key: put.Key, Body: put.Body, Cond: put.Cond, SHA256: put.SHA256})
		return store.Result{Outcome: store.PreconditionFailed, Status: 412}, true
	}
	const rounds = 20
	for range rounds {
		f.Advance(beat)
		if s := f.state("a", "a"); s != Live {
			t.Fatalf("a takes itself for %s", s)
		}
	}
	if n < rounds*3/4 || n > rounds*5/4 {
		t.Errorf("%d heartbeats in the time of %d", n, rounds)
	}
	ref := f.Call("a", Leave{})
	f.Advance(beat)
	if _, ok := f.Reply(ref); !ok || n > 2*rounds {
		t.Errorf("a left: %v, after %d heartbeats", ok, n)
	}
}
