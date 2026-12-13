package writer

import (
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func (c *cluster) handOff(name string, h HandOff) OwnershipResult {
	c.t.Helper()
	return c.call(name, h).(OwnershipResult)
}

// TestAHandoffCommitsWhatItAcceptedThenSeals: requests accepted before the
// handoff are committed, later ones wait and are sent to the successor,
// which takes over with reason handoff and continues the offsets.
func TestAHandoffCommitsWhatItAcceptedThenSeals(t *testing.T) {
	c := newCluster(t, 61)
	a := c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	b := c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)

	before := c.d.Call("a", produce(prodA, 1, 2))
	ho := c.d.Call("a", HandOff{Successor: "agent-b", Force: true})
	after := c.d.Call("a", produce(prodB, 0, 1))
	wantPhase(t, a, "sealing")
	c.d.RunUntilIdle(time.Minute)

	if r, _ := c.d.Reply(before); r.(Result).Code != core.Committed || r.(Result).Offsets.First != 1 {
		t.Fatalf("accepted before the handoff: %+v", r)
	}
	if r, _ := c.d.Reply(ho); r != (OwnershipResult{Code: core.OK, Owner: "agent-b", Epoch: 1}) {
		t.Fatalf("handoff: %+v", r)
	}
	if r, _ := c.d.Reply(after); r.(Result).Code != core.NotOwner || r.(Result).Owner != "agent-b" {
		t.Fatalf("arrived during the handoff: %+v", r)
	}
	wantPhase(t, a, "fenced")
	if st := c.call("a", Describe{}).(Status); !st.Sealed || st.Successor != "agent-b" || st.Owner != "agent-b" {
		t.Fatalf("status %+v", st)
	}
	if rec := c.record(4); rec.Kind != format.KindSeal || rec.Epoch != 1 || rec.Seal.Successor != "agent-b" {
		t.Fatalf("record 4 %+v", rec)
	}

	if r := c.produce("b", produce(prodB, 0, 1)); r.Code != core.Committed || r.Offsets.First != 3 {
		t.Fatalf("at the successor: %+v", r)
	}
	wantPhase(t, b, "serving")
	if rec := c.record(5); rec.Kind != format.KindEpochChange || rec.Change.Reason != format.ReasonHandoff || rec.Change.Owner != "agent-b" {
		t.Fatalf("record 5 %+v", rec)
	}
	if r := c.produce("a", produce(prodB, 1, 1)); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("got %+v", r)
	}
	_, recs := replay(t, c.bucket())
	if owners := epochWriters(t, recs); owners[2] != "agent-b" {
		t.Fatalf("owners %v", owners)
	}
}

func TestAHandoffWaitsForMinDwell(t *testing.T) {
	c := newCluster(t, 62)
	cfg := testConfig()
	cfg.MinDwell = 30 * time.Second
	a := c.add("a", cfg, nil)
	c.produce("a", produce(prodA, 0, 1))
	if r := c.handOff("a", HandOff{Successor: "agent-b"}); r.Code != core.Unavailable || r.Reason == "" {
		t.Fatalf("handoff inside the dwell: %+v", r)
	}
	wantPhase(t, a, "serving")
	c.d.Advance(30 * time.Second)
	if r := c.handOff("a", HandOff{Successor: "agent-b"}); r.Code != core.OK {
		t.Fatalf("handoff after the dwell: %+v", r)
	}
}

func TestHandOffRefusals(t *testing.T) {
	c := newCluster(t, 63)
	c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	for _, s := range []string{"agent-a", "Not An Agent"} {
		if r := c.handOff("a", HandOff{Successor: s, Force: true}); r.Code != core.InvalidRequest {
			t.Fatalf("successor %q: %+v", s, r)
		}
	}
	c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)
	if r := c.handOff("b", HandOff{Force: true}); r.Code != core.NotOwner || r.Owner != "agent-a" {
		t.Fatalf("a writer that does not own the group: %+v", r)
	}
	if r := c.handOff("a", HandOff{Force: true}); r.Code != core.OK || r.Owner != "" {
		t.Fatalf("handoff to anyone: %+v", r)
	}
	if r := c.handOff("a", HandOff{Force: true}); r.Code != core.NotOwner {
		t.Fatalf("a second handoff: %+v", r)
	}
}

// A seal whose slot a takeover won answers NOT_OWNER: the group moved, but
// not by the handoff.
func TestASealThatLosesItsSlotStepsDown(t *testing.T) {
	c := newCluster(t, 64)
	a := c.add("a", testConfig(), nil)
	c.produce("a", produce(prodA, 0, 1))
	raced := false
	c.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if _, ok := eff.(core.StorePut); !ok || node != "a" || raced {
			return store.Result{}, false
		}
		raced = true
		c.plant(func(st *chain.State, attempt string) *format.Commit {
			return ownership.EpochChange(st, "agent-c", format.ReasonTakeover, attempt, 7)
		})
		return store.Result{Outcome: store.PreconditionFailed}, true
	}
	if r := c.handOff("a", HandOff{Successor: "agent-b", Force: true}); r.Code != core.NotOwner || r.Owner != "agent-c" {
		t.Fatalf("got %+v", r)
	}
	wantPhase(t, a, "fenced")
}

// An agent that sealed its groups on shutdown takes them back when it
// restarts: the seal names no successor.
func TestARestartAfterACleanSealTakesOverWithReasonHandoff(t *testing.T) {
	c := newCluster(t, 65)
	c.add("old", testConfig(), nil)
	c.produce("old", produce(prodA, 0, 1))
	if r := c.handOff("old", HandOff{Force: true}); r.Code != core.OK {
		t.Fatalf("got %+v", r)
	}
	w := c.recoverWriter("new", testConfig())
	c.d.RunUntilIdle(time.Minute)
	wantPhase(t, w, "serving")
	if rec := c.record(4); rec.Kind != format.KindEpochChange || rec.Change.Reason != format.ReasonHandoff {
		t.Fatalf("record 4 %+v", rec)
	}
	if r := c.produce("new", produce(prodA, 0, 1)); r.Code != core.Duplicate {
		t.Fatalf("dedup survives the handoff: %+v", r)
	}
}
