package writer

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// told collects what each writer tells its host about ownership, in order.
func told(c *cluster) map[string][]ownership.Holding {
	out := map[string][]ownership.Holding{}
	c.d.OnHandle = func(e coretest.Entry) {
		for _, eff := range e.Effects {
			if t, ok := eff.(core.Tell); ok {
				if h, ok := t.Body.(ownership.Holding); ok {
					out[e.Node] = append(out[e.Node], h)
				}
			}
		}
	}
	return out
}

func TestTheWriterTellsItsHostWheneverOwnershipChanges(t *testing.T) {
	c := newCluster(t, 41)
	got := told(c)
	c.recoverWriter("a", agentConfig("agent-a"))
	c.d.RunUntilIdle(time.Minute)
	c.produce("a", produce(prodA, 0, 1))
	c.produce("a", produce(prodA, 1, 1))
	c.recoverWriter("b", agentConfig("agent-b"))
	c.d.RunUntilIdle(time.Minute)
	if r := c.takeOver("b"); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	c.produce("a", produce(prodA, 2, 1))
	if r := c.call("b", HandOff{Successor: "agent-a", Force: true}).(OwnershipResult); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	want := map[string][]ownership.Holding{
		"a": {{CG: "orders.g0", Owner: "agent-a", Epoch: 1, Serving: true}, {CG: "orders.g0", Owner: "agent-b", Epoch: 2}},
		"b": {
			{CG: "orders.g0", Owner: "agent-a", Epoch: 1},
			{CG: "orders.g0", Owner: "agent-b", Epoch: 2, Serving: true},
			{CG: "orders.g0", Owner: "agent-b", Epoch: 2, Sealed: true, Successor: "agent-a"},
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("told (-want +got):\n%s", diff)
	}
}

func TestAHaltedWriterNoLongerClaimsItsGroup(t *testing.T) {
	c := newCluster(t, 42)
	got := told(c)
	w := c.recoverWriter("a", agentConfig("agent-a"))
	c.d.RunUntilIdle(time.Minute)
	c.produce("a", produce(prodA, 0, 1))
	w.halt("test")
	c.d.Send("a", core.TimerFired{})
	if last := got["a"][len(got["a"])-1]; last.Serving || last.Owner != "agent-a" {
		t.Fatalf("told %+v", got["a"])
	}
}

// Liveness names the agents it knows to be alive, so a takeover it asked for
// a moment too late does not fence whoever was faster.
func TestATakeoverSparesTheAgentsItNames(t *testing.T) {
	c := newCluster(t, 43)
	c.recoverWriter("a", agentConfig("agent-a"))
	c.d.RunUntilIdle(time.Minute)
	c.recoverWriter("b", agentConfig("agent-b"))
	c.recoverWriter("c", agentConfig("agent-c"))
	c.d.RunUntilIdle(time.Minute)

	take := func(name string, spare ...string) OwnershipResult {
		return c.call(name, TakeOver{Spare: spare}).(OwnershipResult)
	}
	if r := take("b", "agent-a", "agent-c"); r.Code != core.NotOwner || r.Owner != "agent-a" {
		t.Fatalf("a live owner was not spared: %+v", r)
	}
	if r := take("b", "agent-c"); r.Code != core.OK || r.Epoch != 2 {
		t.Fatalf("%+v", r)
	}
	// c still believes a owns the group; the chain says b took it.
	if r := take("c", "agent-b"); r.Code != core.NotOwner || r.Owner != "agent-b" {
		t.Fatalf("the faster agent was not spared: %+v", r)
	}
	// A sealed group is free whoever sealed it.
	if r := c.call("b", HandOff{Successor: "agent-a", Force: true}).(OwnershipResult); r.Code != core.OK {
		t.Fatalf("%+v", r)
	}
	if r := take("c", "agent-a", "agent-b"); r.Code != core.OK || r.Epoch != 3 {
		t.Fatalf("a sealed group was not taken: %+v", r)
	}
	// An operator's takeover spares nobody, even while a sparing one waits.
	if r := c.produce("a", produce(prodA, 0, 1)); r.Code != core.NotOwner {
		t.Fatalf("a did not notice it was fenced: %+v", r)
	}
	refs := []core.ClientRef{c.d.Call("a", TakeOver{Spare: []string{"agent-c"}}), c.d.Call("a", TakeOver{})}
	c.d.RunUntilIdle(time.Minute)
	for _, ref := range refs {
		if r, _ := c.d.Reply(ref); r.(OwnershipResult).Code != core.OK {
			t.Fatalf("%+v", r)
		}
	}
	final, recs := replay(t, c.bucket())
	epochWriters(t, recs)
	if final.Epoch != 4 || recs[len(recs)-1].Kind != format.KindEpochChange {
		t.Fatalf("chain %+v", final)
	}
}
