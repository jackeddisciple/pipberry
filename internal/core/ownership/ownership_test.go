package ownership

import (
	"testing"

	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

var agents = []string{"agent-a", "agent-b", "agent-c"}

type fataler interface {
	Helper()
	Fatal(args ...any)
}

type builder struct {
	t  fataler
	st *chain.State
	n  uint64
}

func newBuilder(t fataler, owner string) *builder {
	b := &builder{t: t, st: chain.New(producer.Config{})}
	b.apply(&format.Commit{
		Format: 1, Cluster: "c1", CG: "orders.g0", Gen: 1, Kind: format.KindGenesis, Epoch: 1,
		Writer:  format.Writer{Agent: owner, Attempt: b.attempt()},
		Genesis: &format.Genesis{Owner: owner, Partitions: []format.PartitionRef{{Topic: "orders"}}},
	})
	return b
}

func (b *builder) attempt() string {
	b.n++
	return format.NewULID(b.n, [10]byte{byte(b.n)})
}

func (b *builder) apply(c *format.Commit) {
	b.t.Helper()
	raw, err := format.EncodeCommit(c)
	if err != nil {
		b.t.Fatal(err)
	}
	if err := b.st.Apply(c, raw); err != nil {
		b.t.Fatal(err)
	}
}

func (b *builder) change(agent string) *builder {
	b.apply(EpochChange(b.st, agent, format.ReasonTakeover, b.attempt(), int64(b.n)))
	return b
}

func (b *builder) seal(successor string) *builder {
	b.apply(Seal(b.st, b.st.Owner(), successor, b.attempt(), int64(b.n)))
	return b
}

func TestDecide(t *testing.T) {
	cases := []struct {
		name   string
		st     *chain.State
		own    uint64
		claim  bool
		action Action
		reason format.ChangeReason
		hint   string
	}{
		{"own genesis", newBuilder(t, "agent-a").st, 1, false, Serve, "", ""},
		{"own epoch change", newBuilder(t, "agent-b").change("agent-a").st, 2, false, Serve, "", ""},
		{"earlier incarnation", newBuilder(t, "agent-a").st, 0, false, TakeOver, format.ReasonTakeover, ""},
		{"earlier incarnation at a later epoch", newBuilder(t, "agent-a").change("agent-b").change("agent-a").st, 2, false, TakeOver, format.ReasonTakeover, ""},
		{"another owner", newBuilder(t, "agent-b").st, 0, false, Defer, "", "agent-b"},
		{"another owner after ours", newBuilder(t, "agent-a").change("agent-b").st, 1, false, Defer, "", "agent-b"},
		{"claim from another owner", newBuilder(t, "agent-b").st, 0, true, TakeOver, format.ReasonTakeover, ""},
		{"claim while serving", newBuilder(t, "agent-a").st, 1, true, Serve, "", ""},
		{"sealed for anyone", newBuilder(t, "agent-b").seal("").st, 0, false, TakeOver, format.ReasonHandoff, ""},
		{"sealed for us", newBuilder(t, "agent-b").seal("agent-a").st, 0, false, TakeOver, format.ReasonHandoff, ""},
		{"sealed for another", newBuilder(t, "agent-b").seal("agent-c").st, 0, false, Defer, "", "agent-c"},
		{"claim sealed for another", newBuilder(t, "agent-b").seal("agent-c").st, 0, true, TakeOver, format.ReasonHandoff, ""},
		{"sealed by us", newBuilder(t, "agent-a").seal("").st, 1, false, Defer, "", ""},
		{"sealed by us for another", newBuilder(t, "agent-a").seal("agent-b").st, 1, false, Defer, "", "agent-b"},
		{"claim back what we sealed", newBuilder(t, "agent-a").seal("agent-b").st, 1, true, TakeOver, format.ReasonHandoff, ""},
		{"sealed by an earlier incarnation", newBuilder(t, "agent-a").seal("").st, 0, false, TakeOver, format.ReasonHandoff, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := Decide(tc.st, "agent-a", tc.own, tc.claim)
			if d.Action != tc.action || d.Reason != tc.reason || d.Hint != tc.hint {
				t.Fatalf("got %+v (%s), want %s %q hint %q", d, d.Action, tc.action, tc.reason, tc.hint)
			}
			if d.Action != Serve && d.Why == "" {
				t.Fatal("every decision but serving says why")
			}
		})
	}
}

// Whatever the chain says, a takeover's record is a valid next link that
// makes the agent the owner, an owner may append or seal, and a deferral
// names an agent the chain mentions.
func TestDecisionsFollowTheChainRules(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		b := newBuilder(t, rapid.SampledFrom(agents).Draw(t, "genesis owner"))
		for range rapid.IntRange(0, 6).Draw(t, "records") {
			if b.st.Sealed() || rapid.Bool().Draw(t, "change") {
				b.change(rapid.SampledFrom(agents).Draw(t, "new owner"))
			} else {
				b.seal(rapid.SampledFrom(append([]string{""}, agents...)).Draw(t, "successor"))
			}
		}
		agent := rapid.SampledFrom(agents).Draw(t, "agent")
		own := rapid.SampledFrom([]uint64{0, b.st.Epoch()}).Draw(t, "own")
		d := Decide(b.st, agent, own, rapid.Bool().Draw(t, "claim"))
		switch d.Action {
		case Serve:
			if b.st.Owner() != agent || b.st.Sealed() || own != b.st.Epoch() {
				t.Fatalf("serving a group the chain does not give this incarnation: %+v", d)
			}
			b.apply(Seal(b.st, agent, "", b.attempt(), 1))
		case TakeOver:
			b.apply(EpochChange(b.st, agent, d.Reason, b.attempt(), 1))
			if again := Decide(b.st, agent, b.st.Epoch(), false); again.Action != Serve {
				t.Fatalf("after its own epoch change the agent must serve: %+v", again)
			}
		case Defer:
			if d.Hint != "" && d.Hint != b.st.Owner() && d.Hint != b.st.Successor() {
				t.Fatalf("hint %q names neither the owner nor the successor", d.Hint)
			}
		default:
			t.Fatalf("invalid decision %+v", d)
		}
	})
}

func TestOwnerOf(t *testing.T) {
	b := newBuilder(t, "agent-a").change("agent-b")
	for _, c := range []struct {
		rec  *format.Commit
		want string
	}{
		{&format.Commit{Genesis: &format.Genesis{Owner: "x"}, Writer: format.Writer{Agent: "y"}}, "x"},
		{EpochChange(b.st, "agent-c", format.ReasonTakeover, b.attempt(), 0), "agent-c"},
		{Seal(b.st, "agent-b", "agent-c", b.attempt(), 0), "agent-b"},
	} {
		if got := OwnerOf(c.rec); got != c.want {
			t.Fatalf("owner of %s is %q, want %q", c.rec.Kind, got, c.want)
		}
	}
	if Serve.String() != "serve" || TakeOver.String() != "take_over" || Defer.String() != "defer" || Action(0).String() != "invalid" {
		t.Fatal("action names")
	}
}
