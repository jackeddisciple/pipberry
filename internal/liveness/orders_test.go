package liveness

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// farm is a cluster whose agents host real writers and carry out orders.
type farm struct {
	*cluster
	orders []string
	calls  map[core.ClientRef]call
}

type call struct{ agent, cg string }

func newFarm(t *testing.T, seed uint64, agents ...string) *farm {
	t.Helper()
	f := &farm{cluster: newCluster(t, seed), calls: map[core.ClientRef]call{}}
	f.Intercept = func(node string, _ core.Effect) (store.Result, bool) {
		agent, _, _ := strings.Cut(node, "/")
		return store.Result{Outcome: store.Transient, Status: 503}, f.cut[agent]
	}
	f.OnTell = func(node string, body any) {
		agent, _, _ := strings.Cut(node, "/")
		switch b := body.(type) {
		case ownership.Holding:
			f.Send(agent, core.Request{Body: b})
		case Order:
			f.orders = append(f.orders, fmt.Sprintf("%s %s %s", agent, b.Action, b.CG))
			f.carryOut(agent, b)
		}
	}
	f.OnHandle = func(e coretest.Entry) {
		for _, eff := range e.Effects {
			if r, ok := eff.(core.Reply); ok {
				f.answered(r.To, r.Body)
			}
		}
	}
	for _, a := range agents {
		f.boot(a)
	}
	return f
}

func (f *farm) writer(agent, cg string) string {
	f.t.Helper()
	name := agent + "/" + cg
	if !f.hosted[name] {
		topic, p, _ := strings.Cut(cg, ".g")
		var partition uint32
		_, _ = fmt.Sscan(p, &partition)
		w, err := writer.Recover(writer.Config{
			Cluster: "c1", CG: cg, Agent: agent, Partitions: []format.PartitionRef{{Topic: topic, Partition: partition}}, IdleProbe: 20 * time.Second,
		})
		if err != nil {
			f.t.Fatal(err)
		}
		f.hosted[name] = true
		f.seed++
		f.Add(name, w, f.seed)
		f.Start(name)
	}
	return name
}

func (f *farm) carryOut(agent string, o Order) {
	w := f.writer(agent, o.CG)
	switch o.Action {
	case Open:
	case Take:
		f.ask(agent, o.CG, writer.TakeOver{Spare: o.Spare})
	case Hand:
		f.ask(agent, o.CG, writer.HandOff{Successor: o.Successor, Force: o.Force})
	case Check:
		f.Send(w, core.Request{Body: writer.Observe{Epoch: o.Epoch}})
	}
}

func (f *farm) ask(agent, cg string, body any) {
	ref := f.Call(f.writer(agent, cg), body)
	f.calls[ref] = call{agent, cg}
	if r, ok := f.Reply(ref); ok {
		f.answered(ref, r)
	}
}

func (f *farm) answered(ref core.ClientRef, body any) {
	c, ok := f.calls[ref]
	r, isOwnership := body.(writer.OwnershipResult)
	if !ok || !isOwnership {
		return
	}
	delete(f.calls, ref)
	f.Send(c.agent, core.Request{Body: Done{CG: c.cg, Code: r.Code, Owner: r.Owner}})
}

func (f *farm) each(agent string, do func(node string)) {
	for _, name := range core.SortedKeys(f.hosted) {
		if strings.HasPrefix(name, agent+"/") {
			do(name)
		}
	}
	do(agent)
}

func (f *farm) crash(agent string) {
	f.each(agent, func(node string) {
		f.kill(node)
		delete(f.hosted, node)
	})
}

// create has agent own n new groups, as creating a topic there does.
func (f *farm) create(agent, topic string, n int) []string {
	f.t.Helper()
	var out []string
	for p := range n {
		cg := fmt.Sprintf("%s.g%d", topic, p)
		f.writer(agent, cg)
		out = append(out, cg)
	}
	f.Settle()
	return out
}

// chain replays a group's records against the reference model.
func (f *farm) chain(cg string) refmodel.State {
	f.t.Helper()
	m := refmodel.New(refmodel.Config{}, nil)
	for gen := uint64(1); ; gen++ {
		r := f.Store().Get(f.t.Context(), store.GetRequest{Key: format.LogKey(cg, gen)})
		if r.Outcome != store.OK {
			return m.State()
		}
		if err := m.ApplyBytes(r.Body); err != nil {
			f.t.Fatalf("%s record %d: %v", cg, gen, err)
		}
	}
}

func (f *farm) owners(groups []string) map[string]string {
	out := map[string]string{}
	for _, cg := range groups {
		out[cg] = f.chain(cg).Owner
	}
	return out
}

func (f *farm) count(action Action) int {
	n := 0
	for _, o := range f.orders {
		if strings.Contains(o, " "+action.String()+" ") {
			n++
		}
	}
	return n
}

func TestSurvivorsTakeOverTheGroupsOfACrashedAgent(t *testing.T) {
	f := newFarm(t, 1, "a", "b", "c")
	groups := f.create("a", "orders", 12)
	f.Advance(2 * list)
	f.crash("a")
	f.Advance(noticed)
	heirs := map[string]int{}
	for _, cg := range groups {
		st := f.chain(cg)
		if want := Winner(cg, []string{"b", "c"}); st.Owner != want || st.Epoch != 2 || st.Head != 2 {
			t.Fatalf("%s: %+v, want %s at epoch 2 with one record", cg, st, want)
		}
		if h := f.heartbeat(st.Owner); !slices.Contains(h.Owned, format.OwnedGroup{CG: cg, Epoch: 2}) {
			t.Fatalf("%s does not claim %s: %+v", st.Owner, cg, h.Owned)
		}
		heirs[st.Owner]++
	}
	if len(heirs) != 2 {
		t.Fatalf("heirs %v", heirs)
	}
	f.Advance(time.Minute)
	if got := f.count(Take); got != len(groups) {
		t.Fatalf("%d takeovers for %d groups:\n%s", got, len(groups), strings.Join(f.orders, "\n"))
	}
}

func TestGroupsAreTakenOverAsSoonAsTheLeaseRunsOut(t *testing.T) {
	for seed := range uint64(40) {
		f := newFarm(t, seed, "a", "b", "c")
		groups := f.create("a", "orders", 6)
		f.Advance(2*list + time.Duration(seed)*131*time.Millisecond)
		f.crash("a")
		f.Advance(lease + 2*time.Second + 50*time.Millisecond)
		for cg, owner := range f.owners(groups) {
			if owner == "a" {
				t.Fatalf("seed %d: %s has no new owner", seed, cg)
			}
		}
	}
}

func TestAQuickRestartTakesItsOwnGroupsBack(t *testing.T) {
	f := newFarm(t, 2, "a", "b", "c")
	groups := f.create("a", "orders", 6)
	f.Advance(2 * list)
	f.crash("a")
	f.Advance(2 * time.Second)
	f.boot("a")
	f.Advance(2 * list)
	for _, cg := range groups {
		if st := f.chain(cg); st.Owner != "a" || st.Epoch != 2 || st.Head != 2 {
			t.Fatalf("%s: %+v", cg, st)
		}
	}
	if f.count(Take) != 0 {
		t.Fatalf("somebody interfered:\n%s", strings.Join(f.orders, "\n"))
	}
}

func TestGroupsMoveToAnAgentThatJoins(t *testing.T) {
	f := newFarm(t, 3, "a")
	groups := f.create("a", "orders", 20)
	f.Advance(time.Minute)
	f.boot("b")
	joined := f.Clock().Now()
	f.Advance(lease)
	for cg, owner := range f.owners(groups) {
		if owner != "a" {
			t.Fatalf("%s moved %v after b joined", cg, f.Clock().Now()-joined)
		}
	}
	f.Advance(3 * time.Minute)
	moved := 0
	for _, cg := range groups {
		want, st := Winner(cg, []string{"a", "b"}), f.chain(cg)
		if st.Owner != want || st.Sealed {
			t.Fatalf("%s: %+v, want %s", cg, st, want)
		}
		if want == "b" {
			moved++
			if st.Epoch != 2 || st.Head != 3 {
				t.Fatalf("%s took more than a seal and an epoch change: %+v", cg, st)
			}
		} else if st.Head != 1 {
			t.Fatalf("%s moved for nothing: %+v", cg, st)
		}
	}
	if moved == 0 || f.count(Hand) != moved {
		t.Fatalf("%d groups moved with %d handoffs", moved, f.count(Hand))
	}
}

func TestAnAgentThatLeavesHandsItsGroupsOverFirst(t *testing.T) {
	f := newFarm(t, 4, "a", "b", "c")
	groups := f.create("a", "orders", 10)
	f.Advance(3 * list)
	ref := f.Call("a", Leave{})
	f.Settle()
	if _, ok := f.Reply(ref); !ok {
		t.Fatal("a did not finish leaving")
	}
	h := f.heartbeat("a")
	if !h.Leaving || len(h.Owned) != 0 {
		t.Fatalf("a said %+v on its way out", h)
	}
	f.crash("a")
	f.Advance(list + list/5)
	for _, cg := range groups {
		st := f.chain(cg)
		if want := Winner(cg, []string{"b", "c"}); st.Owner != want || st.Epoch != 2 || st.Head != 3 {
			t.Fatalf("%s: %+v, want %s within one listing", cg, st, want)
		}
	}
}

// The agent leaves before anybody read a heartbeat that claimed its groups.
// Its last one is all that says they exist.
func TestGroupsNobodyHeardOfAreHandedOver(t *testing.T) {
	for name, back := range map[string]bool{"for good": false, "and is back at once": true} {
		t.Run(name, func(t *testing.T) {
			f := newFarm(t, 10, "a", "b", "c")
			f.Advance(3 * list)
			groups := f.create("a", "orders", 10)
			f.Call("a", Leave{})
			f.Settle()
			f.crash("a")
			within, heirs := list+list/5, []string{"b", "c"}
			if back {
				f.boot("a")
				within, heirs = noticed+3*DefaultLease+5*time.Minute, []string{"a", "b", "c"}
			}
			f.Advance(within)
			for _, cg := range groups {
				if st, want := f.chain(cg), Winner(cg, heirs); st.Sealed || st.Owner != want {
					t.Fatalf("%s: %+v, want %s", cg, st, want)
				}
			}
			f.Advance(2 * list)
			for _, a := range []string{"b", "c"} {
				if h := f.heartbeat(a); len(h.Free) != 0 {
					t.Fatalf("%s still calls %v free", a, h.Free)
				}
			}
		})
	}
}

// Nobody reads the heartbeat of the one before the last owner any more, so
// what it claims must not keep the group from being called free.
func TestAnOldClaimDoesNotHideAFreeGroup(t *testing.T) {
	f := newFarm(t, 11, "a", "b")
	f.Advance(3 * list)
	groups := f.create("a", "orders", 8)
	cg := groups[slices.IndexFunc(groups, func(cg string) bool { return Winner(cg, []string{"a", "b"}) == "a" })]
	f.Advance(list)
	f.crash("a") // its last heartbeat claims the group at epoch 1
	f.ask("b", cg, writer.TakeOver{})
	f.Settle()
	f.ask("b", cg, writer.HandOff{Force: true})
	f.Advance(DefaultHeartbeat)
	if st := f.chain(cg); !st.Sealed || st.Epoch != 2 {
		t.Fatalf("%+v", st)
	}
	if h := f.heartbeat("b"); !slices.Contains(h.Free, cg) {
		t.Fatalf("b says %+v", h)
	}
}

// fail has the store refuse what match picks, without applying it.
func (f *farm) fail(match func(node string, eff core.Effect) bool) {
	f.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		return store.Result{Outcome: store.Transient, Status: 503}, match(node, eff)
	}
}

// The old heartbeat may be all that says which groups there are, so it is
// not overwritten unread.
func TestARestartReadsTheOldHeartbeatBeforeItWritesOne(t *testing.T) {
	f := newFarm(t, 12, "a")
	groups := f.create("a", "orders", 4)
	f.Advance(list)
	before := f.heartbeat("a")
	f.crash("a")
	f.fail(func(node string, eff core.Effect) bool {
		get, ok := eff.(core.StoreGet)
		return ok && node == "a" && get.Key == format.AgentKey("a")
	})
	f.boot("a")
	f.Advance(2 * lease)
	if h := f.heartbeat("a"); h.Incarnation != before.Incarnation {
		t.Fatalf("%+v was replaced by %+v", before, h)
	}
	f.fail(func(string, core.Effect) bool { return false })
	f.Advance(list)
	if h := f.heartbeat("a"); h.Incarnation == before.Incarnation || len(h.Owned) != len(groups) {
		t.Fatalf("a says %+v", h)
	}
}

// If the agent died after the seal, nobody would know of the group.
func TestAGroupIsNotGivenUpBeforeAHeartbeatNamedIt(t *testing.T) {
	f := newFarm(t, 13, "a", "b")
	f.Advance(3 * list)
	f.fail(func(node string, eff core.Effect) bool {
		put, ok := eff.(core.StorePut)
		return ok && node == "a" && put.Key == format.AgentKey("a")
	})
	groups := f.create("a", "orders", 6)
	ref := f.Call("a", Leave{})
	f.Advance(DefaultHeartbeat * 2)
	for _, cg := range groups {
		if st := f.chain(cg); st.Sealed {
			t.Fatalf("%s was sealed and no heartbeat names it: %+v", cg, st)
		}
	}
	if _, ok := f.Reply(ref); ok {
		t.Fatal("a says it left and still has groups")
	}
	f.fail(func(string, core.Effect) bool { return false })
	f.Advance(2 * list)
	if _, ok := f.Reply(ref); !ok {
		t.Fatal("a did not finish leaving")
	}
	for _, cg := range groups {
		if st := f.chain(cg); st.Owner != "b" {
			t.Fatalf("%s: %+v", cg, st)
		}
	}
}

// The agent is back before anyone looked, so its groups belong to it again.
// But the new process never heard of them, and the ones who did are not the
// ones to take them. Somebody has to.
func TestGroupsOfALeaverThatIsBackAtOnceAreNotForgotten(t *testing.T) {
	f := newFarm(t, 8, "a", "b", "c")
	groups := f.create("a", "orders", 12)
	f.Advance(3 * list)
	f.Call("a", Leave{})
	f.Settle()
	f.crash("a")
	f.boot("a")
	f.Advance(noticed + 2*DefaultLease)
	for _, cg := range groups {
		if st := f.chain(cg); st.Sealed || st.Epoch < 2 {
			t.Fatalf("%s has no owner: %+v", cg, st)
		}
	}
	f.Advance(5 * time.Minute)
	for _, cg := range groups {
		if st, want := f.chain(cg), Winner(cg, []string{"a", "b", "c"}); st.Owner != want {
			t.Fatalf("%s: %+v, want %s in the end", cg, st, want)
		}
	}
}

func TestEachMoveIsOrderedOnce(t *testing.T) {
	f := newFarm(t, 9, "a", "b")
	groups := f.create("a", "orders", 8)
	f.Advance(3 * list)
	f.Call("a", Leave{})
	f.Settle()
	f.crash("a")
	f.Advance(noticed)
	if h, k := f.count(Hand), f.count(Take); h != len(groups) || k != len(groups) {
		t.Fatalf("%d groups handed over with %d orders and taken with %d:\n%s", len(groups), h, k, strings.Join(f.orders, "\n"))
	}
}

func TestTheLastAgentLeavesWithoutSealing(t *testing.T) {
	f := newFarm(t, 5, "a")
	groups := f.create("a", "orders", 3)
	f.Advance(3 * list)
	ref := f.Call("a", Leave{})
	f.Settle()
	if _, ok := f.Reply(ref); !ok {
		t.Fatal("a did not finish leaving")
	}
	for _, cg := range groups {
		if st := f.chain(cg); st.Sealed || st.Head != 1 {
			t.Fatalf("%s: %+v", cg, st)
		}
	}
}

// Everybody died and new agents took their place. Only the heartbeats that
// were left behind say which groups there are.
func TestNewAgentsFindTheGroupsOfThoseBeforeThem(t *testing.T) {
	f := newFarm(t, 6, "a", "b")
	groups := append(f.create("a", "orders", 4), f.create("b", "users", 4)...)
	f.Advance(2 * list)
	f.crash("a")
	f.crash("b")
	f.boot("x")
	f.boot("y")
	f.Advance(noticed)
	for _, cg := range groups {
		if st, want := f.chain(cg), Winner(cg, []string{"x", "y"}); st.Owner != want || st.Epoch != 2 {
			t.Fatalf("%s: %+v, want %s", cg, st, want)
		}
	}
}

func TestAnAgentThatKeepsRestartingGetsNoGroups(t *testing.T) {
	f := newFarm(t, 7, "a")
	groups := f.create("a", "orders", 10)
	f.Advance(time.Minute)
	for range 12 {
		f.boot("b")
		f.Advance(7 * time.Second)
		f.crash("b")
		f.Advance(15 * time.Second)
	}
	for _, cg := range groups {
		if st := f.chain(cg); st.Owner != "a" || st.Head != 1 {
			t.Fatalf("%s: %+v", cg, st)
		}
	}
}

func TestAPausedOwnerLearnsItWasReplaced(t *testing.T) {
	f := newFarm(t, 8, "a", "b")
	f.create("a", "orders", 4)
	f.Advance(2 * list)
	f.each("a", f.Pause)
	f.Advance(noticed)
	f.each("a", f.Resume)
	f.Advance(2 * list)
	for _, g := range f.view("a").Groups {
		if g.Owner != "b" || g.Epoch != 2 {
			t.Fatalf("a still thinks %+v", g)
		}
	}
	if h := f.heartbeat("a"); len(h.Owned) != 0 {
		t.Fatalf("a still claims %+v", h.Owned)
	}
}

func (f *farm) locate(agent, cg, owner string) Location {
	f.t.Helper()
	r, ok := f.Reply(f.Call(agent, Locate{CG: cg, Owner: owner}))
	if !ok {
		f.t.Fatal("Locate was not answered")
	}
	return r.(Location)
}

func TestLocateLooksPastADeadOwner(t *testing.T) {
	f := newFarm(t, 9, "a", "b", "c")
	f.create("a", "orders", 1)
	f.Advance(2 * list)
	if l := f.locate("b", "orders.g0", "a"); l.Agent != "a" || l.Endpoint != "http://a:9090" || l.Self {
		t.Fatalf("%+v", l)
	}
	if l := f.locate("b", "users.g9", "stranger"); l.Agent != "stranger" || l.Endpoint != "" {
		t.Fatalf("an owner nobody has heard of: %+v", l)
	}
	// A group nobody claims, whose owner is dead.
	f.crash("a")
	f.Advance(noticed)
	heir := Winner("users.g7", []string{"b", "c"})
	other := map[string]string{"b": "c", "c": "b"}[heir]
	if l := f.locate(other, "users.g7", "a"); l.Agent != heir || l.Self || l.Endpoint != "http://"+heir+":9090" {
		t.Fatalf("%+v", l)
	}
	if l := f.locate(heir, "users.g7", "a"); !l.Self || !slices.Equal(l.Spare, []string{other}) {
		t.Fatalf("%+v", l)
	}
	// One the chain of the local writer is behind on.
	owner := f.chain("orders.g0").Owner
	if l := f.locate(map[string]string{"b": "c", "c": "b"}[owner], "orders.g0", "a"); l.Agent != owner {
		t.Fatalf("%+v, owner %s", l, owner)
	}
}

// Whatever happened before, once things calm down every group is served by
// the agent it belongs on, all agents agree, and nothing moves any more.
func TestEveryGroupEndsUpWhereItBelongsAndStaysThere(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		all := []string{"a", "b", "c", "d", "e"}
		f := newFarm(t, rapid.Uint64().Draw(rt, "seed"), all...)
		f.Shuffle = true
		groups := append(f.create("a", "orders", 5), f.create("b", "users", 3)...)
		up := map[string]bool{}
		for _, a := range all {
			up[a] = true
		}
		for range rapid.IntRange(1, 14).Draw(rt, "steps") {
			a := rapid.SampledFrom(all).Draw(rt, "agent")
			switch what := rapid.SampledFrom([]string{"crash", "crash", "boot", "boot", "pause", "resume", "cut", "join", "leave"}).Draw(rt, "what"); {
			case (what == "crash" || what == "leave") && up[a]:
				if what == "leave" && !f.Paused(a) {
					f.Call(a, Leave{})
					f.Advance(time.Second)
				}
				f.crash(a)
				up[a] = false
			case what == "boot" && !up[a]:
				f.boot(a)
				up[a] = true
			case what == "pause" && up[a]:
				f.each(a, f.Pause)
			case what == "resume" && up[a]:
				f.each(a, f.Resume)
			case what == "cut":
				f.cut[a] = true
			case what == "join":
				delete(f.cut, a)
			}
			f.Advance(time.Duration(rapid.IntRange(0, 25_000).Draw(rt, "ms")) * time.Millisecond)
		}
		clear(f.cut)
		if !slices.ContainsFunc(all, func(a string) bool { return up[a] }) {
			f.boot("a")
			up["a"] = true
		}
		var alive []string
		for _, a := range all {
			if up[a] {
				alive = append(alive, a)
				f.each(a, f.Resume)
			}
		}
		// Nobody knows of a group whose only owner died before its first
		// heartbeat, until somebody asks for it.
		for _, a := range alive {
			for _, cg := range groups {
				f.writer(a, cg)
			}
		}
		f.Advance(4 * time.Minute)
		before := map[string]refmodel.State{}
		for _, cg := range groups {
			st := f.chain(cg)
			if st.Owner != Winner(cg, alive) || st.Sealed {
				rt.Fatalf("%s: owner %s at epoch %d, sealed %v, belongs on %s\n%s", cg, st.Owner, st.Epoch, st.Sealed, Winner(cg, alive), strings.Join(f.orders, "\n"))
			}
			before[cg] = st
		}
		f.Advance(2 * time.Minute)
		for _, cg := range groups {
			if st := f.chain(cg); st.Head != before[cg].Head {
				rt.Fatalf("%s moved again: head %d, then %d", cg, before[cg].Head, st.Head)
			}
		}
		for _, a := range alive {
			for _, g := range f.view(a).Groups {
				if g.Owner != before[g.CG].Owner || g.Epoch != before[g.CG].Epoch || g.Assigned != g.Owner {
					rt.Fatalf("%s thinks %+v, the chain says %+v", a, g, before[g.CG])
				}
			}
		}
	})
}
