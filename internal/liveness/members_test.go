package liveness

import (
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const (
	beat  = 2 * time.Second
	list  = 5 * time.Second
	lease = 10 * time.Second
	// noticed is how long a dead agent can go unnoticed: a lease timeout,
	// up to one listing before its last change was read, and the jitter.
	noticed = lease + 2*list
)

type cluster struct {
	t *testing.T
	*coretest.Driver
	seed uint64
	tune func(*Config)
	// cut agents get no answer from the store, and to those of an ageless one
	// it does not say when an object was written.
	cut     map[string]bool
	ageless bool
	// hosted are the writers running, as agent/group.
	hosted map[string]bool
}

func newCluster(t *testing.T, seed uint64, agents ...string) *cluster {
	t.Helper()
	return newClusterWith(t, seed, func(*Config) {}, agents...)
}

func newClusterWith(t *testing.T, seed uint64, tune func(*Config), agents ...string) *cluster {
	t.Helper()
	clock := env.NewManual(seed)
	c := &cluster{t: t, Driver: coretest.New(memory.New(memory.Config{Clock: clock, Seed: seed}), clock, seed), seed: seed, tune: tune, cut: map[string]bool{}, hosted: map[string]bool{}}
	c.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if get, ok := eff.(core.StoreGet); ok && c.ageless && !c.cut[node] {
			r := c.Store().Get(t.Context(), get.Request())
			r.Age = 0
			return r, true
		}
		return store.Result{Outcome: store.Transient, Status: 503}, c.cut[node]
	}
	for _, a := range agents {
		c.boot(a)
	}
	return c
}

func config(agent string) Config {
	return Config{Cluster: "c1", Agent: agent, Endpoint: "http://" + agent + ":9090", Heartbeat: beat, Listing: list, Lease: lease, MinDwell: 30 * time.Second}
}

func (c *cluster) boot(agent string) *Machine {
	c.t.Helper()
	cfg := config(agent)
	c.tune(&cfg)
	m, err := New(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.seed++
	c.Add(agent, m, c.seed)
	c.Start(agent)
	return m
}

func (c *cluster) kill(agent string) { c.Crash(agent, func(core.Effect) bool { return false }) }

func (c *cluster) view(agent string) View {
	c.t.Helper()
	r, ok := c.Reply(c.Call(agent, Look{}))
	if !ok {
		c.t.Fatalf("%s did not answer Look", agent)
	}
	return r.(View)
}

// state is how observer sees agent: "" if it never heard of it.
func (c *cluster) state(observer, agent string) State {
	c.t.Helper()
	for _, a := range c.view(observer).Agents {
		if a.Agent == agent {
			return a.State
		}
	}
	return ""
}

func (c *cluster) live(observer string) []string {
	c.t.Helper()
	var out []string
	for _, a := range c.view(observer).Agents {
		if a.State == Live {
			out = append(out, a.Agent)
		}
	}
	return out
}

func (c *cluster) heartbeat(agent string) *format.Heartbeat {
	c.t.Helper()
	r := c.Store().Get(c.t.Context(), store.GetRequest{Key: format.AgentKey(agent)})
	if r.Outcome != store.OK {
		c.t.Fatalf("no heartbeat of %s: %v", agent, r.Outcome)
	}
	h, err := format.DecodeHeartbeat(r.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return h
}

func (c *cluster) put(agent string, body []byte) {
	c.t.Helper()
	if r := c.Store().Put(c.t.Context(), store.PutRequest{Key: format.AgentKey(agent), Body: body}); r.Outcome != store.OK {
		c.t.Fatal(r.Outcome)
	}
}

func TestHeartbeatsKeepGoingOut(t *testing.T) {
	c := newCluster(t, 1, "a")
	c.Advance(time.Second)
	first := c.heartbeat("a")
	if first.Seq != 1 || first.Cluster != "c1" || first.Endpoint != "http://a:9090" || first.Leaving {
		t.Fatalf("%+v", first)
	}
	c.Advance(10 * beat)
	h := c.heartbeat("a")
	if h.Incarnation != first.Incarnation || h.Seq < 9 || h.Seq > 13 {
		t.Fatalf("after ten intervals %+v", h)
	}
	c.kill("a")
	c.boot("a")
	c.Advance(time.Second)
	if again := c.heartbeat("a"); again.Incarnation == first.Incarnation || again.Seq != 1 {
		t.Fatalf("a restart kept its incarnation: %+v", again)
	}
}

func TestAgentsFindEachOtherAndNoticeACrash(t *testing.T) {
	c := newCluster(t, 2, "a", "b", "c")
	c.Advance(2 * list)
	for _, a := range []string{"a", "b", "c"} {
		if got := c.live(a); !slices.Equal(got, []string{"a", "b", "c"}) {
			t.Fatalf("%s sees %v", a, got)
		}
	}
	c.kill("b")
	c.Advance(lease - beat)
	if s := c.state("a", "b"); s != Live {
		t.Fatalf("b is %q before its lease ran out", s)
	}
	c.Advance(noticed - lease + beat)
	for _, a := range []string{"a", "c"} {
		if got := c.live(a); !slices.Equal(got, []string{"a", "c"}) {
			t.Fatalf("%s sees %v after the crash", a, got)
		}
		if s := c.state(a, "b"); s != Dead {
			t.Fatalf("b is %q", s)
		}
	}
	c.boot("b")
	c.Advance(5 * list)
	if got := c.live("a"); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("a sees %v after b came back", got)
	}
}

// died runs three agents, kills b at some point and returns how long after
// its last heartbeat a presumes it dead.
func died(t *testing.T, seed uint64, ageless bool) time.Duration {
	t.Helper()
	c := newCluster(t, seed, "a", "b", "c")
	c.ageless = ageless
	c.Advance(3*list + time.Duration(seed%61)*97*time.Millisecond)
	var last time.Duration
	reads := 0
	hold := c.Intercept
	c.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if _, ok := heartbeatOf("b", node, eff); ok {
			last, reads = c.Clock().Now(), 0
		}
		if get, ok := eff.(core.StoreGet); ok && node == "a" && get.Key == format.AgentKey("b") {
			reads++
		}
		return hold(node, eff)
	}
	c.Advance(beat * 5 / 4)
	c.kill("b")
	for c.state("a", "b") != Dead {
		if c.Advance(20 * time.Millisecond); c.Clock().Now()-last > time.Minute {
			t.Fatalf("seed %d: nobody noticed", seed)
		}
	}
	if reads > 4 {
		t.Fatalf("seed %d: it took %d reads", seed, reads)
	}
	return c.Clock().Now() - last
}

// How old a heartbeat is already when it is read first is what the store
// says, to the second. And nobody waits for the next round to look again.
func TestACrashIsNoticedWhenTheLeaseRunsOut(t *testing.T) {
	for seed := range uint64(200) {
		if took := died(t, seed, false); took < lease || took > lease+2*time.Second+50*time.Millisecond {
			t.Fatalf("seed %d: noticed after %v", seed, took)
		}
	}
}

// A store that does not say costs the time since the round before.
func TestACrashIsNoticedOnAStoreWithoutAges(t *testing.T) {
	for seed := range uint64(200) {
		if took := died(t, seed, true); took < lease || took > lease+list*11/10+50*time.Millisecond {
			t.Fatalf("seed %d: noticed after %v", seed, took)
		}
	}
}

// However wrong the clock of a store is, an agent is not taken for dead
// because of it.
func TestAStoreWithAWrongClockKillsNobody(t *testing.T) {
	c := newCluster(t, 12, "a", "b")
	c.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		get, ok := eff.(core.StoreGet)
		if !ok {
			return store.Result{}, false
		}
		r := c.Store().Get(t.Context(), get.Request())
		r.Age = time.Hour
		return r, true
	}
	c.Advance(2 * list)
	for range 600 {
		c.Advance(100 * time.Millisecond)
		if s := c.state("a", "b"); s != Live {
			t.Fatalf("b is %q at %v", s, c.Clock().Now())
		}
	}
}

// Another look costs a request, so only those get one that seem to be gone.
func TestLiveAgentsAreReadOnceARound(t *testing.T) {
	c := newCluster(t, 11, "a", "b", "c")
	c.Advance(3 * list)
	rounds, reads := 0, 0
	c.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		switch eff.(type) {
		case core.StoreList:
			rounds++
		case core.StoreGet:
			reads++
		}
		return store.Result{}, false
	}
	c.Advance(100 * list)
	if rounds < 250 || reads > 2*rounds {
		t.Fatalf("%d reads in %d rounds", reads, rounds)
	}
}

func TestARestartWithinTheLeaseIsNotADeath(t *testing.T) {
	c := newCluster(t, 3, "a", "b")
	c.Advance(2 * list)
	c.kill("b")
	c.Advance(lease / 2)
	c.boot("b")
	for range 40 {
		c.Advance(time.Second)
		if s := c.state("a", "b"); s != Live {
			t.Fatalf("b is %q at %v", s, c.Clock().Now())
		}
	}
}

// The clock jumps while an observer is stopped. What it last read is old by
// then, which says nothing about the agents it read it from.
func TestAPausedObserverDoesNotWakeUpToADeadCluster(t *testing.T) {
	c := newCluster(t, 4, "a", "b", "c")
	c.Advance(3 * list)
	c.Pause("a")
	c.Advance(10 * time.Minute)
	c.Resume("a")
	for range 60 {
		c.Advance(500 * time.Millisecond)
		if got := c.live("a"); !slices.Contains(got, "b") || !slices.Contains(got, "c") {
			t.Fatalf("a sees %v at %v", got, c.Clock().Now())
		}
	}
}

// Some miss a heartbeat before the store is gone for all.
func TestAStoreOutageKillsNobody(t *testing.T) {
	for seed := range uint64(150) {
		c := newClusterWith(t, seed, func(cfg *Config) { cfg.Listing += time.Duration(seed%2) * time.Second }, "a", "b", "c")
		c.Advance(3*list + time.Duration(seed)*137*time.Millisecond)
		c.cut["b"] = true
		c.Advance(time.Duration(seed%5) * beat / 4)
		for _, a := range []string{"a", "b", "c"} {
			c.cut[a] = true
		}
		c.Advance(5 * time.Minute)
		if got := c.live("a"); slices.Contains(got, "a") {
			t.Fatalf("a counts itself among %v although no heartbeat of it lands", got)
		}
		clear(c.cut)
		for range 60 {
			c.Advance(500 * time.Millisecond)
			if s := c.state("a", "b"); s != Live {
				t.Fatalf("seed %d: b is %q %v", seed, s, c.Clock().Now())
			}
		}
		if got := c.live("a"); !slices.Equal(got, []string{"a", "b", "c"}) {
			t.Fatalf("a sees %v once the store is back", got)
		}
	}
}

func TestAnAgentThatCannotWriteIsNoticedByOthersAndByItself(t *testing.T) {
	c := newCluster(t, 6, "a", "b")
	c.Advance(3 * list)
	c.cut["b"] = true
	c.Advance(noticed)
	if s := c.state("a", "b"); s != Dead {
		t.Fatalf("b is %q to a", s)
	}
	if s := c.state("b", "b"); s != Dead {
		t.Fatalf("b is %q to itself", s)
	}
	if s := c.state("b", "a"); s != Live {
		t.Fatalf("a is %q to b, which has not read anything since", s)
	}
}

func TestWhatIsNotAHeartbeatIsIgnored(t *testing.T) {
	c := newCluster(t, 7, "a")
	c.put("garbled", []byte(`{"format":1`))
	other, _ := format.EncodeHeartbeat(&format.Heartbeat{Format: 1, Cluster: "c2", Agent: "foreign", Incarnation: format.NewULID(1, [10]byte{}), Seq: 1})
	c.put("foreign", other)
	c.put("misfiled", other)
	if r := c.Store().Put(t.Context(), store.PutRequest{Key: "agents/not an id.json", Body: other}); r.Outcome != store.OK {
		t.Fatal(r.Outcome)
	}
	c.Advance(noticed)
	if got := c.view("a").Agents; len(got) != 1 {
		t.Fatalf("a sees %+v", got)
	}
}

// LIST is only a hint: agents already known are read without it.
func TestKnownAgentsAreFollowedWithoutList(t *testing.T) {
	c := newCluster(t, 8, "a", "b")
	c.Advance(2 * list)
	c.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		_, isList := eff.(core.StoreList)
		return store.Result{Outcome: store.Transient}, isList
	}
	c.Advance(time.Minute)
	if s := c.state("a", "b"); s != Live {
		t.Fatalf("b is %q", s)
	}
	c.kill("b")
	c.Advance(noticed)
	if s := c.state("a", "b"); s != Dead {
		t.Fatalf("b is %q", s)
	}
}

func TestManyAgentsAreFoundAcrossListPages(t *testing.T) {
	c := newCluster(t, 9)
	for _, a := range names("agent", 25) {
		h, _ := format.EncodeHeartbeat(&format.Heartbeat{Format: 1, Cluster: "c1", Agent: a, Incarnation: format.NewULID(1, [10]byte{}), Seq: 1})
		c.put(a, h)
	}
	m, err := New(Config{Cluster: "c1", Agent: "a", Heartbeat: beat, Listing: list, Lease: lease, ListPage: 4})
	if err != nil {
		t.Fatal(err)
	}
	c.Add("a", m, 1)
	c.Start("a")
	c.Advance(list)
	if got := len(c.view("a").Agents); got != 26 {
		t.Fatalf("a sees %d agents", got)
	}
}

// Agents gone for good must not cost a read every round for ever.
func TestDeadAgentsAreReadLessOften(t *testing.T) {
	c := newCluster(t, 10, "a", "b")
	c.Advance(2 * list)
	c.kill("b")
	c.Advance(noticed)
	reads := 0
	c.Intercept = func(_ string, eff core.Effect) (store.Result, bool) {
		if _, ok := eff.(core.StoreGet); ok {
			reads++
		}
		return store.Result{}, false
	}
	c.Advance(40 * list)
	if reads < 8 || reads > 12 {
		t.Fatalf("%d reads of a dead agent in 40 rounds", reads)
	}
}

func TestConfigIsChecked(t *testing.T) {
	for name, tune := range map[string]func(*Config){
		"cluster":  func(c *Config) { c.Cluster = "" },
		"agent":    func(c *Config) { c.Agent = "a/b" },
		"endpoint": func(c *Config) { c.Endpoint = "a:9090" },
		"lease":    func(c *Config) { c.Lease = c.Heartbeat },
	} {
		cfg := config("a")
		tune(&cfg)
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Whatever crashes, pauses and outages happen, an agent that is up and can
// reach the store is seen as live again soon after, and one that is down is not.
func TestMembershipSettlesOnWhoIsUp(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		all := []string{"a", "b", "c", "d"}
		c := newCluster(t, rapid.Uint64().Draw(rt, "seed"), all...)
		c.Shuffle = true
		up := map[string]bool{"a": true, "b": true, "c": true, "d": true}
		for range rapid.IntRange(1, 25).Draw(rt, "steps") {
			a := rapid.SampledFrom(all).Draw(rt, "agent")
			switch what := rapid.SampledFrom([]string{"crash", "boot", "pause", "resume", "cut", "join"}).Draw(rt, "what"); {
			case what == "crash" && up[a]:
				c.kill(a)
				up[a] = false
			case what == "boot" && !up[a]:
				c.boot(a)
				up[a] = true
			case what == "pause" && up[a]:
				c.Pause(a)
			case what == "resume":
				c.Resume(a)
			case what == "cut":
				c.cut[a] = true
			case what == "join":
				delete(c.cut, a)
			}
			c.Advance(time.Duration(rapid.IntRange(0, 20_000).Draw(rt, "ms")) * time.Millisecond)
		}
		clear(c.cut)
		var want []string
		for _, a := range all {
			c.Resume(a)
			if up[a] {
				want = append(want, a)
			}
		}
		c.Advance(noticed + 5*list)
		for _, a := range want {
			if got := c.live(a); !slices.Equal(got, want) {
				rt.Fatalf("%s sees %v, up are %v", a, got, want)
			}
		}
	})
}
