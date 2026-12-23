package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func groupsWorld(seed uint64) Config {
	return Config{
		Seed: seed, Agents: agentNames(2), Writer: SimWriter(),
		Topics:    []Topic{{Name: "orders", Partitions: 2, CGSize: 1}},
		Producers: 3, Groups: 2, Members: [2]int{2, 3}, MemberCrash: Percent(5),
		Store: StoreConfig{Faults: StoreFaults{Rules: []StoreRule{
			{Kind: LostReply, P: Percent(10), Op: store.OpPut, Match: "groups/"},
			{Kind: ErrorAfter, P: Percent(5), Op: store.OpPut, Match: "groups/"},
		}}},
		Keep: true,
	}
}

// Members race for each slot of their group's chain, crash and resume, and
// the chain ends at the head of the partition once they drain.
func TestConsumerGroupsCommitRaceAndResume(t *testing.T) {
	raced, crashed, readBack := 0, 0, 0
	for seed := range seeds(t, 40) {
		w := NewWorld(groupsWorld(seed))
		r := w.Run()
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		raced += strings.Count(r.Trace, " offsets.raced ")
		crashed += strings.Count(r.Trace, " member.crash ")
		readBack += strings.Count(r.Trace, " store.timeout ")
		b := coretest.Bucket(w.Store().Memory().Snapshot())
		// A probe writes as the quiet begins, before or after a group drains.
		logs, probes := map[format.PartitionRef]int{}, map[format.PartitionRef]int{}
		for _, a := range w.acks {
			if strings.HasPrefix(a.Client, "probe-") {
				probes[a.Ref] += len(a.Records)
			} else {
				logs[a.Ref] += len(a.Records)
			}
		}
		for _, g := range w.consumerGroups {
			if len(g.acked) == 0 {
				t.Fatalf("seed %d: %s committed nothing", seed, g.name)
			}
			last := keys(b, g.prefix())
			final, err := format.DecodeOffsetCommit(b[last[len(last)-1]])
			if err != nil {
				t.Fatal(err)
			}
			if n := int(final.Offset); n != logs[g.ref] && n != logs[g.ref]+probes[g.ref] {
				t.Fatalf("seed %d: %s ends at %d, the log holds %d", seed, g.name, final.Offset, logs[g.ref])
			}
		}
	}
	if raced == 0 || crashed == 0 || readBack == 0 {
		t.Fatalf("%d races, %d crashes, %d timeouts: a path went untried", raced, crashed, readBack)
	}
}

func checkedGroups(t *testing.T) (*World, coretest.Bucket, *ConsumerGroup) {
	t.Helper()
	cfg := groupsWorld(3)
	cfg.Store, cfg.MemberCrash, cfg.Keep = StoreConfig{}, 0, false
	w := NewWorld(cfg)
	if r := w.Run(); !r.OK() {
		t.Fatal(r.Violations)
	}
	b := coretest.Bucket(w.Store().Memory().Snapshot())
	for _, g := range w.consumerGroups {
		if len(keys(b, g.prefix())) >= 3 {
			return w, b, g
		}
	}
	t.Fatal("no group committed three times")
	return nil, nil, nil
}

// offsetRecord is gen of g's chain on top of whatever prev holds.
func offsetRecord(t *testing.T, g *ConsumerGroup, gen, offset uint64, prev []byte) []byte {
	t.Helper()
	c := &format.OffsetCommit{Format: 1, Cluster: "sim", Group: g.name, Topic: g.ref.Topic, Partition: g.ref.Partition, Gen: gen, Offset: offset, Member: "x", Agent: "agent-a"}
	if gen > 1 {
		c.Prev = &format.PrevLink{Gen: gen - 1, SHA256: format.SumSHA256(prev)}
	}
	raw, err := format.EncodeOffsetCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestCheckCatchesBrokenOffsetChains(t *testing.T) {
	for name, damage := range map[string]func(coretest.Bucket, *ConsumerGroup, []string){
		"a hole": func(b coretest.Bucket, _ *ConsumerGroup, ks []string) { delete(b, ks[1]) },
		"past the log": func(b coretest.Bucket, g *ConsumerGroup, ks []string) {
			n := uint64(len(ks))
			b[ks[n-1]] = offsetRecord(t, g, n, 1<<40, b[ks[n-2]])
		},
		"backwards": func(b coretest.Bucket, g *ConsumerGroup, ks []string) {
			n := uint64(len(ks))
			b[g.chain.Key(n+1)] = offsetRecord(t, g, n+1, 0, b[ks[n-1]])
		},
		"another history": func(b coretest.Bucket, g *ConsumerGroup, ks []string) {
			b[g.chain.Key(uint64(len(ks)+1))] = offsetRecord(t, g, uint64(len(ks)+1), 1<<20, nil)
		},
		"another chain": func(b coretest.Bucket, g *ConsumerGroup, ks []string) {
			o := *g
			o.name = "other"
			b[ks[0]] = offsetRecord(t, &o, 1, 1, nil)
		},
		"garbled":     func(b coretest.Bucket, _ *ConsumerGroup, ks []string) { b[ks[0]] = []byte("{") },
		"a stray key": func(b coretest.Bucket, g *ConsumerGroup, _ []string) { b[g.prefix()+"7.json"] = nil },
		"acked missing": func(b coretest.Bucket, _ *ConsumerGroup, ks []string) {
			for _, k := range ks {
				delete(b, k)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			w, b, g := checkedGroups(t)
			if v := w.check(b); len(v) != 0 {
				t.Fatalf("clean: %v", v)
			}
			damage(b, g, keys(b, g.prefix()))
			caught(t, w.check(b), "INV-14")
		})
	}
}

// What members are told is checked as they hear it, against the chain.
func TestWatcherChecksWhatMembersAreTold(t *testing.T) {
	type told struct {
		body  any
		floor uint64
		res   offsets.Result
	}
	for name, tc := range map[string]struct {
		make func(g *ConsumerGroup, recs []*format.OffsetCommit) told
		ok   bool
	}{
		"the newest": {func(g *ConsumerGroup, recs []*format.OffsetCommit) told {
			return told{offsets.Read{Chain: g.chain}, uint64(len(recs)), offsets.Result{Code: core.OK, Commit: recs[len(recs)-1]}}
		}, true},
		"an old one": {func(g *ConsumerGroup, recs []*format.OffsetCommit) told {
			return told{offsets.Read{Chain: g.chain}, uint64(len(recs)), offsets.Result{Code: core.OK, Commit: recs[0]}}
		}, false},
		"nothing": {func(g *ConsumerGroup, _ []*format.OffsetCommit) told {
			return told{offsets.Read{Chain: g.chain}, 1, offsets.Result{Code: core.OK}}
		}, false},
		"one that never was": {func(g *ConsumerGroup, recs []*format.OffsetCommit) told {
			c := *recs[0]
			c.Gen = uint64(len(recs)) + 1
			return told{offsets.Read{Chain: g.chain}, 0, offsets.Result{Code: core.OK, Commit: &c}}
		}, false},
		"it landed": {func(g *ConsumerGroup, recs []*format.OffsetCommit) told {
			return told{commitOf(g, recs[0], 0), 9, offsets.Result{Code: core.OK, Commit: recs[0]}}
		}, true},
		"another's landed": {func(g *ConsumerGroup, recs []*format.OffsetCommit) told {
			return told{commitOf(g, recs[0], 0), 0, offsets.Result{Code: core.OK, Commit: recs[1]}}
		}, false},
		"it lost, but landed": {func(g *ConsumerGroup, recs []*format.OffsetCommit) told {
			return told{commitOf(g, recs[1], 1), 0, offsets.Result{Code: core.OffsetConflict, Commit: recs[len(recs)-1]}}
		}, false},
		"it lost": {func(g *ConsumerGroup, recs []*format.OffsetCommit) told {
			c := commitOf(g, recs[1], 1)
			c.Metadata = "another"
			return told{c, 0, offsets.Result{Code: core.OffsetConflict, Commit: recs[len(recs)-1]}}
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			w, _, g := checkedGroups(t)
			x := tc.make(g, w.watch.offsets[g.chain].recs)
			w.watch.offsetTold(g.members[0], &question{body: x.body, floor: x.floor}, "agent-a", &x.res)
			if tc.ok != (len(w.violations) == 0) {
				t.Fatalf("%v", w.violations)
			}
			if !tc.ok {
				caught(t, w.violations, "INV-14")
			}
		})
	}
}

func commitOf(g *ConsumerGroup, rec *format.OffsetCommit, on uint64) offsets.Commit {
	return offsets.Commit{Chain: g.chain, Offset: rec.Offset, Member: rec.Member, Metadata: rec.Metadata, On: &on}
}

// An agent refuses an offset the log does not reach, as the server does.
func TestAgentsRefuseOffsetsPastTheLog(t *testing.T) {
	w, _, g := checkedGroups(t)
	end := uint64(len(w.watch.l.logs[g.ref]))
	got := map[uint64]core.Code{}
	for _, off := range []uint64{0, end, end + 1} {
		a := w.agents[1]
		a.p.Deliver(func() {
			a.commitOffset(offsets.Commit{Chain: format.OffsetChain{Group: "fresh", Topic: g.ref.Topic, Partition: g.ref.Partition}, Offset: off, Member: "x"},
				func(b any) { got[off] = b.(offsets.Result).Code })
		})
		w.s.Run(func() bool { return got[off] != 0 }, Limits{Events: 1 << 40, Time: time.Hour})
	}
	if got[0] != core.OK || got[end] != core.OK || got[end+1] != core.OffsetOutOfRange {
		t.Fatalf("%v with %d records", got, end)
	}
}

func TestProducersChangeRate(t *testing.T) {
	modes := map[string]int{}
	for seed := range seeds(t, 20) {
		cfg := Config{Seed: seed, Writer: SimWriter(), Producers: 3, Batches: [2]int{20, 30}, Think: 20_000_000, RateChange: Percent(30), Keep: true}
		r := NewWorld(cfg).Run()
		if !r.OK() || r.Acked != r.Batches {
			t.Fatalf("seed %d: %d of %d acked, %v", seed, r.Acked, r.Batches, r.Violations)
		}
		for _, m := range []string{"steady", "burst", "slow"} {
			modes[m] += strings.Count(r.Trace, "producer.rate mode="+m)
		}
	}
	for m, n := range modes {
		if n == 0 {
			t.Fatalf("no producer went %s: %v", m, modes)
		}
	}
}

// A member has a fetch and an offset request in flight to the same agent.
// When it dies both are lost, and between them they move on by one agent.
func TestAMemberLeavesADeadAgentOnce(t *testing.T) {
	for _, n := range []int{2, 3} {
		cfg := groupsWorld(1)
		cfg.Agents = agentNames(n)
		w := NewWorld(cfg)
		m := w.consumerGroups[0].members[0]
		m.target = cfg.Agents[0]
		m.asking = &question{to: m.target}
		m.polled = m.target
		m.lost()
		m.again(m.asking)
		if m.target != cfg.Agents[1] {
			t.Errorf("of %d agents the member went from %s to %s", n, cfg.Agents[0], m.target)
		}
	}
}
