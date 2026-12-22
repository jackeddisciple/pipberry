package sim

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core/coretest"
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
			last := keys(b, offsetPrefix(g.name, g.ref))
			var final OffsetCommit
			if err := jsonDecode(b[last[len(last)-1]], &final); err != nil {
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
		if len(keys(b, offsetPrefix(g.name, g.ref))) >= 3 {
			return w, b, g
		}
	}
	t.Fatal("no group committed three times")
	return nil, nil, nil
}

func TestCheckCatchesBrokenOffsetChains(t *testing.T) {
	put := func(b coretest.Bucket, key string, c OffsetCommit) { b[key] = c.encode() }
	for name, damage := range map[string]func(coretest.Bucket, *ConsumerGroup, []string){
		"a hole": func(b coretest.Bucket, _ *ConsumerGroup, ks []string) { delete(b, ks[1]) },
		"past the log": func(b coretest.Bucket, _ *ConsumerGroup, ks []string) {
			put(b, ks[len(ks)-1], OffsetCommit{Gen: uint64(len(ks)), Offset: 1 << 40, Member: "x"})
		},
		"backwards": func(b coretest.Bucket, g *ConsumerGroup, ks []string) {
			put(b, format.OffsetKey(g.name, g.ref.Topic, g.ref.Partition, uint64(len(ks)+1)), OffsetCommit{Gen: uint64(len(ks) + 1), Member: "x"})
		},
		"garbled":       func(b coretest.Bucket, _ *ConsumerGroup, ks []string) { b[ks[0]] = []byte("{") },
		"a stray key":   func(b coretest.Bucket, g *ConsumerGroup, _ []string) { b[offsetPrefix(g.name, g.ref)+"7.json"] = nil },
		"acked missing": func(b coretest.Bucket, g *ConsumerGroup, _ []string) { b[g.acked[0].Key] = []byte(`{"gen":1}`) },
	} {
		t.Run(name, func(t *testing.T) {
			w, b, g := checkedGroups(t)
			if v := w.check(b); len(v) != 0 {
				t.Fatalf("clean: %v", v)
			}
			damage(b, g, keys(b, offsetPrefix(g.name, g.ref)))
			caught(t, w.check(b), "INV-14")
		})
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

func TestOffsetKeysParse(t *testing.T) {
	ref := format.PartitionRef{Topic: "orders", Partition: 3}
	p := offsetPrefix("g", ref)
	if g, ok := parseOffsetGen(p, format.OffsetKey("g", "orders", 3, 42)); !ok || g != 42 || !strings.HasPrefix(format.OffsetKey("g", "orders", 3, 42), p) {
		t.Fatalf("%d %v", g, ok)
	}
	for _, k := range []string{p + "1.json", p + "00000000000000000000.json", p + "0000000000000000000x.json", "groups/h/orders/3/log/00000000000000000001.json"} {
		if _, ok := parseOffsetGen(p, k); ok {
			t.Fatalf("%s parsed", k)
		}
	}
}

func jsonDecode(b []byte, v any) error { return json.Unmarshal(b, v) }
