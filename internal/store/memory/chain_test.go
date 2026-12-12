package memory_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/storetest"
)

// The broken profiles must fail exactly the cases that probe the capability
// they break, and nothing else, whatever the seed. A suite that passes a
// broken store, or fails a correct one, is not evidence.
func TestBrokenProfilesFailExactlyTheirCases(t *testing.T) {
	want := map[memory.Profile][]string{
		memory.S3Strong: nil,
		memory.ListLag:  {"c4/list-after-create", "c4/list-after-delete"},
		memory.StaleGet: {"c2/read-after-create", "c2/head-after-create", "c2/missing-then-create-then-read"},
		memory.NonatomicCreate: {
			"c1/race-one-winner", "c1/quorum-loss/race-at-most-one-winner",
		},
		memory.QuorumSkip: {
			"c1/quorum-loss/create-existing-fails", "c1/quorum-loss/race-at-most-one-winner", "c5/quorum-loss/if-match-stale-fails",
		},
	}
	for _, p := range memory.Profiles() {
		for _, seed := range []uint64{1, 2, 3} {
			rep := storetest.Suite{New: storetest.MemoryFactory(p, seed), Trials: 3}.Check(context.Background())
			if got := rep.Failed(); !reflect.DeepEqual(got, want[p]) {
				t.Errorf("%v seed %d failed %v, want %v", p, seed, got, want[p])
			}
			if rep.Count(storetest.Skip) != 0 {
				t.Errorf("%v skipped %d cases", p, rep.Count(storetest.Skip))
			}
		}
	}
}

func TestChainOnCorrectProfiles(t *testing.T) {
	for _, p := range []memory.Profile{memory.S3Strong, memory.ListLag} {
		clock := env.NewManual(1)
		s := memory.New(memory.Config{Profile: p, Clock: clock, Seed: 1})
		stats := storetest.Chain{Store: s, Commits: 30, Seed: 1}.Run(t)
		if stats.Commits != 31 || stats.Blocks != 30 || stats.State.Head != 31 || stats.Retries != 0 {
			t.Fatalf("%v: %+v", p, stats)
		}
		if p == memory.ListLag && stats.Probes == 0 {
			t.Fatalf("list-lag hid nothing, so the GET probes were never exercised")
		}
		if want := (store.Usage{}); s.Usage().Delete != want.Delete {
			t.Fatalf("the chain deleted something: %v", s.Usage())
		}
	}
}

// Lost responses, 500s before and after apply, 409s, throttling, delayed
// apply and outages, in random combinations: the writer must still end with
// exactly one copy of every record, and the store alone must replay to the
// writer's state, before and after every late write lands.
func TestChainSurvivesRandomStoreFaults(t *testing.T) {
	var total storetest.ChainStats
	for seed := uint64(1); seed <= 200; seed++ {
		clock := env.NewManual(seed)
		s := memory.New(memory.Config{Clock: clock, Seed: seed})
		rnd := rand.New(rand.NewPCG(seed, 7))
		for range 1 + rnd.IntN(6) {
			s.Inject(randomRule(rnd))
		}
		c := storetest.Chain{Store: s, Commits: 15, Seed: seed, Advance: func() { clock.Advance(700 * time.Millisecond) }}
		ok, msgs := storetest.Try(t, func(rt storetest.T) {
			stats := c.Run(rt)
			total.Retries += stats.Retries
			total.ReadBacks += stats.ReadBacks
			s.ClearFaults()
			s.Flush()
			if after := c.Replay(rt); !reflect.DeepEqual(after, stats.State) {
				rt.Fatalf("late writes changed the chain: %+v", after)
			}
			if n := countPrefix(s, "cg/"); n != stats.Commits {
				rt.Fatalf("%d log records stored for %d commits", n, stats.Commits)
			}
		})
		if !ok {
			t.Fatalf("seed %d: %v", seed, msgs)
		}
	}
	if total.Retries < 200 || total.ReadBacks < 50 {
		t.Fatalf("faults barely fired (retries %d, read-backs %d): the test is close to vacuous", total.Retries, total.ReadBacks)
	}
	t.Logf("200 seeds: %d identical retries, %d read-backs", total.Retries, total.ReadBacks)
}

func randomRule(rnd *rand.Rand) memory.Rule {
	after, times := rnd.IntN(20), 1+rnd.IntN(3)
	prefix := []string{"cg/", "seg/", ""}[rnd.IntN(3)]
	faults := []memory.Fault{
		{Mask: store.Ambiguous}, {Mask: store.Transient}, {Mask: store.Throttled},
		{Reject: store.Transient}, {Reject: store.Conflict}, {Reject: store.Throttled}, {Reject: store.Ambiguous},
		{Delay: time.Duration(1+rnd.IntN(8)) * time.Second},
	}
	switch rnd.IntN(5) {
	case 0:
		return memory.Rule{Op: store.OpGet, After: after, Times: times, Fault: []memory.Fault{{Reject: store.Transient}, {Mask: store.Ambiguous}, {Delay: time.Second}}[rnd.IntN(3)]}
	case 1:
		return memory.Rule{Until: time.Duration(1+rnd.IntN(4)) * time.Second, Fault: memory.Fault{Reject: store.Ambiguous}}
	default:
		return memory.Rule{Op: store.OpPut, Prefix: prefix, After: after, Times: times, Fault: faults[rnd.IntN(len(faults))]}
	}
}

func countPrefix(s *memory.Store, prefix string) int {
	n := 0
	for k := range s.Snapshot() {
		if strings.HasPrefix(k, prefix) {
			n++
		}
	}
	return n
}

func TestChainCatchesBrokenStores(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*memory.Store)
		p     memory.Profile
		want  string
	}{
		{"stale get", nil, memory.StaleGet, "(C2)"},
		{"corrupted segment read", func(s *memory.Store) {
			s.Inject(memory.Rule{Op: store.OpGet, Prefix: "seg/", Fault: memory.Fault{Corrupt: true}})
		}, memory.S3Strong, "segment"},
		{"foreign bytes in our slot", func(s *memory.Store) {
			s.Put(context.Background(), store.PutRequest{Key: format.LogKey("orders.g0", 2), Body: []byte("not ours")})
		}, memory.S3Strong, "never wrote"},
		{"412 then 404", func(s *memory.Store) {
			s.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/", After: 2, Times: 1, Fault: memory.Fault{Reject: store.PreconditionFailed}})
		}, memory.S3Strong, "412 then 404"},
	}
	for _, c := range cases {
		s := memory.New(memory.Config{Profile: c.p, Clock: env.NewManual(1), Seed: 1})
		if c.setup != nil {
			c.setup(s)
		}
		ok, msgs := storetest.Try(t, func(rt storetest.T) { storetest.Chain{Store: s, Commits: 5}.Run(rt) })
		if ok || !strings.Contains(fmt.Sprint(msgs), c.want) {
			t.Errorf("%s: ok=%v messages %v, want a failure mentioning %q", c.name, ok, msgs, c.want)
		}
	}
}
