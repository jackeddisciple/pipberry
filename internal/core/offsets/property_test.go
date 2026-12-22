package offsets

import (
	"fmt"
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

type asked struct {
	ref    core.ClientRef
	member int
	commit *Commit
	// floor is the newest generation anyone had been told of when it was sent.
	floor uint64
}

// Members of one group commit and read through several agents over a store
// that loses, delays and refuses requests. Whatever happens the chain stays
// whole, no answer lies about it, and no commit undoes one it did not see.
func TestOffsetChainsUnderFaults(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		seed := rapid.Uint64().Draw(t, "seed")
		clock := env.NewManual(seed)
		s := memory.New(memory.Config{Clock: clock, Seed: seed})
		d := coretest.New(s, clock, seed)
		d.Shuffle = true
		nodes := []string{"a", "b", "c"}
		add := func(n string, seed uint64) {
			m, err := New(Config{Cluster: "c1", Agent: "agent-" + n, Deadline: 5 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			d.Add(n, m, seed)
			d.Start(n)
		}
		for i, n := range nodes {
			add(n, seed+uint64(i))
		}
		seen := make([]uint64, 3)
		var told uint64
		var open []asked
		acked := map[uint64]*format.OffsetCommit{}
		collect := func() {
			var rest []asked
			for _, q := range open {
				body, ok := d.Reply(q.ref)
				if !ok {
					rest = append(rest, q)
					continue
				}
				r := body.(Result)
				var gen uint64
				if r.Commit != nil {
					gen = r.Commit.Gen
				}
				switch {
				case r.Code == core.OK && q.commit == nil, r.Code == core.OffsetConflict:
					if gen < q.floor {
						t.Fatalf("answered gen %d after gen %d was known: %+v", gen, q.floor, r)
					}
					seen[q.member] = max(seen[q.member], gen)
				case r.Code == core.OK:
					c := r.Commit
					if c.Offset != q.commit.Offset || c.Member != q.commit.Member || q.commit.On != nil && c.Gen != *q.commit.On+1 && c.Gen != *q.commit.On {
						t.Fatalf("%+v landed as %+v", *q.commit, c)
					}
					acked[gen] = c
					seen[q.member] = max(seen[q.member], gen)
				case r.Code == core.UnknownResult && q.commit != nil, r.Code == core.Unavailable:
				default:
					t.Fatalf("%+v answered %+v", q, r)
				}
				if r.Code == core.OK || r.Code == core.OffsetConflict {
					told = max(told, gen)
				}
			}
			open = rest
		}
		offset := uint64(0)
		for range rapid.IntRange(1, 60).Draw(t, "steps") {
			node := rapid.SampledFrom(nodes).Draw(t, "node")
			member := rapid.IntRange(0, 2).Draw(t, "member")
			switch rapid.IntRange(0, 9).Draw(t, "do") {
			case 0, 1, 2, 3:
				offset++
				c := Commit{Chain: billing, Offset: offset, Member: fmt.Sprintf("m%d", member)}
				if rapid.IntRange(0, 4).Draw(t, "any") > 0 {
					base := seen[member]
					c.On = &base
				}
				open = append(open, asked{ref: d.Call(node, c), member: member, commit: &c, floor: told})
			case 4:
				open = append(open, asked{ref: d.Call(node, Read{Chain: billing}), member: member, floor: told})
			case 5:
				f := rapid.SampledFrom([]memory.Fault{
					{Mask: store.Ambiguous}, {Mask: store.Transient}, {Reject: store.Transient}, {Reject: store.Conflict}, {Reject: store.Throttled}, {Delay: 700 * time.Millisecond},
				}).Draw(t, "fault")
				op := store.OpPut
				if f.Mask == 0 && rapid.Bool().Draw(t, "get") {
					op = store.OpGet
				}
				s.Inject(memory.Rule{Op: op, Prefix: "groups/", Times: rapid.IntRange(1, 3).Draw(t, "times"), Fault: f})
			case 6:
				for _, ref := range d.Crash(node, func(core.Effect) bool { return rapid.Bool().Draw(t, "sent") }) {
					for i, q := range open {
						if q.ref == ref {
							open = append(open[:i:i], open[i+1:]...)
							break
						}
					}
				}
				add(node, rapid.Uint64().Draw(t, "reseed"))
			case 7:
				d.Advance(time.Duration(rapid.IntRange(1, 500).Draw(t, "ms")) * time.Millisecond)
			default:
				for range rapid.IntRange(1, 5).Draw(t, "effects") {
					d.Step()
				}
			}
			collect()
		}
		d.RunUntilIdle(5 * time.Minute)
		collect()
		if len(open) > 0 {
			t.Fatalf("%d requests never answered", len(open))
		}
		files := s.Snapshot()
		var prev []byte
		gen := uint64(1)
		for ; files[billing.Key(gen)] != nil; gen++ {
			raw := files[billing.Key(gen)]
			c, err := format.DecodeOffsetCommit(raw)
			if err != nil || c.Gen != gen || gen > 1 && c.Prev.SHA256 != format.SumSHA256(prev) {
				t.Fatalf("gen %d is %s: %v", gen, raw, err)
			}
			if a := acked[gen]; a != nil && *a != *c && (a.Offset != c.Offset || a.Member != c.Member) {
				t.Fatalf("gen %d was acknowledged as %+v and is %+v", gen, a, c)
			}
			prev = raw
		}
		if told >= gen {
			t.Fatalf("gen %d was reported and the chain ends at %d", told, gen-1)
		}
		if n := len(files); n != int(gen)-1 {
			t.Fatalf("%d objects for %d generations", n, gen-1)
		}
	})
}
