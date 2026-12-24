package writer

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/packer"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func retrySchedules() int {
	if n, err := strconv.Atoi(os.Getenv("PIPBERRY_RETRY_SCHEDULES")); err == nil && n > 0 {
		return n
	}
	return 10000
}

// TestEachSequenceCommitsAtMostOnce is INV-06 under random retry schedules:
// clients retry each sequence with identical bytes after every unknown,
// unavailable or lost answer, add impatient retries and replays of acked
// sequences, while the store faults every put boundary, commits outlive
// their deadline, and the writer crashes and recovers from the bucket. Each
// (producer, partition, seq) must end up in the chain exactly once, at the
// offsets every positive answer gave.
func TestEachSequenceCommitsAtMostOnce(t *testing.T) {
	n := retrySchedules()
	const shards = 8
	for shard := range shards {
		t.Run(fmt.Sprintf("shard%d", shard), func(t *testing.T) {
			t.Parallel()
			var st retryStats
			for seed := uint64(shard); seed < uint64(n); seed += shards {
				ways := slices.Compact([]way{{}, {inline: inlineFor(seed)}})
				if seed/8%2 == 0 {
					ways = append(ways, way{shared: true})
				}
				for _, how := range ways {
					if !runRetrySchedule(t, seed, how, &st) {
						t.Fatalf("seed %d failed with %+v; rerun with PIPBERRY_RETRY_SCHEDULES and that seed", seed, how)
					}
				}
			}
			t.Logf("%+v", st)
		})
	}
}

// retryStats shows a run reached the cases it is meant to cover.
type retryStats struct {
	Sequences, Calls, Unknown, Unavailable, Duplicates, Crashes, Uncertain, Alerts int
}

func (st *retryStats) count(code core.Code) {
	if code == core.UnknownResult {
		st.Unknown++
	}
	if code == core.Unavailable {
		st.Unavailable++
	}
	if code == core.Duplicate {
		st.Duplicates++
	}
}

type retryClient struct {
	key     producer.Key
	total   uint64
	next    uint64
	batches [][]format.Record
	acked   map[uint64]format.OffsetRange
	calls   map[core.ClientRef]uint64
	resend  time.Duration
}

func (cl *retryClient) produce(seq uint64) Produce {
	return Produce{Topic: cl.key.Part.Topic, Partition: cl.key.Part.Partition, Producer: cl.key.ID, Seq: seq, Records: cl.batches[seq]}
}

func runRetrySchedule(t *testing.T, seed uint64, how way, st *retryStats) bool {
	r := rand.New(rand.NewPCG(seed, 0x1d06))
	fail := func(format string, args ...any) bool {
		t.Errorf("seed %d: "+format, append([]any{seed}, args...)...)
		return false
	}
	parts := []format.PartitionRef{p0, {Topic: "orders", Partition: 1}}[:1+r.IntN(2)]
	ids := []format.UUID{prodA, prodB, {0x01, 0x93, 15: 0xc}}[:1+r.IntN(3)]
	cfg := testConfig()
	cfg.Partitions, cfg.InlineBytes, cfg.Shared = parts, how.inline, how.shared
	cfg.MaxBatchDelay = time.Duration(1+r.IntN(20)) * time.Millisecond
	cfg.CommitDeadline = []time.Duration{150 * time.Millisecond, time.Second, time.Minute}[r.IntN(3)]
	cfg.RecheckBase, cfg.RecheckMax = 20*time.Millisecond, 300*time.Millisecond

	c := newCluster(t, seed)
	c.d.Shuffle = r.IntN(2) == 0
	injectFaults(c, r)
	w := c.add("w", cfg, nil)
	next := cfg
	next.CG, next.Partitions = "clicks.g0", []format.PartitionRef{{Topic: "clicks", Partition: 0}}
	pack := packer.Config{Deadline: cfg.CommitDeadline, Linger: time.Duration(1+r.IntN(5)) * time.Millisecond, RetryMax: 200 * time.Millisecond}
	if how.shared {
		c.share(pack)
		c.add("next", next, nil)
	}

	var clients []*retryClient
	for _, part := range parts {
		for _, id := range ids {
			cl := &retryClient{key: producer.Key{Part: part, ID: id}, total: uint64(1 + r.IntN(6)), acked: map[uint64]format.OffsetRange{}, calls: map[core.ClientRef]uint64{}}
			for seq := range cl.total {
				cl.batches = append(cl.batches, records(1+r.IntN(3), fmt.Sprintf("%d-%d-%d", part.Partition, id[15], seq)))
			}
			clients = append(clients, cl)
		}
	}
	retryLater := func(cl *retryClient) {
		cl.resend = c.clock.Now() + time.Duration(5+r.IntN(300))*time.Millisecond
	}
	crashes, noise := 0, uint64(0)
	for {
		done := true
		if how.shared && r.IntN(8) == 0 {
			c.d.Call("next", Produce{Topic: "clicks", Producer: prodB, Seq: noise, Records: records(1, "noise")})
			noise++
		}
		for _, cl := range clients {
			for _, ref := range slices.Sorted(maps.Keys(cl.calls)) {
				seq := cl.calls[ref]
				res, ok := c.d.Reply(ref)
				if !ok {
					continue
				}
				delete(cl.calls, ref)
				got := res.(Result)
				st.count(got.Code)
				switch {
				case got.Code == core.Committed || got.Code == core.Duplicate && !got.OutOfWindow:
					if prev, ok := cl.acked[seq]; ok && prev != got.Offsets {
						return fail("%v seq %d acked at %+v, then at %+v", cl.key, seq, prev, got.Offsets)
					}
					cl.acked[seq] = got.Offsets
					if seq == cl.next {
						cl.next++
					}
				case got.Code == core.Duplicate:
					// The chain may hold sequences whose answers were lost in a crash.
					if d := c.model(producer.Config{}).CheckProducerAt(cl.key.Part, cl.key.ID, seq, c.wallMs()); d.Verdict != refmodel.DuplicateOutOfWindow {
						return fail("%v seq %d out of window, but the chain says %+v", cl.key, seq, d)
					}
				case got.Code == core.UnknownResult || got.Code == core.Unavailable || got.Code == core.NotOwner:
					retryLater(cl)
				default:
					return fail("%v seq %d: %+v", cl.key, seq, got)
				}
			}
			if cl.next < cl.total {
				done = false
			}
			if len(cl.calls) == 0 && cl.next < cl.total && c.clock.Now() >= cl.resend {
				st.Calls++
				cl.calls[c.d.Call("w", cl.produce(cl.next))] = cl.next
				if r.IntN(6) == 0 {
					cl.calls[c.d.Call("w", cl.produce(cl.next))] = cl.next
				}
				if cl.next > 0 && r.IntN(5) == 0 {
					old := cl.next - 1 - uint64(r.IntN(int(min(cl.next, producer.DefaultWindow))))
					cl.calls[c.d.Call("w", cl.produce(old))] = old
				}
			}
		}
		if done {
			break
		}
		if c.clock.Now() > 30*time.Minute {
			return fail("not every sequence was acknowledged by %v; writer %s", c.clock.Now(), phaseOf(w))
		}
		if ph, why := w.Phase(); ph == "halted" || ph == "fenced" {
			return fail("writer %s: %s", ph, why)
		}
		switch x := r.IntN(100); {
		case x < 2 && crashes < 3:
			crashes++
			st.Crashes++
			sent := func(core.Effect) bool { return r.IntN(2) == 0 }
			lost := c.d.Crash("w", sent)
			if how.shared {
				c.d.Crash(packerNode, sent)
				c.d.Crash("next", sent)
			}
			c.d.Settle()
			c.store.Flush()
			for _, cl := range clients {
				for _, ref := range lost {
					if _, ok := cl.calls[ref]; ok {
						delete(cl.calls, ref)
						retryLater(cl)
					}
				}
			}
			w = c.recoverWriter("w", cfg)
			if how.shared {
				c.share(pack)
				c.recoverWriter("next", next)
			}
		case x < 60 && c.d.Queued() > 0:
			c.d.Step()
		default:
			c.d.Advance(time.Duration(1+r.IntN(40)) * time.Millisecond)
		}
	}

	for _, a := range c.d.Alerts() {
		st.Alerts++
		if a.Code == core.AlertUncertain {
			st.Uncertain++
		}
	}
	for _, cl := range clients {
		st.Sequences += int(cl.total)
	}
	c.store.ClearFaults()
	c.d.RunUntilIdle(10 * time.Minute)
	c.store.Flush()
	b := c.bucket()
	final, recs := replay(t, b)
	if how.shared {
		if _, _, err := b.Replay(next.CG, producer.Config{}); err != nil {
			return fail("the other group: %v", err)
		}
	}
	if ph, _ := w.Phase(); ph == "serving" {
		if diff := cmp.Diff(final, stateOf(w.State())); diff != "" {
			return fail("writer state differs from the chain:\n%s", diff)
		}
	}
	seen := map[blockID]int{}
	for _, rec := range recs {
		for _, e := range rec.Entries {
			for _, blk := range e.Blocks {
				seen[blockID{producer.Key{Part: e.Ref(), ID: blk.Producer.ID}, blk.Producer.Seq}]++
			}
		}
	}
	blocks := indexBlocks(recs)
	for _, cl := range clients {
		for seq := range cl.total {
			id := blockID{cl.key, seq}
			if seen[id] != 1 {
				return fail("%v seq %d is in the chain %d times", cl.key, seq, seen[id])
			}
			if at := blocks[id]; at.offsets != cl.acked[seq] {
				return fail("%v seq %d acked at %+v, committed at %+v", cl.key, seq, cl.acked[seq], at.offsets)
			} else if err := sameRecords(b, at.ref, cl.batches[seq]); err != nil {
				return fail("%v seq %d: %v", cl.key, seq, err)
			}
		}
	}
	if len(seen) != len(blocks) {
		return fail("%d distinct blocks indexed as %d", len(seen), len(blocks))
	}
	return true
}

func phaseOf(w *Writer) string {
	ph, why := w.Phase()
	return ph + " " + why
}

// injectFaults adds random faults on log and segment puts and log reads,
// all of which clear within a few seconds so every schedule can finish.
func injectFaults(c *cluster, r *rand.Rand) {
	faults := []memory.Fault{
		{Mask: store.Ambiguous}, {Mask: store.Transient}, {Mask: store.Conflict},
		{Reject: store.Ambiguous}, {Reject: store.Transient}, {Reject: store.Throttled}, {Reject: store.Conflict},
		{Delay: 3 * time.Millisecond}, {Delay: 80 * time.Millisecond}, {Delay: 700 * time.Millisecond},
	}
	for range r.IntN(5) {
		rule := memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/log/", After: r.IntN(4), Times: r.IntN(6), Until: time.Duration(100+r.IntN(4000)) * time.Millisecond, Fault: faults[r.IntN(len(faults))]}
		switch r.IntN(4) {
		case 0:
			rule.Prefix = "seg/"
		case 1:
			rule.Op, rule.Fault = store.OpGet, memory.Fault{Reject: []store.Outcome{store.Transient, store.Throttled, store.Ambiguous}[r.IntN(3)]}
		}
		c.store.Inject(rule)
	}
}
