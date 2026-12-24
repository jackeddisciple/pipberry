package writer

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/packer"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

const groupedPartitions = 16

// sending is a batch and what happens before it is sent.
type sending struct {
	partition uint32
	producer  format.UUID
	seq       uint64
	records   []format.Record
	// wait passes before it is sent, and steps are how much of the store's
	// work gets done in between.
	wait  time.Duration
	steps int
}

func randomAppends(r *rand.Rand) []sending {
	next := map[producer.Key]uint64{}
	var out []sending
	for i := range 20 + r.IntN(100) {
		a := sending{partition: uint32(r.IntN(groupedPartitions)), producer: []format.UUID{prodA, prodB}[r.IntN(2)], steps: r.IntN(4)}
		if r.IntN(3) == 0 {
			a.wait = time.Duration(r.IntN(12)) * time.Millisecond
		}
		k := producer.Key{Part: format.PartitionRef{Topic: "orders", Partition: a.partition}, ID: a.producer}
		a.seq = next[k]
		next[k]++
		for j := range 1 + r.IntN(3) {
			a.records = append(a.records, format.Record{TimestampDelta: int64(j), Value: fmt.Appendf(nil, "%d/%d", i, j)})
		}
		out = append(out, a)
	}
	return out
}

// way is how the partitions are grouped and where their batches go.
type way struct {
	size   uint32
	inline int
	shared bool
}

// logsOf runs the appends through groups and returns what each partition
// holds, by offset. Every entry of every commit is checked on the way: no
// partition twice for a producer, in order, each where the one before it
// ended.
func logsOf(t *testing.T, seed uint64, how way, appends []sending) (logs [groupedPartitions][]string, commits int) {
	size := how.size
	c := newCluster(t, seed)
	c.d.Shuffle = true
	if how.shared {
		c.share(packer.Config{Linger: 2 * time.Millisecond, MaxBytes: 600})
	}
	group := func(p uint32) string { return format.GroupID("orders", p, size) }
	for p := uint32(0); p < groupedPartitions; p += size {
		cfg := testConfig()
		cfg.CG, cfg.Partitions, cfg.InlineBytes, cfg.Shared = group(p), nil, how.inline, how.shared
		for q := range size {
			cfg.Partitions = append(cfg.Partitions, format.PartitionRef{Topic: "orders", Partition: p + q})
		}
		c.add(cfg.CG, cfg, nil)
	}
	var refs []core.ClientRef
	for _, a := range appends {
		c.d.Advance(a.wait)
		for range a.steps {
			c.d.Step()
		}
		refs = append(refs, c.d.Call(group(a.partition), Produce{Topic: "orders", Partition: a.partition, Producer: a.producer, Seq: a.seq, Records: a.records}))
	}
	if !c.d.RunUntilIdle(10 * time.Minute) {
		t.Fatalf("seed %d, groups of %d: never idle", seed, size)
	}
	for i, a := range appends {
		got, _ := c.d.Reply(refs[i])
		res := got.(Result)
		if n := uint64(len(a.records)); res.Code != core.Committed || res.Offsets.Last != res.Offsets.First+n-1 {
			t.Fatalf("seed %d, groups of %d, append %d: %+v", seed, size, i, res)
		}
		log := &logs[a.partition]
		if need := int(res.Offsets.Last) + 1; need > len(*log) {
			*log = append(*log, make([]string, need-len(*log))...)
		}
		for j, rec := range a.records {
			at := &(*log)[int(res.Offsets.First)+j]
			if *at != "" {
				t.Fatalf("seed %d, groups of %d: offset %d of partition %d holds %s and %s", seed, size, int(res.Offsets.First)+j, a.partition, *at, rec.Value)
			}
			*at = string(rec.Value)
		}
	}
	for p, log := range logs {
		if slices.Contains(log, "") {
			t.Fatalf("seed %d, groups of %d: partition %d has a hole in %q", seed, size, p, log)
		}
	}
	b := c.bucket()
	for p := uint32(0); p < groupedPartitions; p += size {
		_, recs, err := b.Replay(group(p), producer.Config{})
		if err != nil {
			t.Fatalf("seed %d, groups of %d: %v", seed, size, err)
		}
		end := map[format.PartitionRef]uint64{}
		for _, rec := range recs {
			if rec.Kind != format.KindAppend {
				continue
			}
			commits++
			for i, e := range rec.Entries {
				if i > 0 && producer.ComparePartitions(rec.Entries[i-1].Ref(), e.Ref()) > 0 {
					t.Fatalf("seed %d, groups of %d: commit %d names partition %d after %d", seed, size, rec.Gen, e.Partition, rec.Entries[i-1].Partition)
				}
				if e.Offsets.First != end[e.Ref()] {
					t.Fatalf("seed %d, groups of %d: commit %d starts partition %d at %d, not %d", seed, size, rec.Gen, e.Partition, e.Offsets.First, end[e.Ref()])
				}
				end[e.Ref()] = e.Offsets.Last + 1
			}
		}
	}
	return logs, commits
}

// Partitions share a chain, small batches go into its records and groups share
// segments, to save requests and nothing else: in all of these ways each
// partition holds the same records at the same offsets.
func TestGroupingNeverChangesWhatAPartitionHolds(t *testing.T) {
	seeds := uint64(streams() / 25)
	const shards = 8
	for shard := range uint64(shards) {
		t.Run(fmt.Sprintf("shard%d", shard), func(t *testing.T) {
			t.Parallel()
			for seed := shard; seed < seeds; seed += shards {
				appends := randomAppends(rand.New(rand.NewPCG(seed, 0x9a0)))
				alone, _ := logsOf(t, seed, way{size: 1}, appends)
				for _, how := range []way{{}, {inline: 250}, {inline: format.MaxInline}, {shared: true}, {inline: 250, shared: true}} {
					before := len(appends)
					for _, size := range []uint32{1, 4, 16} {
						how.size = size
						logs, commits := logsOf(t, seed, how, appends)
						if diff := cmp.Diff(alone, logs); diff != "" {
							t.Fatalf("seed %d: %+v changes the logs (-alone +this way):\n%s", seed, how, diff)
						}
						if commits > before {
							t.Fatalf("seed %d: %d commits for %+v, %d in smaller groups", seed, commits, how, before)
						}
						before = commits
					}
				}
			}
		})
	}
}
