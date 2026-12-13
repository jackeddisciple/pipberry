package recovery_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func workloads() int {
	if n, err := strconv.Atoi(os.Getenv("PIPBERRY_CRASH_WORKLOADS")); err == nil && n > 0 {
		return n
	}
	return 500
}

// TestRecoveryEquivalenceAtEveryCrashPoint runs random workloads under store
// faults, crashes the writer after every Handle call, lets each request it
// had outstanding either land or vanish, and recovers. The recovered state
// must equal the reference model (INV-11) and hold every acknowledged record
// at its offsets (G1). A new writer then gets every request again, with the
// same producer and sequence, and each must end up committed exactly once
// (INV-06) with answers that agree with the chain.
func TestRecoveryEquivalenceAtEveryCrashPoint(t *testing.T) {
	n := workloads()
	const shards = 8
	for shard := range shards {
		t.Run(fmt.Sprintf("shard%d", shard), func(t *testing.T) {
			t.Parallel()
			points := 0
			for seed := uint64(shard); seed < uint64(n); seed += shards {
				points += crashEverywhere(t, seed)
				if t.Failed() {
					t.Fatalf("seed %d failed; rerun with that seed to reproduce", seed)
				}
			}
			t.Logf("%d crash points", points)
		})
	}
}

type request struct {
	p   writer.Produce
	ref core.ClientRef
}

type capture struct {
	bucket  map[string][]byte
	pending []core.Effect
	acked   map[blockID]format.OffsetRange
}

type blockID struct {
	key producer.Key
	seq uint64
}

func crashEverywhere(t *testing.T, seed uint64) int {
	r := rand.New(rand.NewPCG(seed, 0xc4a54))
	parts := []format.PartitionRef{p0, {Topic: "orders", Partition: 1}}[:1+r.IntN(2)]
	ids := []format.UUID{prodA, {0x01, 0x93, 6: 0x70, 8: 0x80, 15: 0xb}, {0x01, 0x93, 6: 0x70, 8: 0x80, 15: 0xc}}[:1+r.IntN(3)]
	cfg := writerConfig()
	cfg.Partitions = parts
	cfg.MaxBatchDelay = time.Duration(1+r.IntN(5)) * time.Millisecond
	cfg.MaxBatchBytes = 100 + r.IntN(400)

	clock := env.NewManual(seed)
	s := memory.New(memory.Config{Clock: clock, Seed: seed})
	if r.IntN(2) == 0 {
		faults := []memory.Fault{{Mask: store.Ambiguous}, {Mask: store.Transient}, {Reject: store.Transient}, {Reject: store.Throttled}, {Reject: store.Conflict}}
		for _, prefix := range []string{"cg/", "seg/"} {
			s.Inject(memory.Rule{Op: store.OpPut, Prefix: prefix, After: r.IntN(4), Times: 1 + r.IntN(3), Fault: faults[r.IntN(len(faults))]})
		}
	}
	d := coretest.New(s, clock, seed)
	d.Shuffle = true
	w, err := writer.New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	d.Add("w", w, seed+1)

	var reqs []request
	var caps []capture
	acked := map[blockID]format.OffsetRange{}
	d.OnHandle = func(e coretest.Entry) {
		for _, eff := range e.Effects {
			if rep, ok := eff.(core.Reply); ok {
				res := rep.Body.(writer.Result)
				if res.Code == core.Committed || res.Code == core.Duplicate && !res.OutOfWindow {
					p := reqOf(reqs, rep.To)
					acked[blockID{producer.Key{Part: p.Ref(), ID: p.Producer}, p.Seq}] = res.Offsets
				}
			}
		}
		c := capture{bucket: s.Snapshot(), pending: d.Pending(), acked: make(map[blockID]format.OffsetRange, len(acked))}
		for k, v := range acked {
			c.acked[k] = v
		}
		caps = append(caps, c)
	}
	d.Start("w")
	next := map[producer.Key]uint64{}
	for range 1 + r.IntN(20) {
		ref := parts[r.IntN(len(parts))]
		p := writer.Produce{Topic: ref.Topic, Partition: ref.Partition, Producer: ids[r.IntN(len(ids))]}
		k := producer.Key{Part: ref, ID: p.Producer}
		p.Seq = next[k]
		next[k]++
		for i := range 1 + r.IntN(3) {
			p.Records = append(p.Records, format.Record{TimestampDelta: int64(i), Value: fmt.Appendf(nil, "%d-%d-%d", seed, p.Seq, i)})
		}
		reqs = append(reqs, request{p: p})
		reqs[len(reqs)-1].ref = d.Call("w", p)
		for range r.IntN(4) {
			d.Step()
		}
		if r.IntN(3) == 0 {
			d.Advance(time.Duration(r.IntN(8)) * time.Millisecond)
		}
	}
	if !d.RunUntilIdle(10*time.Minute) || d.Outstanding() != 0 {
		t.Fatalf("seed %d: the workload did not finish", seed)
	}
	for i, c := range caps {
		crashAt(t, seed, i, c, cfg, reqs)
		if t.Failed() {
			t.Fatalf("seed %d: crash after Handle call %d", seed, i+1)
		}
	}
	return len(caps)
}

func reqOf(reqs []request, ref core.ClientRef) writer.Produce {
	for _, q := range reqs {
		if q.ref == ref {
			return q.p
		}
	}
	panic("reply to an unknown request")
}

func crashAt(t *testing.T, seed uint64, point int, c capture, cfg writer.Config, reqs []request) {
	r := rand.New(rand.NewPCG(seed, uint64(point)))
	clock := env.NewManual(seed)
	clock.Advance(time.Hour)
	profile := memory.S3Strong
	if r.IntN(3) == 0 {
		profile = memory.ListLag
	}
	s := memory.New(memory.Config{Clock: clock, Seed: seed, Profile: profile})
	ctx := context.Background()
	for k, b := range c.bucket {
		s.Put(ctx, store.PutRequest{Key: k, Body: b, Cond: store.Unconditional()})
	}
	for _, eff := range c.pending {
		if put, ok := eff.(core.StorePut); ok && r.IntN(2) == 0 {
			s.Put(ctx, put.Request())
		}
	}
	plantHint(s, r)
	plantCheckpoints(t, s, r)
	d := coretest.New(s, clock, seed)
	m, err := recovery.New(recovery.Config{Cluster: cluster, CG: cg})
	if err != nil {
		t.Fatal(err)
	}
	d.Add("recovery", m, 1)
	ref := d.Call("recovery", recovery.Recover{})
	d.RunUntilIdle(time.Minute)
	out, ok := d.Reply(ref)
	if !ok {
		t.Fatal("recovery did not finish")
	}
	res := out.(recovery.Result)
	if res.Code != core.OK {
		t.Fatalf("recovery failed: %s", res.Reason)
	}
	b := coretest.Bucket(s.Snapshot())
	model, recs, err := b.Replay(cg, producer.Config{})
	if err != nil {
		t.Fatalf("bucket after the crash: %v", err)
	}
	sameState(t, model, res.State)
	blocks := indexBlocks(recs)
	for id, off := range c.acked {
		if at, ok := blocks[id]; !ok || at != off {
			t.Fatalf("acked %v seq %d at %+v, chain has %+v (%v)", id.key, id.seq, off, at, ok)
		}
	}
	if point%3 == 0 && res.State.Head() > 1 {
		corruptHalts(t, s, r, res.State.Head())
	}
	retryAll(t, d, cfg, res.State, reqs)
}

// plantHint leaves no hint, an honest one, a stale one or one too high.
// None of them may change what recovery returns.
func plantHint(s *memory.Store, r *rand.Rand) {
	head := uint64(0)
	for s.Get(context.Background(), store.GetRequest{Key: format.LogKey(cg, head+1)}).Outcome == store.OK {
		head++
	}
	var at uint64
	switch r.IntN(4) {
	case 0:
		return
	case 1:
		at = head
	case 2:
		at = head / 2
	default:
		at = head + 1 + r.Uint64N(50)
	}
	b, err := format.EncodeHint(&format.Hint{Format: format.HintFormat, Cluster: cluster, CG: cg, HeadAtLeast: max(at, 1), Epoch: 1, Owner: "agent-a"})
	if err != nil {
		panic(err)
	}
	s.Put(context.Background(), store.PutRequest{Key: format.HintKey(cg), Body: b, Cond: store.Unconditional()})
}

// plantCheckpoints leaves none, honest ones, or a damaged newest one over
// honest older ones. None of them may change what recovery returns.
func plantCheckpoints(t *testing.T, s *memory.Store, r *rand.Rand) {
	head := uint64(0)
	for s.Get(context.Background(), store.GetRequest{Key: format.LogKey(cg, head+1)}).Outcome == store.OK {
		head++
	}
	if head < 2 || r.IntN(3) == 0 {
		return
	}
	var gens []uint64
	for gen := uint64(1); gen <= head; gen++ {
		if r.IntN(int(head)) < 3 {
			gens = append(gens, gen)
		}
	}
	if len(gens) == 0 {
		return
	}
	raws := writeCheckpoints(t, s, gens...)
	if newest := gens[len(gens)-1]; r.IntN(3) == 0 {
		bad := append([]byte(nil), raws[newest]...)
		bad[r.IntN(len(bad))] ^= 1 << r.IntN(8)
		s.Put(context.Background(), store.PutRequest{Key: format.CheckpointKey(cg, newest), Body: bad, Cond: store.Unconditional()})
	}
}

// corruptHalts flips a bit in a record below the head, where the next
// record's link must catch it, and requires a replay from genesis to halt.
func corruptHalts(t *testing.T, s *memory.Store, r *rand.Rand, head uint64) {
	gen := 1 + r.Uint64N(head-1)
	key := format.LogKey(cg, gen)
	ctx := context.Background()
	orig := s.Get(ctx, store.GetRequest{Key: key}).Body
	bad := append([]byte(nil), orig...)
	bad[r.IntN(len(bad))] ^= 1 << r.IntN(8)
	s.Put(ctx, store.PutRequest{Key: key, Body: bad, Cond: store.Unconditional()})
	clock := env.NewManual(1)
	d := coretest.New(s, clock, 1)
	m, _ := recovery.New(recovery.Config{Cluster: cluster, CG: cg, NoCheckpoints: true})
	d.Add("recovery", m, 1)
	ref := d.Call("recovery", recovery.Recover{})
	d.RunUntilIdle(time.Minute)
	out, _ := d.Reply(ref)
	if res := out.(recovery.Result); res.Code != core.Unavailable || res.State.Head() >= gen+1 {
		t.Fatalf("a flipped bit in record %d of %d was not caught: %+v", gen, head, res)
	}
	s.Put(ctx, store.PutRequest{Key: key, Body: orig, Cond: store.Unconditional()})
}

// retryAll sends every request again to a writer continuing from the
// recovered state, as clients retrying with the same sequence would.
func retryAll(t *testing.T, d *coretest.Driver, cfg writer.Config, st *chain.State, reqs []request) {
	initial := st
	if st.Head() == 0 {
		initial = nil
	}
	w, err := writer.New(cfg, initial)
	if err != nil {
		t.Fatal(err)
	}
	d.Add("w2", w, 2)
	d.Start("w2")
	refs := make([]core.ClientRef, len(reqs))
	for i, q := range reqs {
		refs[i] = d.Call("w2", q.p)
	}
	if !d.RunUntilIdle(10*time.Minute) || d.Outstanding() != 0 {
		t.Fatal("retries did not finish")
	}
	model, recs, err := coretest.Bucket(d.Store().(*memory.Store).Snapshot()).Replay(cg, producer.Config{})
	if err != nil {
		t.Fatalf("bucket after the retries: %v", err)
	}
	sameState(t, model, w.State())
	blocks := indexBlocks(recs)
	for i, q := range reqs {
		out, _ := d.Reply(refs[i])
		res := out.(writer.Result)
		id := blockID{producer.Key{Part: q.p.Ref(), ID: q.p.Producer}, q.p.Seq}
		at, ok := blocks[id]
		switch {
		case !ok:
			t.Fatalf("seq %d of %v never committed: %+v", q.p.Seq, id.key, res)
		case res.Code != core.Committed && res.Code != core.Duplicate:
			t.Fatalf("seq %d of %v answered %+v", q.p.Seq, id.key, res)
		case !res.OutOfWindow && res.Offsets != at:
			t.Fatalf("seq %d of %v answered offsets %+v, chain has %+v", q.p.Seq, id.key, res.Offsets, at)
		}
	}
	if len(blocks) != len(reqs) {
		t.Fatalf("%d blocks committed for %d requests", len(blocks), len(reqs))
	}
}

// indexBlocks maps each committed (producer, partition, seq) to its offsets
// and fails on a second commit of one, which INV-06 forbids.
func indexBlocks(recs []*format.Commit) map[blockID]format.OffsetRange {
	out := map[blockID]format.OffsetRange{}
	for _, c := range recs {
		for _, e := range c.Entries {
			first := e.Offsets.First
			for _, b := range e.Blocks {
				last := first + uint64(b.Records) - 1
				id := blockID{producer.Key{Part: e.Ref(), ID: b.Producer.ID}, b.Producer.Seq}
				if _, dup := out[id]; dup {
					panic(fmt.Sprintf("INV-06: %v seq %d committed twice", id.key, id.seq))
				}
				out[id] = format.OffsetRange{First: first, Last: last}
				first = last + 1
			}
		}
	}
	return out
}
