package e2e

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// suite is every end to end case, run against one kind of store. When a
// case is done the verifier audits what it left, and finds what the case
// planted and nothing else.
func suite(t *testing.T, newStore func(t *testing.T) store.Store, scale int) {
	run := func(name string, test func(t *testing.T, s store.Store), damage ...string) {
		t.Run(name, func(t *testing.T) {
			s := newStore(t)
			// Registered first, so it runs once every actor has stopped.
			t.Cleanup(func() { audited(t, s, damage...) })
			test(t, s)
		})
	}
	scaled := func(test func(*testing.T, store.Store, int)) func(*testing.T, store.Store) {
		return func(t *testing.T, s store.Store) { test(t, s, scale) }
	}
	run("ReadYourAcksWithConcurrentProducersAndTailers", scaled(readYourAcks))
	run("PlantedUncommittedDataIsNeverRead", plantedData, "V-03")
	run("Boundaries", boundaries)
	run("CorruptBlockIsRejected", corruptBlock)
	run("ColdReaderCatchesUp", coldReader)
	run("CrashesAndRetriesCommitEachSequenceOnce", scaled(crashAndRetry))
	run("UncertainCommitIsDecidedByItsOwnBytes", uncertainCommit)
	run("OwnershipMovesUnderLoadWithoutLosingOrDuplicating", scaled(moveUnderLoad))
}

func audited(t *testing.T, s store.Store, damage ...string) {
	t.Helper()
	if !t.Failed() {
		audittest.Store(t, s, cluster, []sim.Topic{{Name: "orders", Partitions: 2, CGSize: 2}}, damage...)
	}
}

func batch(r *rand.Rand, producer, seq int) []format.Record {
	recs := make([]format.Record, 1+r.IntN(5))
	for i := range recs {
		recs[i] = format.Record{
			TimestampDelta: int64(i),
			Key:            fmt.Appendf(nil, "p%d", producer),
			Value:          fmt.Appendf(nil, "p%d s%d r%d %s", producer, seq, i, bytes.Repeat([]byte{'v'}, r.IntN(200))),
		}
	}
	return recs
}

// readYourAcks runs concurrent producers, each confirming its acks with a
// fresh read, while tailing consumers long poll every partition from 0.
// Every consumer must see the same gapless log, equal to what was acked.
func readYourAcks(t *testing.T, s store.Store, scale int) {
	h := start(t, s, 3)
	l := newLedger()
	const producers = 6
	batches := 8 * scale

	var want [2]uint64
	plans := make([][][]format.Record, producers)
	for p := range producers {
		r := rand.New(rand.NewPCG(uint64(p), 7))
		for seq := range batches {
			b := batch(r, p, seq)
			plans[p] = append(plans[p], b)
			want[p%2] += uint64(len(b))
		}
	}

	errs := make(chan error, 64)
	var tails sync.WaitGroup
	logs := make([][]reader.Record, 4)
	for i := range logs {
		ref := parts[i%2]
		rd := h.readers[i%len(h.readers)]
		tails.Go(func() {
			next := uint64(0)
			for next < want[ref.Partition] {
				res, err := h.fetch(rd, reader.Fetch{Topic: ref.Topic, Partition: ref.Partition, Offset: next, MaxBytes: 4 << 10, MaxWait: time.Second})
				if err == nil && res.Code == core.Unavailable && next == 0 && strings.Contains(res.Reason, "no chain yet") {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				if err == nil && res.Code != core.OK {
					err = fmt.Errorf("tail %d at %d: %+v", i, next, res)
				}
				if err == nil {
					err = contiguous(next, res.Records)
				}
				if err != nil {
					errs <- err
					return
				}
				logs[i] = append(logs[i], res.Records...)
				next += uint64(len(res.Records))
			}
		})
	}

	var prods sync.WaitGroup
	for p := range producers {
		ref := parts[p%2]
		id := format.UUID{0x01, 0x95, 14: byte(p), 15: 1}
		rd := h.readers[p%len(h.readers)]
		prods.Go(func() {
			last := int64(-1)
			for seq, recs := range plans[p] {
				res, err := h.produce(writer.Produce{Topic: ref.Topic, Partition: ref.Partition, Producer: id, Seq: uint64(seq), Records: recs})
				if err == nil && res.Code != core.Committed {
					err = fmt.Errorf("producer %d seq %d: %+v", p, seq, res)
				}
				if err != nil {
					errs <- err
					return
				}
				if int64(res.Offsets.First) <= last {
					errs <- fmt.Errorf("producer %d seq %d acked at %d, before its previous batch", p, seq, res.Offsets.First)
					return
				}
				last = int64(res.Offsets.Last)
				if err := l.ack(ref, res.Offsets.First, recs); err != nil {
					errs <- err
					return
				}
				got, err := h.fetch(rd, reader.Fetch{Topic: ref.Topic, Partition: ref.Partition, Offset: res.Offsets.First, MaxBytes: 1, Mode: reader.Fresh})
				switch {
				case err != nil:
				case got.Code != core.OK || len(got.Records) < len(recs):
					err = fmt.Errorf("producer %d seq %d acked at %+v, fresh read got %+v", p, seq, res.Offsets, got)
				case got.HighWatermark <= res.Offsets.Last:
					err = fmt.Errorf("fresh read reports hw %d below the ack at %d", got.HighWatermark, res.Offsets.Last)
				default:
					err = errors.Join(contiguous(res.Offsets.First, got.Records), l.same(ref, got.Records[:len(recs)]))
				}
				if err != nil {
					errs <- err
					return
				}
			}
		})
	}
	prods.Wait()
	tails.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	st := verifyChain(t, s)
	for i, log := range logs {
		ref := parts[i%2]
		if err := l.same(ref, log); err != nil {
			t.Fatalf("tail %d: %v", i, err)
		}
		if uint64(len(log)) != want[ref.Partition] || l.count(ref) != want[ref.Partition] || nextOffset(st, ref) != want[ref.Partition] {
			t.Fatalf("partition %d: tail saw %d, acked %d, chain holds %d, produced %d", ref.Partition, len(log), l.count(ref), nextOffset(st, ref), want[ref.Partition])
		}
	}
}

// plantedData fills the bucket with valid segments that no commit
// references, some naming the very slots the writer will commit, and a
// detached record far past the head. None of it may ever be served.
func plantedData(t *testing.T, s store.Store) {
	for i := range 12 {
		body, _, err := format.EncodeSegment(
			format.SegmentHeader{WriterEpoch: 1, CreatedMs: 1, WriterAgent: "agent-a", Intents: []format.Intent{{CG: cg, Gen: uint64(2 + i)}}},
			[]format.Block{{Topic: "orders", Partition: uint32(i % 2), Producer: format.UUID{0x01, 0x96, 15: byte(i)}, Seq: 0, Records: []format.Record{{Value: []byte("PLANTED")}}}},
		)
		if err != nil {
			t.Fatal(err)
		}
		key := format.SegmentKey(1765400000000+int64(i), "agent-a", 1, format.NewULID(uint64(i), [10]byte{0xee, byte(i)}))
		put(t, s, key, body, store.IfAbsent())
	}
	h := start(t, s, 1)
	l := newLedger()
	r := rand.New(rand.NewPCG(1, 2))
	id := format.UUID{0x01, 0x95, 15: 9}
	for seq := range 10 {
		recs := batch(r, 0, seq)
		res, err := h.produce(writer.Produce{Topic: "orders", Partition: 0, Producer: id, Seq: uint64(seq), Records: recs})
		if err != nil || res.Code != core.Committed {
			t.Fatalf("seq %d: %+v %v", seq, res, err)
		}
		if err := l.ack(parts[0], res.Offsets.First, recs); err != nil {
			t.Fatal(err)
		}
		if seq == 4 {
			head := verifyChain(t, s).Head
			detached, _ := format.EncodeCommit(&format.Commit{Format: 1, Cluster: cluster, CG: cg, Gen: head + 40, Kind: format.KindSeal, Epoch: 1,
				Writer: format.Writer{Agent: "agent-x", Attempt: format.NewULID(1, [10]byte{1})}, Prev: &format.PrevLink{Gen: head + 39}, Seal: &format.Seal{}})
			put(t, s, format.LogKey(cg, head+40), detached, store.IfAbsent())
		}
	}
	for _, mode := range []reader.Mode{reader.Fresh, reader.Cached} {
		for _, ref := range parts {
			cold := h.addReader(fmt.Sprintf("cold-%v-%d", mode, ref.Partition))
			var got []reader.Record
			for {
				res, err := h.fetch(cold, reader.Fetch{Topic: ref.Topic, Partition: ref.Partition, Offset: uint64(len(got)), Mode: mode})
				wantCode(t, res, err, core.OK)
				if len(res.Records) == 0 {
					break
				}
				got = append(got, res.Records...)
			}
			for _, rec := range got {
				if bytes.Contains(rec.Value, []byte("PLANTED")) {
					t.Fatalf("served planted data at offset %d", rec.Offset)
				}
			}
			if err := l.same(ref, got); err != nil || uint64(len(got)) != l.count(ref) {
				t.Fatalf("partition %d: %d records, %d acked: %v", ref.Partition, len(got), l.count(ref), err)
			}
		}
	}
}

func boundaries(t *testing.T, s store.Store) {
	h := start(t, s, 1)
	rd := h.readers[0]
	id := format.UUID{0x01, 0x95, 15: 3}
	var acks []writer.Result
	for seq := range 3 {
		recs := []format.Record{{Value: []byte("a")}, {Value: []byte("b")}, {Value: []byte("c")}}
		res, err := h.produce(writer.Produce{Topic: "orders", Partition: 0, Producer: id, Seq: uint64(seq), Records: recs})
		if err != nil || res.Code != core.Committed {
			t.Fatalf("%+v %v", res, err)
		}
		acks = append(acks, res)
	}
	f := func(off uint64, maxBytes int) reader.Fetch {
		return reader.Fetch{Topic: "orders", Offset: off, MaxBytes: maxBytes, Mode: reader.Fresh}
	}
	for _, c := range []struct {
		off      uint64
		maxBytes int
		want     int
	}{{0, 0, 9}, {2, 1, 1}, {3, 1, 3}, {5, 0, 4}, {8, 0, 1}, {9, 0, 0}, {10, 0, 0}, {1 << 50, 0, 0}} {
		res, err := h.fetch(rd, f(c.off, c.maxBytes))
		wantCode(t, res, err, core.OK)
		if len(res.Records) != c.want || res.HighWatermark != 9 || contiguous(c.off, res.Records) != nil {
			t.Fatalf("offset %d max %d: %d records, hw %d", c.off, c.maxBytes, len(res.Records), res.HighWatermark)
		}
		if c.want > 0 && res.Records[0].Offset != c.off {
			t.Fatalf("offset %d: first record %d", c.off, res.Records[0].Offset)
		}
	}
	if acks[2].Offsets.Last != 8 {
		t.Fatalf("acks %+v", acks)
	}
	res, err := h.fetch(rd, reader.Fetch{Topic: "orders", Partition: 1, Mode: reader.Fresh})
	wantCode(t, res, err, core.OK)
	if res.HighWatermark != 0 {
		t.Fatalf("empty partition: %+v", res)
	}
	res, err = h.fetch(rd, reader.Fetch{Topic: "orders", Partition: 9})
	wantCode(t, res, err, core.TopicNotFound)
}

func corruptBlock(t *testing.T, s store.Store) {
	h := start(t, s, 1)
	rd := h.readers[0]
	for p := range 2 {
		id := format.UUID{0x01, 0x95, 15: byte(4 + p)}
		res, err := h.produce(writer.Produce{Topic: "orders", Partition: uint32(p), Producer: id, Records: []format.Record{{Value: []byte("ok")}}})
		if err != nil || res.Code != core.Committed {
			t.Fatalf("%+v %v", res, err)
		}
	}
	var ref format.BlockRef
	for gen := uint64(2); ; gen++ {
		r := get(t, s, format.LogKey(cg, gen))
		if r.Outcome != store.OK {
			t.Fatal("no commit for partition 0")
		}
		c, err := format.DecodeCommit(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Entries) > 0 && c.Entries[0].Partition == 0 {
			ref = c.Entries[0].Blocks[0]
			break
		}
	}
	orig := get(t, s, ref.Segment).Body
	bad := bytes.Clone(orig)
	bad[ref.Range.Offset+uint64(ref.Range.Length)/2] ^= 1
	put(t, s, ref.Segment, bad, store.Unconditional())
	audited(t, s, "V-10")
	res, err := h.fetch(rd, reader.Fetch{Topic: "orders", Partition: 0})
	wantCode(t, res, err, core.Unavailable)
	if !strings.Contains(res.Reason, "corrupt block") || len(res.Records) != 0 {
		t.Fatalf("got %+v", res)
	}
	if res, err := h.fetch(rd, reader.Fetch{Topic: "orders", Partition: 1}); err != nil || res.Code != core.OK || len(res.Records) == 0 {
		t.Fatalf("an intact partition failed too: %+v %v", res, err)
	}
	put(t, s, ref.Segment, orig, store.Unconditional())
	res, err = h.fetch(rd, reader.Fetch{Topic: "orders", Partition: 0})
	wantCode(t, res, err, core.OK)
	if len(res.Records) != 1 || string(res.Records[0].Value) != "ok" {
		t.Fatalf("got %+v", res)
	}
}

// coldReader starts a reader after 160 batches from four producers: it lists
// once, fetches records in parallel and serves every offset.
func coldReader(t *testing.T, s store.Store) {
	h := start(t, s, 0)
	l := newLedger()
	r := rand.New(rand.NewPCG(3, 4))
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for p := range 4 {
		ref := parts[p%2]
		id := format.UUID{0x01, 0x97, 15: byte(p)}
		plans := make([][]format.Record, 40)
		for i := range plans {
			plans[i] = batch(r, p, i)
		}
		wg.Go(func() {
			for seq, recs := range plans {
				res, err := h.produce(writer.Produce{Topic: ref.Topic, Partition: ref.Partition, Producer: id, Seq: uint64(seq), Records: recs})
				if err == nil && res.Code != core.Committed {
					err = fmt.Errorf("%+v", res)
				}
				if err == nil {
					err = l.ack(ref, res.Offsets.First, recs)
				}
				if err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	rd := h.addReader("late")
	for _, ref := range parts {
		var got []reader.Record
		for uint64(len(got)) < l.count(ref) {
			res, err := h.fetch(rd, reader.Fetch{Topic: ref.Topic, Partition: ref.Partition, Offset: uint64(len(got)), MaxBytes: 64 << 10})
			wantCode(t, res, err, core.OK)
			if len(res.Records) == 0 {
				t.Fatalf("partition %d stopped at %d of %d", ref.Partition, len(got), l.count(ref))
			}
			got = append(got, res.Records...)
		}
		if err := errors.Join(contiguous(0, got), l.same(ref, got)); err != nil {
			t.Fatal(err)
		}
	}
}
