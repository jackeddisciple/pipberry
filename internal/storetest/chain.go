package storetest

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"reflect"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Chain drives one writer through the commit protocol against a store. Every
// segment and commit record is created with IfAbsent; an ambiguous outcome is
// retried with the identical bytes, and a 412 is settled by reading the slot
// back. Replay then rebuilds the group from the store alone.
type Chain struct {
	Store   store.Store
	Cluster string
	CG      string
	// Commits is the number of appends after genesis (default 20).
	Commits int
	Seed    uint64
	// Advance moves virtual time before each retry so delayed writes can
	// land. Nil for real stores.
	Advance func()
	// MaxAttempts bounds the attempts per request (default 200).
	MaxAttempts int
}

type ChainStats struct {
	Commits   int
	Retries   int
	ReadBacks int
	Probes    int
	Blocks    int
	State     refmodel.State
}

const chainAgent = "agent-a"

func (c Chain) withDefaults() Chain {
	if c.Cluster == "" {
		c.Cluster = "storetest"
	}
	if c.CG == "" {
		c.CG = "orders.g0"
	}
	if c.Commits <= 0 {
		c.Commits = 20
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 200
	}
	return c
}

// Run writes the chain, replays it from the store and fails unless the
// replayed state equals the writer's own.
func (c Chain) Run(t T) ChainStats {
	t.Helper()
	c = c.withDefaults()
	w := &chainWriter{Chain: c, t: t, rand: rand.New(rand.NewPCG(c.Seed, 0x5eed))}
	w.live = refmodel.New(refmodel.Config{}, nil)
	w.producer[0], w.producer[15] = 0x01, byte(c.Seed)|0x80
	w.genesis()
	for range c.Commits {
		w.append()
	}
	state, probes, blocks := c.replay(t)
	if !reflect.DeepEqual(state, w.live.State()) {
		t.Fatalf("replayed state %+v differs from the writer's %+v", state, w.live.State())
	}
	w.stats.Probes, w.stats.Blocks, w.stats.State = probes, blocks, state
	return w.stats
}

// Replay rebuilds the group from the store and returns its state.
func (c Chain) Replay(t T) refmodel.State {
	t.Helper()
	state, _, _ := c.withDefaults().replay(t)
	return state
}

type chainWriter struct {
	Chain
	t        T
	rand     *rand.Rand
	live     *refmodel.Model
	producer format.UUID
	ms       int64
	stats    ChainStats
}

func (w *chainWriter) record(kind format.Kind) *format.Commit {
	s := w.live.State()
	w.ms += 250
	var entropy [10]byte
	for i := range entropy {
		entropy[i] = byte(w.rand.Uint32())
	}
	c := &format.Commit{
		Format: format.CommitFormat, Cluster: w.Cluster, CG: w.CG, Gen: s.Head + 1, Kind: kind, Epoch: max(s.Epoch, 1),
		Writer:    format.Writer{Agent: chainAgent, Attempt: format.NewULID(uint64(1765400000000+w.ms), entropy)},
		CreatedMs: 1765400000000 + w.ms,
	}
	if s.Head > 0 {
		c.Prev = &format.PrevLink{Gen: s.Head, SHA256: s.HeadHash}
	}
	return c
}

func (w *chainWriter) genesis() {
	c := w.record(format.KindGenesis)
	c.Genesis = &format.Genesis{Owner: chainAgent, Partitions: []format.PartitionRef{{Topic: "orders", Partition: 0}}}
	w.commit(c)
}

func (w *chainWriter) append() {
	s := w.live.State()
	gen, next, seq := s.Head+1, s.Partitions[0].NextOffset, uint64(w.stats.Commits-1)
	blk := format.Block{Topic: "orders", Partition: 0, Producer: w.producer, Seq: seq}
	for i := range 1 + w.rand.IntN(4) {
		value := make([]byte, w.rand.IntN(200))
		for j := range value {
			value[j] = byte(w.rand.Uint32())
		}
		blk.Records = append(blk.Records, format.Record{TimestampDelta: int64(i), Key: fmt.Appendf(nil, "k%d", seq), Value: value})
	}
	hdr := format.SegmentHeader{WriterEpoch: s.Epoch, CreatedMs: 1765400000000 + w.ms, WriterAgent: chainAgent, Intents: []format.Intent{{CG: w.CG, Gen: gen}}}
	sw, err := format.NewSegmentWriter(hdr)
	if err != nil {
		w.t.Fatalf("segment header: %v", err)
	}
	loc, err := sw.Append(&blk)
	if err != nil {
		w.t.Fatalf("segment block: %v", err)
	}
	body, err := sw.Finish()
	if err != nil {
		w.t.Fatalf("segment footer: %v", err)
	}
	c := w.record(format.KindAppend)
	segKey := format.SegmentKey(c.CreatedMs, chainAgent, s.Epoch, c.Writer.Attempt)
	w.create(segKey, body)
	n := uint64(len(blk.Records))
	c.Entries = []format.Entry{{
		Topic: "orders", Partition: 0, Offsets: format.OffsetRange{First: next, Last: next + n - 1},
		Blocks: []format.BlockRef{{
			Segment: segKey, Range: format.ByteRange{Offset: loc.Offset, Length: loc.Length}, SHA256: loc.SHA256,
			Records: uint32(n), Producer: format.ProducerSeq{ID: w.producer, Seq: seq},
		}},
	}}
	w.commit(c)
}

func (w *chainWriter) commit(c *format.Commit) {
	raw, err := format.EncodeCommit(c)
	if err != nil {
		w.t.Fatalf("encode gen %d: %v", c.Gen, err)
	}
	w.create(format.LogKey(w.CG, c.Gen), raw)
	if err := w.live.ApplyBytes(raw); err != nil {
		w.t.Fatalf("writer's own record at gen %d is invalid: %v", c.Gen, err)
	}
	w.stats.Commits++
}

// create resolves one create-if-absent exactly as the commit protocol does.
func (w *chainWriter) create(key string, body []byte) {
	sum := sha256.Sum256(body)
	for attempt := 1; ; attempt++ {
		if attempt > w.MaxAttempts {
			w.t.Fatalf("create %s still unresolved after %d attempts", key, w.MaxAttempts)
		}
		if attempt > 1 {
			w.stats.Retries++
			w.advance()
		}
		r := w.Store.Put(w.t.Context(), store.PutRequest{Key: key, Body: body, SHA256: sum})
		switch {
		case r.Outcome == store.OK:
			return
		case r.Outcome == store.PreconditionFailed:
			w.stats.ReadBacks++
			got, found := readBack(w.t, w.Chain, key)
			if !found {
				w.t.Fatalf("create %s: 412 then 404, the store broke read-after-write (C2)", key)
			}
			if !bytes.Equal(got, body) {
				w.t.Fatalf("create %s: the slot holds bytes this writer never wrote", key)
			}
			return
		case r.Outcome.Retryable():
		default:
			w.t.Fatalf("create %s: %v", key, r)
		}
	}
}

func (c Chain) advance() {
	if c.Advance != nil {
		c.Advance()
	}
}

func readBack(t T, c Chain, key string) ([]byte, bool) {
	t.Helper()
	return readRange(t, c, key, nil)
}

func readRange(t T, c Chain, key string, rng *store.ByteRange) ([]byte, bool) {
	t.Helper()
	for attempt := 1; attempt <= c.MaxAttempts; attempt++ {
		r := c.Store.Get(t.Context(), store.GetRequest{Key: key, Range: rng})
		switch {
		case r.Outcome == store.OK:
			return r.Body, true
		case r.Outcome == store.NotFound:
			return nil, false
		case r.Outcome.Retryable():
			c.advance()
		default:
			t.Fatalf("get %s: %v", key, r)
		}
	}
	t.Fatalf("get %s still failing after %d attempts", key, c.MaxAttempts)
	return nil, false
}

// replay finds the head the way recovery does: LIST is only a hint, and GET
// probes past the last listed generation find records LIST has not shown.
func (c Chain) replay(t T) (refmodel.State, int, int) {
	t.Helper()
	prefix := "cg/" + c.CG + "/log/"
	var listed []string
	for attempt := 1; ; attempt++ {
		r := store.ListAll(t.Context(), c.Store, store.ListRequest{Prefix: prefix})
		if r.Outcome == store.OK {
			listed = r.Keys()
			break
		}
		if !r.Outcome.Retryable() || attempt == c.MaxAttempts {
			t.Fatalf("list %s: %v", prefix, r)
		}
		c.advance()
	}
	for i, key := range listed {
		if want := format.LogKey(c.CG, uint64(i+1)); key != want {
			t.Fatalf("listed %s where %s belongs: the chain has a gap or a stray key", key, want)
		}
	}
	segs := &segmentReader{t: t, c: c}
	m := refmodel.New(refmodel.Config{}, segs)
	probes, blocks := 0, 0
	for gen := uint64(1); ; gen++ {
		key := format.LogKey(c.CG, gen)
		raw, found := readBack(t, c, key)
		if !found {
			if gen <= uint64(len(listed)) {
				t.Fatalf("%s is listed but GET says it does not exist (C2)", key)
			}
			break
		}
		if gen > uint64(len(listed)) {
			probes++
		}
		if err := m.ApplyBytes(raw); err != nil {
			t.Fatalf("replay gen %d: %v", gen, err)
		}
		rec, _ := format.DecodeCommit(raw)
		for _, e := range rec.Entries {
			for _, b := range e.Blocks {
				if b.IsInline() {
					continue
				}
				body, ok := readRange(t, c, b.Segment, &store.ByteRange{Off: int64(b.Range.Offset), Len: int64(b.Range.Length)})
				if !ok {
					t.Fatalf("gen %d references missing segment %s", gen, b.Segment)
				}
				blk, err := format.DecodeBlock(body, b.SHA256)
				if err != nil {
					t.Fatalf("gen %d block in %s: %v", gen, b.Segment, err)
				}
				if uint32(len(blk.Records)) != b.Records {
					t.Fatalf("gen %d block has %d records, the commit says %d", gen, len(blk.Records), b.Records)
				}
				blocks++
			}
		}
	}
	return m.State(), probes, blocks
}

type segmentReader struct {
	t T
	c Chain
}

func (r *segmentReader) Segment(key string) (refmodel.SegmentInfo, bool) {
	raw, ok := readBack(r.t, r.c, key)
	if !ok {
		return refmodel.SegmentInfo{}, false
	}
	seg, err := format.DecodeSegment(raw)
	if err != nil {
		r.t.Errorf("segment %s: %v", key, err)
		return refmodel.SegmentInfo{}, false
	}
	return refmodel.SegmentInfoOf(seg), true
}

// Try runs fn against a recorder and reports whether it passed, so callers
// can assert that a workload fails on a broken store.
func Try(t T, fn func(T)) (bool, []string) {
	rec := &recorder{ctx: t.Context()}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(rec)
	}()
	<-done
	return !rec.failed, rec.msgs
}
