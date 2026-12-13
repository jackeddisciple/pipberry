package e2e

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// process is one incarnation of an agent: its own runtime and a writer
// that recovers the group from the bucket.
type process struct {
	rt *runtime.Runtime
	w  *runtime.Actor
}

type alerts struct {
	mu    sync.Mutex
	codes []string
}

func (a *alerts) add(_ string, al core.Alert) {
	a.mu.Lock()
	a.codes = append(a.codes, string(al.Code)+": "+al.Reason)
	a.mu.Unlock()
}

// unexpected returns every alert other than an uncertain commit.
func (a *alerts) unexpected() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []string
	for _, c := range a.codes {
		if !strings.HasPrefix(c, string(core.AlertUncertain)) {
			out = append(out, c)
		}
	}
	return out
}

func boot(s store.Store, cfg writer.Config, al *alerts) (*process, error) {
	rt := runtime.New(runtime.Config{Store: s, NewEnv: func(string) env.Env { return env.NewSystem() }, OnAlert: al.add})
	w, err := writer.Recover(cfg)
	if err != nil {
		return nil, err
	}
	a, err := rt.Spawn("writer", w)
	if err != nil {
		return nil, err
	}
	return &process{rt: rt, w: a}, nil
}

func mustBoot(t *testing.T, s store.Store, cfg writer.Config, al *alerts) *process {
	t.Helper()
	p, err := boot(s, cfg, al)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// kill stops the process the way a crash does, then waits for its requests
// to settle: a restart at the same epoch relies on that.
func (p *process) kill(s store.Store) {
	p.rt.Close()
	if m, ok := s.(*memory.Store); ok {
		m.Flush()
		return
	}
	time.Sleep(50 * time.Millisecond)
}

func crashConfig() writer.Config {
	return writer.Config{Cluster: cluster, CG: cg, Agent: "agent-a", Partitions: parts, MaxBatchDelay: 2 * time.Millisecond, CommitDeadline: 2 * time.Second, RecheckBase: 20 * time.Millisecond, RecheckMax: 200 * time.Millisecond}
}

type seqKey struct {
	ref format.PartitionRef
	id  format.UUID
	seq uint64
}

// crashAndRetry runs producers that retry every sequence with identical
// bytes after any error or ambiguous answer, while the writer's process is
// killed and restarted from the bucket again and again. Every sequence must
// commit exactly once at the offsets it was acknowledged with, the chain
// must pass the reference model, and a cold reader must read exactly what
// was acknowledged.
func crashAndRetry(t *testing.T, s store.Store, scale int) {
	var al alerts
	cfg := crashConfig()
	var mu sync.Mutex
	cur := mustBoot(t, s, cfg, &al)
	current := func() *runtime.Actor {
		mu.Lock()
		defer mu.Unlock()
		return cur.w
	}
	l := newLedger()
	acked := sync.Map{}
	var wg sync.WaitGroup
	errs := make(chan error, 8*scale)
	r := rand.New(rand.NewPCG(11, uint64(scale)))
	for p := range 2 * scale {
		ref := parts[p%2]
		id := format.UUID{0x01, 0x98, 15: byte(p)}
		plans := make([][]format.Record, 12*scale)
		for i := range plans {
			plans[i] = batch(r, p, i)
		}
		wg.Go(func() {
			for seq, recs := range plans {
				req := writer.Produce{Topic: ref.Topic, Partition: ref.Partition, Producer: id, Seq: uint64(seq), Records: recs}
				for attempt := 0; ; attempt++ {
					if attempt == 5000 {
						errs <- fmt.Errorf("producer %d seq %d never acknowledged", p, seq)
						return
					}
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					out, err := current().Call(ctx, req)
					cancel()
					if err != nil {
						time.Sleep(2 * time.Millisecond)
						continue
					}
					res := out.(writer.Result)
					if res.Code == core.UnknownResult || res.Code == core.Unavailable {
						time.Sleep(5 * time.Millisecond)
						continue
					}
					if res.Code != core.Committed && (res.Code != core.Duplicate || res.OutOfWindow) {
						errs <- fmt.Errorf("producer %d seq %d: %+v", p, seq, res)
						return
					}
					if err := l.ack(ref, res.Offsets.First, recs); err != nil {
						errs <- err
						return
					}
					acked.Store(seqKey{ref, id, uint64(seq)}, res.Offsets)
					break
				}
			}
		})
	}
	var running atomic.Bool
	running.Store(true)
	crashes := 0
	var crasher sync.WaitGroup
	crasher.Go(func() {
		for running.Load() && crashes < 4*scale {
			time.Sleep(time.Duration(5+r.IntN(40)) * time.Millisecond)
			mu.Lock()
			old := cur
			mu.Unlock()
			old.kill(s)
			next, err := boot(s, cfg, &al)
			if err != nil {
				errs <- err
				return
			}
			mu.Lock()
			cur = next
			mu.Unlock()
			crashes++
		}
	})
	wg.Wait()
	running.Store(false)
	crasher.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	defer cur.rt.Close()
	if crashes == 0 {
		t.Fatal("no crash happened while producing")
	}
	if bad := al.unexpected(); len(bad) > 0 {
		t.Fatalf("alerts: %q", bad)
	}

	st, n := exactlyOnce(t, s, &acked)
	coldRead(t, cur.rt, l, st)
	t.Logf("%d crashes, %d sequences, head %d", crashes, n, st.Head)
}

// stalling makes every log create fail before it applies while stalled,
// on any store, to hold a commit past its deadline.
type stalling struct {
	store.Store
	stalled atomic.Bool
}

func (s *stalling) Put(ctx context.Context, req store.PutRequest) store.Result {
	if s.stalled.Load() && strings.HasPrefix(req.Key, "cg/"+cg+"/log/") {
		return store.Result{Outcome: store.Transient}
	}
	return s.Store.Put(ctx, req)
}

// uncertainCommit holds a commit past its deadline: the client hears
// UNKNOWN_RESULT, the writer refuses work while it is uncertain, and once
// the store heals the identical bytes decide the slot, so a retry learns
// the original offsets.
func uncertainCommit(t *testing.T, s store.Store) {
	var al alerts
	st := &stalling{Store: s}
	cfg := crashConfig()
	cfg.CommitDeadline = 300 * time.Millisecond
	p := mustBoot(t, st, cfg, &al)
	defer p.rt.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	produce := func(seq uint64, want core.Code) writer.Result {
		t.Helper()
		out, err := p.w.Call(ctx, writer.Produce{Topic: "orders", Partition: 0, Producer: format.UUID{0x01, 0x99, 15: 1}, Seq: seq, Records: []format.Record{{Value: fmt.Appendf(nil, "v%d", seq)}, {Value: []byte("x")}}})
		if err != nil {
			t.Fatal(err)
		}
		if res := out.(writer.Result); res.Code != want {
			t.Fatalf("seq %d: %+v, want %v", seq, res, want)
		}
		return out.(writer.Result)
	}
	phase := func() string {
		out, err := p.w.Call(ctx, writer.Describe{})
		if err != nil {
			t.Fatal(err)
		}
		return out.(writer.Status).Phase
	}
	if ph := phase(); ph != "serving" {
		t.Fatalf("opened %s", ph)
	}
	produce(0, core.Committed)
	st.stalled.Store(true)
	produce(1, core.UnknownResult)
	produce(1, core.Unavailable)
	if ph := phase(); ph != "uncertain" && ph != "recovering" {
		t.Fatalf("phase %s", ph)
	}
	st.stalled.Store(false)
	for end := time.Now().Add(20 * time.Second); phase() != "serving"; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("still %s", phase())
		}
	}
	if dup := produce(1, core.Duplicate); dup.Offsets != (format.OffsetRange{First: 2, Last: 3}) {
		t.Fatalf("retry learned %+v", dup.Offsets)
	}
	if next := produce(2, core.Committed); next.Offsets.First != 4 {
		t.Fatalf("next %+v", next.Offsets)
	}
	if chain := verifyChain(t, s); chain.Head != 4 || nextOffset(chain, parts[0]) != 6 {
		t.Fatalf("chain %+v", chain)
	}
	if bad := al.unexpected(); len(bad) > 0 || len(al.codes) != 1 {
		t.Fatalf("alerts %q", al.codes)
	}
}

// exactlyOnce checks the chain against the reference model and that every
// acknowledged sequence is committed once, at the offsets it was acked at.
func exactlyOnce(t *testing.T, s store.Store, acked *sync.Map) (refmodel.State, int) {
	t.Helper()
	st := verifyChain(t, s)
	seen := map[seqKey]format.OffsetRange{}
	for gen := uint64(2); gen <= st.Head; gen++ {
		c, err := format.DecodeCommit(get(t, s, format.LogKey(cg, gen)).Body)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range c.Entries {
			first := e.Offsets.First
			for _, b := range e.Blocks {
				k := seqKey{e.Ref(), b.Producer.ID, b.Producer.Seq}
				if _, dup := seen[k]; dup {
					t.Fatalf("%v committed twice", k)
				}
				seen[k] = format.OffsetRange{First: first, Last: first + uint64(b.Records) - 1}
				first += uint64(b.Records)
			}
		}
	}
	n := 0
	acked.Range(func(k, v any) bool {
		n++
		if seen[k.(seqKey)] != v.(format.OffsetRange) {
			t.Errorf("%v acknowledged at %+v, committed at %+v", k, v, seen[k.(seqKey)])
		}
		return true
	})
	if n != len(seen) {
		t.Fatalf("%d sequences acknowledged, %d committed", n, len(seen))
	}
	return st, n
}

// coldRead reads every partition from 0 with a new reader and compares it
// with what was acknowledged.
func coldRead(t *testing.T, rt *runtime.Runtime, l *ledger, st refmodel.State) {
	t.Helper()
	rd, err := reader.New(reader.Config{Cluster: cluster, CG: cg})
	if err != nil {
		t.Fatal(err)
	}
	late, err := rt.Spawn("late", rd)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range parts {
		var got []reader.Record
		for uint64(len(got)) < l.count(ref) {
			out, err := late.Call(context.Background(), reader.Fetch{Topic: ref.Topic, Partition: ref.Partition, Offset: uint64(len(got)), MaxBytes: 64 << 10})
			if err != nil {
				t.Fatal(err)
			}
			res := out.(reader.Result)
			if res.Code != core.OK || len(res.Records) == 0 {
				t.Fatalf("partition %d stopped at %d of %d: %+v", ref.Partition, len(got), l.count(ref), res.Code)
			}
			got = append(got, res.Records...)
		}
		if err := errors.Join(contiguous(0, got), l.same(ref, got)); err != nil {
			t.Fatal(err)
		}
		if nextOffset(st, ref) != l.count(ref) {
			t.Fatalf("partition %d holds %d records, %d acknowledged", ref.Partition, nextOffset(st, ref), l.count(ref))
		}
	}
}
