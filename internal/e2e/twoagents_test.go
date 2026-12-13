package e2e

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// moveUnderLoad runs two agents on one bucket while producers write and
// the group moves between them by takeover and by handoff. Producers
// follow NOT_OWNER to the agent it names and retry everything else with
// identical bytes. Every sequence commits once at its acked offsets, no
// two agents write at one epoch, and a cold reader sees exactly the acks.
func moveUnderLoad(t *testing.T, s store.Store, scale int) {
	var al alerts
	agents := make([]*process, 2)
	for i, id := range []string{"agent-a", "agent-b"} {
		cfg := crashConfig()
		cfg.Agent, cfg.IdleProbe = id, 50*time.Millisecond
		agents[i] = mustBoot(t, s, cfg, &al)
		t.Cleanup(agents[i].rt.Close)
		if i == 0 {
			// agent-a creates genesis before agent-b looks.
			if _, err := agents[0].w.Call(context.Background(), writer.Describe{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	index := map[string]int{"agent-a": 0, "agent-b": 1}

	l := newLedger()
	var acked sync.Map
	var moved atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, 16*scale)
	r := rand.New(rand.NewPCG(21, uint64(scale)))
	for p := range 2 * scale {
		ref := parts[p%2]
		id := format.UUID{0x01, 0x99, 15: byte(p)}
		plans := make([][]format.Record, 10*scale)
		for i := range plans {
			plans[i] = batch(r, p, i)
		}
		wg.Go(func() {
			at := p % 2
			for seq, recs := range plans {
				// Keep moves and writes interleaved however fast either runs.
				for until := time.Now().Add(2 * time.Second); moved.Load() < int64(seq/5) && time.Now().Before(until); {
					time.Sleep(time.Millisecond)
				}
				req := writer.Produce{Topic: ref.Topic, Partition: ref.Partition, Producer: id, Seq: uint64(seq), Records: recs}
				for attempt := 0; ; attempt++ {
					if attempt == 5000 {
						errs <- fmt.Errorf("producer %d seq %d never acknowledged", p, seq)
						return
					}
					res, err := call(agents[at].w, req)
					switch {
					case err != nil, res.Code == core.UnknownResult, res.Code == core.Unavailable:
						time.Sleep(2 * time.Millisecond)
						continue
					case res.Code == core.NotOwner:
						if i, ok := index[res.Owner]; ok {
							at = i
						} else {
							at = 1 - at
						}
						time.Sleep(time.Millisecond)
						continue
					case res.Code != core.Committed && (res.Code != core.Duplicate || res.OutOfWindow):
						errs <- fmt.Errorf("producer %d seq %d at %d: %+v", p, seq, at, res)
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

	var done atomic.Bool
	var mover sync.WaitGroup
	mover.Go(func() {
		owner := 0
		for !done.Load() {
			time.Sleep(time.Duration(2+r.IntN(8)) * time.Millisecond)
			other := 1 - owner
			var body any = writer.TakeOver{}
			target := other
			if moved.Load()%2 == 1 {
				body, target = writer.HandOff{Successor: []string{"agent-a", "agent-b"}[other], Force: true}, owner
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			out, err := agents[target].w.Call(ctx, body)
			cancel()
			if err != nil {
				continue
			}
			if res := out.(writer.OwnershipResult); res.Code == core.OK {
				owner = other
				moved.Add(1)
			} else if i, ok := index[res.Owner]; ok && res.Code == core.NotOwner {
				owner = i
			}
		}
	})
	wg.Wait()
	done.Store(true)
	mover.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if moves := moved.Load(); moves < int64(2*scale) {
		t.Fatalf("the group moved %d times while producing", moves)
	}
	if bad := al.unexpected(); len(bad) > 0 {
		t.Fatalf("alerts: %q", bad)
	}

	st, n := exactlyOnce(t, s, &acked)
	owners := map[uint64]string{}
	for gen := uint64(1); gen <= st.Head; gen++ {
		c, err := format.DecodeCommit(get(t, s, format.LogKey(cg, gen)).Body)
		if err != nil {
			t.Fatal(err)
		}
		if w, ok := owners[c.Epoch]; ok && w != c.Writer.Agent {
			t.Fatalf("record %d: epoch %d written by %s and %s", gen, c.Epoch, w, c.Writer.Agent)
		}
		owners[c.Epoch] = c.Writer.Agent
	}
	coldRead(t, agents[0].rt, l, st)
	t.Logf("%d moves, %d epochs, %d sequences, head %d", moved.Load(), len(owners), n, st.Head)
}

func call(a *runtime.Actor, req writer.Produce) (writer.Result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := a.Call(ctx, req)
	if err != nil {
		return writer.Result{}, err
	}
	return out.(writer.Result), nil
}
