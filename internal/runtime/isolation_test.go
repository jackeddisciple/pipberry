package runtime

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// hungStore never answers calls for some keys, as when a request is lost and
// its caller waits out the timeout.
type hungStore struct {
	store.Store
	hung func(key string) bool
}

func (s *hungStore) wait(ctx context.Context, key string) (store.Result, bool) {
	if !s.hung(key) {
		return store.Result{}, false
	}
	<-ctx.Done()
	return store.Result{Outcome: store.Ambiguous, Err: ctx.Err()}, true
}

func (s *hungStore) Get(ctx context.Context, req store.GetRequest) store.Result {
	if r, ok := s.wait(ctx, req.Key); ok {
		return r
	}
	return s.Store.Get(ctx, req)
}

func (s *hungStore) Put(ctx context.Context, req store.PutRequest) store.Result {
	if r, ok := s.wait(ctx, req.Key); ok {
		return r
	}
	return s.Store.Put(ctx, req)
}

func burst(r *rand.Rand, group string) []string {
	keys := make([]string, 1+r.IntN(40))
	for i := range keys {
		switch r.IntN(3) {
		case 0:
			keys[i] = "get:cg/" + group + "/log/1.json"
		case 1:
			keys[i] = fmt.Sprintf("cg/%s/log/%d.json", group, i)
		default:
			keys[i] = fmt.Sprintf("seg/%s/%d.seg", group, i)
		}
	}
	return keys
}

// Whatever the other groups send and however many of their calls hang, a
// group whose keys work gets its answers.
func TestAFaultInOneGroupNeverBlocksAnother(t *testing.T) {
	for _, tc := range []struct {
		name  string
		hung  int
		stall time.Duration
	}{
		{"one group hangs", 1, time.Hour},
		{"most groups hang", 5, 10 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for seed := range uint64(20) {
				rnd := rand.New(rand.NewPCG(seed, 1))
				groups := 6
				isHung := func(key string) bool {
					for i := range tc.hung {
						if strings.Contains(key, fmt.Sprintf("/g%d/", i)) {
							return true
						}
					}
					return false
				}
				size := func() int { return 2 + rnd.IntN(4) }
				rt := New(Config{
					Store:   &hungStore{Store: memory.New(memory.Config{}), hung: isHung},
					Workers: Workers{SegmentPuts: size(), Puts: size(), Gets: size(), Lists: 1, StallAfter: tc.stall},
				})
				actors := make([]*Actor, groups)
				for i := range groups {
					actors[i] = spawn(t, rt, fmt.Sprintf("g%d", i), fan())
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				for i := range tc.hung {
					for range 3 {
						keys := burst(rnd, fmt.Sprintf("g%d", i))
						go func() { _, _ = actors[i].Call(ctx, keys) }()
					}
				}
				time.Sleep(2 * time.Millisecond)
				var wg sync.WaitGroup
				for i := tc.hung; i < groups; i++ {
					bursts := [][]string{burst(rnd, fmt.Sprintf("g%d", i)), burst(rnd, fmt.Sprintf("g%d", i))}
					wg.Go(func() {
						for _, keys := range bursts {
							if _, err := actors[i].Call(ctx, keys); err != nil {
								t.Errorf("seed %d: g%d, which has no fault: %v", seed, i, err)
								return
							}
						}
					})
				}
				wg.Wait()
				cancel()
				rt.Close()
				if t.Failed() {
					return
				}
			}
		})
	}
}

// laned is a machine that serves independent chains and says so.
type laned struct{ core.Machine }

func (laned) Lane(key string) string { return strings.Split(key, "/")[1] }

func TestLanesOfOneActorDoNotBlockEachOther(t *testing.T) {
	s := &hungStore{Store: memory.New(memory.Config{}), hung: func(k string) bool { return strings.HasPrefix(k, "cg/bad/") }}
	r := newRuntime(t, Config{Store: s, Workers: Workers{Puts: 3, StallAfter: time.Hour}})
	a := spawn(t, r, "a", laned{fan()})
	go func() { _, _ = a.Call(context.Background(), burstOf("cg/bad/log", 20)) }()
	time.Sleep(2 * time.Millisecond)
	call(t, a, burstOf("cg/good/log", 20))
}

func burstOf(dir string, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s/%d.json", dir, i)
	}
	return keys
}

// A busy group takes turns with a quiet one instead of going first.
func TestGroupsTakeTurns(t *testing.T) {
	var mu sync.Mutex
	var order []string
	s := &hungStore{Store: memory.New(memory.Config{}), hung: func(k string) bool {
		mu.Lock()
		order = append(order, k)
		mu.Unlock()
		time.Sleep(time.Millisecond)
		return false
	}}
	r := newRuntime(t, Config{Store: s, Workers: Workers{Puts: 1}})
	busy, quiet := spawn(t, r, "busy", fan()), spawn(t, r, "quiet", fan())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = busy.Call(context.Background(), burstOf("cg/busy/log", 200))
	}()
	time.Sleep(5 * time.Millisecond)
	call(t, quiet, burstOf("cg/quiet/log", 5))
	mu.Lock()
	n := len(order)
	mu.Unlock()
	<-done
	if n > 100 {
		t.Fatalf("5 calls of a quiet group waited for %d of a busy one", n-5)
	}
}

// Calls that hang give their place away, but not without end.
func TestStalledCallsAreBounded(t *testing.T) {
	var mu sync.Mutex
	running := 0
	s := &hungStore{Store: memory.New(memory.Config{}), hung: func(string) bool {
		mu.Lock()
		running++
		mu.Unlock()
		return true
	}}
	r := newRuntime(t, Config{Store: s, Workers: Workers{Puts: 3, StallAfter: time.Millisecond}})
	for i := range 40 {
		a := spawn(t, r, fmt.Sprintf("g%d", i), machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
			if _, ok := ev.(core.Start); !ok {
				return nil
			}
			return []core.Effect{core.StorePut{ID: 1, Key: "k1"}, core.StorePut{ID: 2, Key: "k2"}, core.StorePut{ID: 3, Key: "k3"}}
		}))
		_ = a
	}
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if want := 3 + 3*maxStalled; running != want {
		t.Fatalf("%d calls run at once, want %d", running, want)
	}
}
