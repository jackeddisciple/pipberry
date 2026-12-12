package runtime

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// ledger writes n objects one at a time with bodies drawn from its env,
// reads each back, pauses on a timer between them, lists what it wrote and
// replies with the keys. It is sequential, so its log cannot depend on how
// a driver schedules completions.
type ledger struct {
	ids   core.IDs
	from  core.ClientRef
	n, at int
	body  []byte
	wait  uint64
}

func (l *ledger) key() string { return fmt.Sprintf("ledger/%03d", l.at) }

func (l *ledger) next(e env.Env) []core.Effect {
	l.at++
	l.body = fmt.Appendf(nil, "%d:%x", l.at, e.Rand().Uint64())
	l.wait = l.ids.Next()
	return []core.Effect{core.StorePut{ID: l.wait, Key: l.key(), Body: l.body}}
}

func (l *ledger) Handle(ev core.Event, e env.Env) []core.Effect {
	switch ev := ev.(type) {
	case core.Request:
		l.from, l.n = ev.From, ev.Body.(int)
		return l.next(e)
	case core.StoreResult:
		if ev.ID != l.wait {
			return nil
		}
		l.wait = l.ids.Next()
		switch {
		case len(ev.Keys) > 0 || (ev.Outcome == store.OK && l.at > l.n):
			return []core.Effect{core.Reply{To: l.from, Body: ev.Keys}}
		case ev.Body == nil:
			return []core.Effect{core.StoreGet{ID: l.wait, Key: l.key()}}
		case bytes.Equal(ev.Body, l.body):
			return []core.Effect{core.SetTimer{ID: l.wait, After: time.Millisecond}}
		default:
			panic("read back other bytes")
		}
	case core.TimerFired:
		if ev.ID != l.wait {
			return nil
		}
		if l.at == l.n {
			l.at++
			l.wait = l.ids.Next()
			return []core.Effect{core.StoreList{ID: l.wait, Prefix: "ledger/"}}
		}
		return l.next(e)
	}
	return nil
}

type entry struct {
	Event   core.Event
	Effects []core.Effect
}

func TestOneMachineGivesIdenticalEffectLogsUnderBothDrivers(t *testing.T) {
	const n, seed = 12, 77

	clock := env.NewManual(seed)
	d := coretest.New(memory.New(memory.Config{Clock: clock}), clock, 1)
	d.Record = true
	d.Add("ledger", &ledger{}, seed)
	d.Start("ledger")
	ref := d.Call("ledger", n)
	if !d.RunUntilIdle(time.Minute) {
		t.Fatal("scripted run did not go idle")
	}
	scriptedReply, _ := d.Reply(ref)
	var scripted []entry
	for _, e := range d.Log() {
		scripted = append(scripted, entry{e.Event, e.Effects})
	}

	var mu sync.Mutex
	var live []entry
	r := New(Config{
		Store:  memory.New(memory.Config{}),
		NewEnv: func(string) env.Env { return env.NewManual(seed) },
		Trace: func(_ string, ev core.Event, effects []core.Effect) {
			mu.Lock()
			live = append(live, entry{ev, effects})
			mu.Unlock()
		},
	})
	defer r.Close()
	a, err := r.Spawn("ledger", &ledger{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	liveReply, err := a.Call(ctx, n)
	if err != nil {
		t.Fatal(err)
	}

	if len(scripted) != 2+n*3+1 {
		t.Fatalf("scripted log has %d entries", len(scripted))
	}
	mu.Lock()
	defer mu.Unlock()
	if diff := cmp.Diff(scripted, live, cmp.AllowUnexported(store.Condition{})); diff != "" {
		t.Fatalf("effect logs differ (-scripted +runtime):\n%s", diff)
	}
	if diff := cmp.Diff(scriptedReply, liveReply); diff != "" || len(liveReply.([]string)) != n {
		t.Fatalf("replies differ (-scripted +runtime):\n%s", diff)
	}
}
