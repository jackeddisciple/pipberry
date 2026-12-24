package runtime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

type machineFunc func(core.Event, env.Env) []core.Effect

func (f machineFunc) Handle(ev core.Event, e env.Env) []core.Effect { return f(ev, e) }

func newRuntime(t *testing.T, cfg Config) *Runtime {
	t.Helper()
	if cfg.Store == nil {
		cfg.Store = memory.New(memory.Config{})
	}
	r := New(cfg)
	t.Cleanup(r.Close)
	return r
}

func spawn(t *testing.T, r *Runtime, name string, m core.Machine) *Actor {
	t.Helper()
	a, err := r.Spawn(name, m)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func call(t *testing.T, a *Actor, body any) any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got, err := a.Call(ctx, body)
	if err != nil {
		t.Fatalf("call %v: %v", body, err)
	}
	return got
}

// recorder notes every int it is sent, issues a GET for each so store
// results interleave with sends, and reports overlapping Handle calls.
type recorder struct {
	ids     core.IDs
	seen    []int
	results int
	inside  atomic.Int32
	overlap atomic.Bool
}

func (m *recorder) Handle(ev core.Event, _ env.Env) []core.Effect {
	if m.inside.Add(1) > 1 {
		m.overlap.Store(true)
	}
	defer m.inside.Add(-1)
	switch ev := ev.(type) {
	case core.Start:
		m.seen = append(m.seen, -1)
	case core.StoreResult:
		m.results++
	case core.Request:
		if ev.Body == "dump" {
			return []core.Effect{core.Reply{To: ev.From, Body: slices.Clone(m.seen)}}
		}
		n := ev.Body.(int)
		m.seen = append(m.seen, n)
		return []core.Effect{core.StoreGet{ID: m.ids.Next(), Key: "k"}, core.Reply{To: ev.From}}
	}
	return nil
}

func TestOneActorHandlesEventsStrictlyInArrivalOrder(t *testing.T) {
	r := newRuntime(t, Config{})
	m := &recorder{}
	a := spawn(t, r, "g", m)
	const n = 5000
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range n {
			if _, err := a.Call(context.Background(), i); err != nil {
				t.Error(err)
				return
			}
		}
	})
	wg.Wait()
	seen := call(t, a, "dump").([]int)
	if len(seen) != n+1 || seen[0] != -1 {
		t.Fatalf("saw %d events, first %v; Start must come first", len(seen), seen[:1])
	}
	for i, v := range seen[1:] {
		if v != i {
			t.Fatalf("event %d is %d: order broken", i, v)
		}
	}
	if m.overlap.Load() {
		t.Fatal("two Handle calls overlapped on one actor")
	}
}

func TestSendersInterleaveButEachSendersOrderHolds(t *testing.T) {
	r := newRuntime(t, Config{})
	m := &recorder{}
	a := spawn(t, r, "g", m)
	var wg sync.WaitGroup
	for s := range 8 {
		wg.Go(func() {
			for i := range 300 {
				if _, err := a.Call(context.Background(), s*1000+i); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	last := map[int]int{}
	for _, v := range call(t, a, "dump").([]int)[1:] {
		s, i := v/1000, v%1000
		if prev, ok := last[s]; ok && i != prev+1 {
			t.Fatalf("sender %d: %d after %d", s, i, prev)
		}
		last[s] = i
	}
	if m.overlap.Load() {
		t.Fatal("two Handle calls overlapped on one actor")
	}
}

func TestGroupsRunInParallel(t *testing.T) {
	r := newRuntime(t, Config{})
	release := make(chan struct{})
	blocked := make(chan struct{})
	spawn(t, r, "a", machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			close(blocked)
			<-release
			return []core.Effect{core.Reply{To: req.From}}
		}
		return nil
	}))
	b := spawn(t, r, "b", machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			return []core.Effect{core.Reply{To: req.From, Body: "b"}}
		}
		return nil
	}))
	a, _ := r.Actor("a")
	done := make(chan error, 1)
	go func() {
		_, err := a.Call(context.Background(), "x")
		done <- err
	}()
	<-blocked
	for range 100 {
		if got := call(t, b, "y"); got != "b" {
			t.Fatalf("b answered %v", got)
		}
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type sized int

func (s sized) Size() int { return int(s) }

// holder keeps requests until it is sent "release".
func holder() core.Machine {
	var held []core.ClientRef
	return machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		req, ok := ev.(core.Request)
		if !ok {
			return nil
		}
		if req.Body != "release" {
			held = append(held, req.From)
			return nil
		}
		out := []core.Effect{core.Reply{To: req.From}}
		for _, c := range held {
			out = append(out, core.Reply{To: c, Body: "released"})
		}
		held = nil
		return out
	})
}

func TestBackpressureFailsFastPerGroupAndPerAgent(t *testing.T) {
	const size = 400 - RequestOverhead
	r := newRuntime(t, Config{MaxGroupBytes: 1000, MaxAgentBytes: 1300})
	a := spawn(t, r, "a", holder())
	b := spawn(t, r, "b", holder())

	results := make(chan error, 8)
	hold := func(x *Actor) {
		go func() {
			got, err := x.Call(context.Background(), sized(size))
			if err == nil && got != "released" {
				err = errors.New("wrong reply")
			}
			results <- err
		}()
	}
	waitBuffered := func(want int64) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for r.Buffered() != want {
			if time.Now().After(deadline) {
				t.Fatalf("buffered %d, want %d", r.Buffered(), want)
			}
			time.Sleep(time.Millisecond)
		}
	}
	hold(a)
	hold(a)
	waitBuffered(800)
	start := time.Now()
	if _, err := a.Call(context.Background(), sized(size)); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("third call on a: %v, want ErrUnavailable", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("over the group cap must fail fast, not queue")
	}
	hold(b)
	waitBuffered(1200)
	if _, err := b.Call(context.Background(), sized(size)); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("b over the agent cap: %v", err)
	}
	if got := call(t, a, "release"); got != nil {
		t.Fatalf("release reply %v", got)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	hold(b)
	waitBuffered(800)
	call(t, b, "release")
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	waitBuffered(0)
}

func TestBuggifySmallMailboxShrinksTheGroupCap(t *testing.T) {
	small := env.NewManual(1)
	small.SetBuggify(env.SiteSmallMailbox, true)
	r := newRuntime(t, Config{NewEnv: func(name string) env.Env {
		if name == "small" {
			return small
		}
		return env.NewManual(1)
	}})
	echo := machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			return []core.Effect{core.Reply{To: req.From, Body: "ok"}}
		}
		return nil
	})
	big := sized(env.SmallMailbox)
	if got := call(t, spawn(t, r, "normal", echo), big); got != "ok" {
		t.Fatalf("normal: %v", got)
	}
	a := spawn(t, r, "small", echo)
	if _, err := a.Call(context.Background(), big); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("small mailbox took %d bytes: %v", big, err)
	}
	if got := call(t, a, sized(env.SmallMailbox/2)); got != "ok" {
		t.Fatalf("small: %v", got)
	}
}

func TestACanceledCallerKeepsItsBytesUntilTheReply(t *testing.T) {
	r := newRuntime(t, Config{})
	a := spawn(t, r, "a", holder())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := a.Call(ctx, sized(1000)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if r.Buffered() != 1000+RequestOverhead {
		t.Fatalf("buffered %d: the machine still holds the request", r.Buffered())
	}
	call(t, a, "release")
	if r.Buffered() != 0 {
		t.Fatalf("buffered %d after the reply", r.Buffered())
	}
}

func TestTimersFireInOrderAndNotEarly(t *testing.T) {
	r := newRuntime(t, Config{})
	var fired []uint64
	var from core.ClientRef
	var began time.Time
	a := spawn(t, r, "t", machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		switch ev := ev.(type) {
		case core.Request:
			from = ev.From
			began = time.Now()
			return []core.Effect{
				core.SetTimer{ID: 3, After: 60 * time.Millisecond},
				core.SetTimer{ID: 1, After: 20 * time.Millisecond},
				core.SetTimer{ID: 2, After: 40 * time.Millisecond},
			}
		case core.TimerFired:
			fired = append(fired, ev.ID)
			if len(fired) == 3 {
				return []core.Effect{core.Reply{To: from, Body: time.Since(began)}}
			}
		}
		return nil
	}))
	elapsed := call(t, a, nil).(time.Duration)
	if !slices.Equal(fired, []uint64{1, 2, 3}) || elapsed < 60*time.Millisecond {
		t.Fatalf("fired %v after %v", fired, elapsed)
	}
}

// slowStore holds GETs for a moment and segment PUTs until released, and
// tracks how many GETs run at once.
type slowStore struct {
	store.Store
	segments      chan struct{}
	inGet, maxGet atomic.Int32
}

func (s *slowStore) Get(ctx context.Context, req store.GetRequest) store.Result {
	n := s.inGet.Add(1)
	defer s.inGet.Add(-1)
	for {
		m := s.maxGet.Load()
		if n <= m || s.maxGet.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(5 * time.Millisecond)
	return s.Store.Get(ctx, req)
}

func (s *slowStore) Put(ctx context.Context, req store.PutRequest) store.Result {
	if strings.HasPrefix(req.Key, "seg/") {
		select {
		case <-s.segments:
		case <-ctx.Done():
			return store.Result{Outcome: store.Ambiguous, Err: ctx.Err()}
		}
	}
	return s.Store.Put(ctx, req)
}

// fan issues the effects a request names and replies once all results are in.
func fan() core.Machine {
	var ids core.IDs
	waiting := map[core.ClientRef]int{}
	owner := map[uint64]core.ClientRef{}
	return machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		switch ev := ev.(type) {
		case core.Request:
			var out []core.Effect
			for _, key := range ev.Body.([]string) {
				id := ids.Next()
				owner[id] = ev.From
				if strings.HasPrefix(key, "get:") {
					out = append(out, core.StoreGet{ID: id, Key: key[4:]})
				} else {
					out = append(out, core.StorePut{ID: id, Key: key, Body: []byte("x")})
				}
			}
			waiting[ev.From] = len(out)
			return out
		case core.StoreResult:
			from := owner[ev.ID]
			if waiting[from]--; waiting[from] == 0 {
				return []core.Effect{core.Reply{To: from, Body: ev.Outcome}}
			}
		}
		return nil
	})
}

func TestStoreEffectsRunOnBoundedPoolsPerClass(t *testing.T) {
	s := &slowStore{Store: memory.New(memory.Config{}), segments: make(chan struct{})}
	r := newRuntime(t, Config{Store: s, Workers: Workers{Gets: 3, SegmentPuts: 1, Puts: 1, Lists: 1}})
	a := spawn(t, r, "a", fan())
	var keys []string
	for range 24 {
		keys = append(keys, "get:k")
	}
	call(t, a, keys)
	if got := s.maxGet.Load(); got < 2 || got > 3 {
		t.Fatalf("%d GETs ran at once with a pool of 3", got)
	}
	b := spawn(t, r, "b", fan())
	stuck := make(chan error, 1)
	go func() {
		_, err := b.Call(context.Background(), []string{"seg/2026/01/01/00/a-1-x.seg"})
		stuck <- err
	}()
	if got := call(t, a, []string{"cg/a/log/1.json"}); got != store.OK {
		t.Fatalf("commit create behind a stuck segment upload: %v", got)
	}
	close(s.segments)
	if err := <-stuck; err != nil {
		t.Fatal(err)
	}
}

func TestCloseFailsWaitersAndRefusesNewWork(t *testing.T) {
	r := New(Config{Store: memory.New(memory.Config{})})
	a, err := r.Spawn("a", holder())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Spawn("a", holder()); err == nil {
		t.Fatal("spawned the same name twice")
	}
	waiting := make(chan error, 1)
	go func() {
		_, err := a.Call(context.Background(), sized(10))
		waiting <- err
	}()
	for r.Buffered() == 0 {
		time.Sleep(time.Millisecond)
	}
	r.Close()
	if err := <-waiting; !errors.Is(err, ErrClosed) {
		t.Fatalf("waiter got %v", err)
	}
	if _, err := a.Call(context.Background(), 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("call after close: %v", err)
	}
	if _, err := r.Spawn("b", holder()); !errors.Is(err, ErrClosed) {
		t.Fatalf("spawn after close: %v", err)
	}
	if err := a.Send(core.TimerFired{ID: 1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("send after close: %v", err)
	}
	r.Close()
}

func TestTraceSeesEveryHandleCallWithItsEnv(t *testing.T) {
	var mu sync.Mutex
	var events []string
	r := newRuntime(t, Config{
		NewEnv: func(name string) env.Env { return env.NewManual(uint64(len(name))) },
		Trace: func(name string, ev core.Event, effects []core.Effect) {
			mu.Lock()
			defer mu.Unlock()
			if _, ok := ev.(core.Request); ok {
				events = append(events, name)
			}
			_ = effects
		},
	})
	a := spawn(t, r, "abc", machineFunc(func(ev core.Event, e env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			return []core.Effect{core.Reply{To: req.From, Body: e.Rand().Uint64()}}
		}
		return nil
	}))
	got := call(t, a, nil)
	if want := env.NewManual(3).Rand().Uint64(); got != want {
		t.Fatalf("machine did not get the env from NewEnv: %v vs %v", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(events, []string{"abc"}) {
		t.Fatalf("trace saw %v", events)
	}
}

func TestAlertsReachOnAlertWithTheActorName(t *testing.T) {
	var mu sync.Mutex
	var got []string
	r := newRuntime(t, Config{OnAlert: func(name string, a core.Alert) {
		mu.Lock()
		got = append(got, name+" "+string(a.Code)+" "+a.Reason)
		mu.Unlock()
	}})
	a := spawn(t, r, "writer/g0", machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			return []core.Effect{core.Alert{Code: core.AlertCorruptChain, Reason: "gen 3"}, core.Reply{To: req.From, Body: 1}}
		}
		return nil
	}))
	call(t, a, nil)
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(got, []string{"writer/g0 corrupt_chain gen 3"}) {
		t.Fatalf("alerts %q", got)
	}
	quiet := newRuntime(t, Config{})
	call(t, spawn(t, quiet, "x", machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			return []core.Effect{core.Alert{Code: core.AlertUncertain}, core.Reply{To: req.From}}
		}
		return nil
	})), nil)
}

func TestWhatAMachineTellsReachesOnTell(t *testing.T) {
	got := make(chan string, 1)
	m := machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			return []core.Effect{core.Tell{Body: "news"}, core.Reply{To: req.From}}
		}
		return nil
	})
	call(t, spawn(t, newRuntime(t, Config{OnTell: func(name string, body any) { got <- name + " " + body.(string) }}), "writer/g0", m), nil)
	if s := <-got; s != "writer/g0 news" {
		t.Fatal(s)
	}
	call(t, spawn(t, newRuntime(t, Config{}), "x", m), nil)
}

func TestStopEndsOneActorAndFreesItsName(t *testing.T) {
	r := newRuntime(t, Config{})
	a := spawn(t, r, "a", holder())
	b := spawn(t, r, "b", holder())
	waiting := make(chan error, 1)
	go func() {
		_, err := a.Call(context.Background(), sized(10))
		waiting <- err
	}()
	for r.Buffered() == 0 {
		time.Sleep(time.Millisecond)
	}
	r.Stop("a")
	if err := <-waiting; !errors.Is(err, ErrClosed) {
		t.Fatalf("waiter got %v", err)
	}
	if r.Buffered() != 0 {
		t.Fatalf("%d bytes still held by a stopped actor", r.Buffered())
	}
	if _, ok := r.Actor("a"); ok {
		t.Fatal("a stopped actor is still listed")
	}
	if _, err := a.Call(context.Background(), 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("call after stop: %v", err)
	}
	again := spawn(t, r, "a", machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			return []core.Effect{core.Reply{To: req.From, Body: "again"}}
		}
		return nil
	}))
	if got := call(t, again, nil); got != "again" {
		t.Fatalf("the new actor answered %v", got)
	}
	if _, ok := r.Actor("b"); !ok || b == nil {
		t.Fatal("stopping a touched b")
	}
	r.Stop("a")
	r.Stop("never spawned")
}

// asker passes each request on to another actor and replies with the answer.
type asker struct {
	ids     core.IDs
	waiting map[uint64]core.ClientRef
}

type question struct{ n, size int }

func (q question) Size() int { return q.size }

func (m *asker) Handle(ev core.Event, _ env.Env) []core.Effect {
	switch ev := ev.(type) {
	case core.Request:
		id := m.ids.Next()
		m.waiting[id] = ev.From
		return []core.Effect{core.Ask{ID: id, Body: ev.Body}}
	case core.Answer:
		to := m.waiting[ev.ID]
		delete(m.waiting, ev.ID)
		return []core.Effect{core.Reply{To: to, Body: ev.Body}}
	}
	return nil
}

func toOracle(body any) string {
	if _, ok := body.(question); ok {
		return "oracle"
	}
	return ""
}

// oracle doubles the questions it gets, eight at a time and last one first.
func oracle() machineFunc {
	var held []core.Request
	return func(ev core.Event, _ env.Env) []core.Effect {
		req, ok := ev.(core.Request)
		if !ok {
			return nil
		}
		if held = append(held, req); len(held) < 8 {
			return nil
		}
		var out []core.Effect
		for _, h := range slices.Backward(held) {
			out = append(out, core.Reply{To: h.From, Body: 2 * h.Body.(question).n})
		}
		held = nil
		return out
	}
}

func TestAnAnswerFindsWhoAsked(t *testing.T) {
	r := newRuntime(t, Config{Route: toOracle})
	spawn(t, r, "oracle", oracle())
	var wg sync.WaitGroup
	for i := range 4 {
		a := spawn(t, r, "asker"+string(rune('0'+i)), &asker{waiting: map[uint64]core.ClientRef{}})
		for j := range 200 {
			wg.Go(func() {
				n := 1000*i + j
				if got := call(t, a, question{n: n}); got != 2*n {
					t.Errorf("asked %d, heard %v", n, got)
				}
			})
		}
	}
	wg.Wait()
}

// What an actor asks about is already counted as part of what it was asked.
func TestAnAskNeedsNoRoomOfItsOwn(t *testing.T) {
	r := newRuntime(t, Config{Route: toOracle, MaxGroupBytes: 1000 + RequestOverhead, MaxAgentBytes: 1000 + RequestOverhead})
	holds := make(chan core.ClientRef, 1)
	o := spawn(t, r, "oracle", machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		switch ev := ev.(type) {
		case core.Request:
			holds <- ev.From
		case core.TimerFired:
			return []core.Effect{core.Reply{To: core.ClientRef(ev.ID), Body: "ok"}}
		}
		return nil
	}))
	a := spawn(t, r, "asker", &asker{waiting: map[uint64]core.ClientRef{}})
	done := make(chan any, 1)
	go func() { got, _ := a.Call(context.Background(), question{size: 1000}); done <- got }()
	ref := <-holds
	if got := r.Buffered(); got != 1000+RequestOverhead {
		t.Errorf("%d bytes held for one request", got)
	}
	_ = o.Send(core.TimerFired{ID: uint64(ref)})
	if got := <-done; got != "ok" || r.Buffered() != 0 {
		t.Errorf("heard %v, %d bytes held after it", got, r.Buffered())
	}
}

func TestAnAskEndsWithEitherActor(t *testing.T) {
	r := newRuntime(t, Config{Route: toOracle})
	a := spawn(t, r, "asker", &asker{waiting: map[uint64]core.ClientRef{}})
	silent := func(body any) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		if got, err := a.Call(ctx, body); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("heard %v, %v", got, err)
		}
	}
	silent("nobody takes this")
	silent(question{})
	release := make(chan struct{})
	spawn(t, r, "oracle", machineFunc(func(ev core.Event, _ env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			<-release
			return []core.Effect{core.Reply{To: req.From, Body: "late"}}
		}
		return nil
	}))
	silent(question{})
	r.Stop("asker")
	close(release)
	r.Stop("oracle")
	a = spawn(t, r, "asker", &asker{waiting: map[uint64]core.ClientRef{}})
	silent(question{})
	if r.Buffered() != 64 {
		t.Errorf("%d bytes held for the one request left", r.Buffered())
	}
}

func TestActorsReadOneClock(t *testing.T) {
	r := newRuntime(t, Config{})
	now := machineFunc(func(ev core.Event, e env.Env) []core.Effect {
		if req, ok := ev.(core.Request); ok {
			return []core.Effect{core.Reply{To: req.From, Body: e.Now()}}
		}
		return nil
	})
	a := spawn(t, r, "a", now)
	time.Sleep(50 * time.Millisecond)
	b := spawn(t, r, "b", now)
	first, second := call(t, a, nil).(time.Duration), call(t, b, nil).(time.Duration)
	if second < first || first < 50*time.Millisecond {
		t.Fatalf("a says %v, then b says %v", first, second)
	}
}
