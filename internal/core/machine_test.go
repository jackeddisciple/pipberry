package core

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
)

var (
	_ Event  = Start{}
	_ Event  = Request{}
	_ Event  = StoreResult{}
	_ Event  = TimerFired{}
	_ Event  = Answer{}
	_ Effect = StorePut{}
	_ Effect = StoreGet{}
	_ Effect = StoreList{}
	_ Effect = SetTimer{}
	_ Effect = Reply{}
	_ Effect = Ask{}
)

func TestEffectsMapToStoreRequestsFieldForField(t *testing.T) {
	sum := [32]byte{1, 2, 3}
	put := StorePut{ID: 7, Key: "cg/a/log/1.json", Body: []byte("x"), Cond: store.IfMatch("e1"), SHA256: sum}
	if diff := cmp.Diff(store.PutRequest{Key: put.Key, Body: put.Body, Cond: put.Cond, SHA256: sum}, put.Request(), cmp.AllowUnexported(store.Condition{})); diff != "" {
		t.Fatalf("put request (-want +got):\n%s", diff)
	}
	rng := &store.ByteRange{Off: 4, Len: 9}
	if got := (StoreGet{ID: 1, Key: "seg/x.seg", Range: rng}).Request(); got.Key != "seg/x.seg" || got.Range != rng {
		t.Fatalf("get request %+v", got)
	}
	if got := (StoreList{ID: 1, Prefix: "cg/a/log/", StartAfter: "cg/a/log/3", Max: 5}).Request(); got != (store.ListRequest{Prefix: "cg/a/log/", StartAfter: "cg/a/log/3", Max: 5}) {
		t.Fatalf("list request %+v", got)
	}
}

func TestZeroPutConditionIsIfAbsent(t *testing.T) {
	if !(StorePut{}).Request().Cond.IsIfAbsent() {
		t.Fatal("an unset condition must create, never overwrite")
	}
}

func TestResultForCopiesEveryDecisionField(t *testing.T) {
	r := store.Result{
		Outcome: store.OK, ETag: `"e"`, Body: []byte("b"), Size: 10, Truncated: true,
		Objects: []store.ObjectInfo{{Key: "a", Size: 4}, {Key: "b", Size: 6}}, Status: 200, Err: errors.New("detail"),
	}
	want := StoreResult{ID: 3, Outcome: store.OK, ETag: `"e"`, Body: []byte("b"), Size: 10, Keys: []string{"a", "b"}, Sizes: []int64{4, 6}, Truncated: true}
	if diff := cmp.Diff(want, ResultFor(3, r)); diff != "" {
		t.Fatalf("(-want +got):\n%s", diff)
	}
	if got := ResultFor(1, store.Result{Outcome: store.NotFound}); got.Keys != nil || got.Outcome != store.NotFound {
		t.Fatalf("not found: %+v", got)
	}
}

func TestIDsNeverRepeat(t *testing.T) {
	var ids IDs
	seen := map[uint64]bool{}
	for range 1000 {
		id := ids.Next()
		if id == 0 || seen[id] {
			t.Fatalf("id %d reused or zero", id)
		}
		seen[id] = true
	}
}

func TestCodesHaveStableNamesAndAnInvalidZero(t *testing.T) {
	if Code(0).Valid() || Code(0).String() != "invalid(0)" {
		t.Fatal("zero code must be invalid")
	}
	names := map[string]bool{}
	for c := OK; c <= OffsetConflict; c++ {
		if !c.Valid() || c.String() == "" || names[c.String()] {
			t.Fatalf("code %d: %q", c, c.String())
		}
		names[c.String()] = true
	}
	if Committed.String() != "COMMITTED" || NotOwner.String() != "NOT_OWNER" || UnknownResult.String() != "UNKNOWN_RESULT" {
		t.Fatal("wire names changed")
	}
	for c, want := range map[Code]bool{OK: true, Committed: true, Duplicate: true, NotOwner: false, UnknownResult: false, Unavailable: false} {
		if c.Succeeded() != want {
			t.Errorf("%v.Succeeded() = %v", c, !want)
		}
	}
}

func TestSortedKeysIsDeterministic(t *testing.T) {
	m := map[string]int{"c": 3, "a": 1, "b": 2, "aa": 4}
	for range 50 {
		if got := SortedKeys(m); !cmp.Equal(got, []string{"a", "aa", "b", "c"}) {
			t.Fatalf("got %v", got)
		}
	}
	type pair struct{ a, b int }
	pm := map[pair]bool{{2, 1}: true, {1, 9}: true, {1, 2}: true}
	got := SortedKeysFunc(pm, func(x, y pair) int {
		if x.a != y.a {
			return x.a - y.a
		}
		return x.b - y.b
	})
	if !cmp.Equal(got, []pair{{1, 2}, {1, 9}, {2, 1}}, cmp.AllowUnexported(pair{})) {
		t.Fatalf("got %v", got)
	}
}

// echo is the smallest useful machine: it answers each request after a timer.
type echo struct {
	ids     IDs
	waiting map[uint64]Request
}

func (e *echo) Handle(ev Event, _ env.Env) []Effect {
	switch ev := ev.(type) {
	case Request:
		id := e.ids.Next()
		e.waiting[id] = ev
		return []Effect{SetTimer{ID: id, After: time.Millisecond}}
	case TimerFired:
		req, ok := e.waiting[ev.ID]
		if !ok {
			return nil
		}
		delete(e.waiting, ev.ID)
		return []Effect{Reply{To: req.From, Body: req.Body}}
	default:
		return nil
	}
}

func TestMachineContractByHand(t *testing.T) {
	var m Machine = &echo{waiting: map[uint64]Request{}}
	e := env.NewManual(1)
	effects := m.Handle(Request{From: 9, Body: "hi"}, e)
	timer, ok := effects[0].(SetTimer)
	if len(effects) != 1 || !ok || timer.After != time.Millisecond {
		t.Fatalf("effects %#v", effects)
	}
	if got := m.Handle(TimerFired{ID: timer.ID + 100}, e); got != nil {
		t.Fatalf("a stale timer produced %#v", got)
	}
	got := m.Handle(TimerFired{ID: timer.ID}, e)
	if diff := cmp.Diff([]Effect{Reply{To: 9, Body: "hi"}}, got); diff != "" {
		t.Fatalf("(-want +got):\n%s", diff)
	}
	if again := m.Handle(TimerFired{ID: timer.ID}, e); again != nil {
		t.Fatal("a timer answered twice")
	}
}
