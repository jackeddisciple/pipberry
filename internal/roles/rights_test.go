package roles

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/deploy/policies"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// limited refuses what no says, the way a store does for a policy.
type limited struct {
	store.Store
	no   func(op store.Op, key string) bool
	sent *store.Counter
}

func (l limited) ask(op store.Op, key string, do func() store.Result) store.Result {
	l.sent.Add(op)
	if l.no(op, key) {
		return store.Result{Outcome: store.Fatal, Status: 403, Code: "AccessDenied"}
	}
	return do()
}

func (l limited) Put(ctx context.Context, r store.PutRequest) store.Result {
	return l.ask(store.OpPut, r.Key, func() store.Result { return l.Store.Put(ctx, r) })
}

func (l limited) Get(ctx context.Context, r store.GetRequest) store.Result {
	return l.ask(store.OpGet, r.Key, func() store.Result { return l.Store.Get(ctx, r) })
}

func (l limited) List(ctx context.Context, r store.ListRequest) store.Result {
	return l.ask(store.OpList, r.Prefix, func() store.Result { return l.Store.List(ctx, r) })
}

func (l limited) Delete(ctx context.Context, key string) store.Result {
	return l.ask(store.OpDelete, key, func() store.Result { return l.Store.Delete(ctx, key) })
}

func never(store.Op, string) bool  { return false }
func always(store.Op, string) bool { return true }

func check(t *testing.T, role string, bucket, cluster func(store.Op, string) bool) (held []string, sent store.Usage, left int) {
	t.Helper()
	var n store.Counter
	s := memory.New(memory.Config{})
	got, err := Check(t.Context(), role, "nobody", limited{s, bucket, &n}, limited{s, cluster, &n})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range got {
		if f.Held {
			held = append(held, f.Says)
		} else if !strings.Contains(f.Through, "nobody") && f.Through != "list outside the prefix" {
			t.Errorf("%s: %q got through", f.Says, f.Through)
		}
	}
	return held, n.Usage(), len(store.ListAll(t.Context(), s, store.ListRequest{}).Keys())
}

func TestWhatGetsThroughIsFoundAndDoesNothing(t *testing.T) {
	allButTheList := func(op store.Op, _ string) bool { return op != store.OpList }
	for _, role := range slices.Sorted(maps.Keys(rules)) {
		held, sent, left := check(t, role, never, never)
		if len(held) != 0 || left != 0 || sent != Requests(role) {
			t.Errorf("%s with the run of the bucket: held to %q, %d objects left, %v sent and %v announced", role, held, left, sent, Requests(role))
		}
		if held, _, _ := check(t, role, always, allButTheList); len(held) != len(rules[role]) {
			t.Errorf("%s who may do nothing is held only to %q", role, held)
		}
	}
}

func TestEachRuleStandsOnItsOwn(t *testing.T) {
	deletes := func(op store.Op, _ string) bool { return op == store.OpDelete }
	writes := func(op store.Op, _ string) bool { return op == store.OpPut }
	butLists := func(op store.Op, _ string) bool { return op != store.OpList }
	noSegments := func(op store.Op, key string) bool { return op == store.OpDelete && strings.HasPrefix(key, "seg/") }
	for _, tc := range []struct {
		role            string
		bucket, cluster func(store.Op, string) bool
		want            []string
	}{
		{policies.Agent, always, deletes, []string{"deletes nothing", "touches nothing outside its prefix", "lists nothing outside its prefix"}},
		{policies.Agent, never, writes, []string{"overwrites nothing but hints and heartbeats"}},
		{policies.Agent, deletes, noSegments, nil},
		{policies.Collector, butLists, writes, []string{"writes nothing", "touches nothing outside its prefix"}},
		{policies.Collector, never, deletes, []string{"deletes only segments, commit records and checkpoints"}},
		{policies.Verifier, never, deletes, nil},
	} {
		if held, _, _ := check(t, tc.role, tc.bucket, tc.cluster); !slices.Equal(held, tc.want) {
			t.Errorf("%s: held to %q, not %q", tc.role, held, tc.want)
		}
	}
}

func TestWithoutAPrefixThereIsNoOutside(t *testing.T) {
	s := memory.New(memory.Config{})
	got, err := Check(t.Context(), policies.Verifier, "nobody", nil, s)
	if err != nil || len(got) != 1 || got[0].Says != "only reads" {
		t.Errorf("%+v %v", got, err)
	}
}

func TestWhatNobodyKnowsIsAnError(t *testing.T) {
	s := memory.New(memory.Config{})
	s.Inject(memory.Rule{Op: store.OpDelete, Fault: memory.Fault{Reject: store.Transient}})
	if got, err := Check(t.Context(), policies.Agent, "nobody", s, s); err == nil {
		t.Errorf("%+v", got)
	}
	// Everything is forbidden to a key that does not exist, too.
	s = memory.New(memory.Config{})
	stranger := limited{s, always, new(store.Counter)}
	if got, err := Check(t.Context(), policies.Verifier, "nobody", stranger, stranger); err == nil {
		t.Errorf("%+v", got)
	}
	// And to one that has just run out.
	if got, err := Check(t.Context(), policies.Verifier, "nobody", s, expired{s}); err == nil {
		t.Errorf("%+v", got)
	}
}

type expired struct{ store.Store }

func (expired) Put(context.Context, store.PutRequest) store.Result {
	return store.Result{Outcome: store.Fatal, Status: 403, Code: "ExpiredRequest"}
}
