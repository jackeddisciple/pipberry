package topics

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

type world struct {
	t *testing.T
	d *coretest.Driver
	s *memory.Store
}

func newWorld(t *testing.T) *world {
	clock := env.NewManual(1)
	s := memory.New(memory.Config{Clock: clock})
	return &world{t: t, d: coretest.New(s, clock, 7), s: s}
}

func (w *world) add(node, cluster string) { w.addStrided(node, cluster, 0) }

func (w *world) addStrided(node, cluster string, stride format.Stride) {
	w.t.Helper()
	c, err := New(Config{Cluster: cluster, Agent: "agent-" + node, ListPage: 2, PruneStride: stride})
	if err != nil {
		w.t.Fatal(err)
	}
	w.d.Add(node, c, uint64(len(node)))
	w.d.Start(node)
}

func (w *world) call(node string, body any) Result {
	w.t.Helper()
	ref := w.d.Call(node, body)
	w.d.RunUntilIdle(5 * time.Minute)
	r, ok := w.d.Reply(ref)
	if !ok {
		w.t.Fatalf("%T got no reply", body)
	}
	return r.(Result)
}

func (w *world) want(node string, body any, o Outcome) Result {
	w.t.Helper()
	r := w.call(node, body)
	if r.Outcome != o {
		w.t.Fatalf("%+v answered %v (%s), want %v", body, r.Outcome, r.Reason, o)
	}
	return r
}

func (w *world) stored(key string) []byte {
	w.t.Helper()
	return w.s.Snapshot()[key]
}

func (w *world) plant(key string, body []byte) {
	w.t.Helper()
	if r := w.s.Put(w.t.Context(), store.PutRequest{Key: key, Body: body, Cond: store.IfAbsent()}); r.Outcome != store.OK {
		w.t.Fatalf("plant %s: %v", key, r)
	}
}

func (w *world) puts(key string) int {
	n := 0
	for _, e := range w.d.Log() {
		for _, eff := range e.Effects {
			if p, ok := eff.(core.StorePut); ok && p.Key == key {
				n++
			}
		}
	}
	return n
}

func u32(v uint32) *uint32 { return &v }
func i64(v int64) *int64   { return &v }

var orders = Create{Name: "orders", Partitions: 4}

func TestStartTiesThePrefixToTheCluster(t *testing.T) {
	w := newWorld(t)
	w.add("a", "cluster-a")
	w.want("a", Ready{}, OK)
	info, err := format.DecodeClusterInfo(w.stored(format.ClusterKey()))
	if err != nil || info.Cluster != "cluster-a" {
		t.Fatalf("cluster.json %+v %v", info, err)
	}
	w.add("b", "cluster-a")
	w.want("b", Ready{}, OK)
	w.add("c", "cluster-b")
	r := w.want("c", Ready{}, Unavailable)
	if !strings.Contains(r.Reason, "belongs to cluster cluster-a") {
		t.Fatalf("reason %q", r.Reason)
	}
	w.want("c", Describe{Name: "orders"}, Unavailable)
}

// Whoever creates the cluster decides for good whether its chains may be
// pruned, whatever later agents are configured with.
func TestEveryAgentHearsTheClustersStride(t *testing.T) {
	for _, first := range []format.Stride{0, 64} {
		w := newWorld(t)
		w.s.Inject(memory.Rule{Key: format.ClusterKey(), Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}})
		w.addStrided("a", "c1", first)
		w.addStrided("b", "c1", 64-first)
		for range 2 {
			for _, node := range []string{"a", "b"} {
				if r := w.want(node, Ready{}, OK); r.Stride != first {
					t.Fatalf("%s heard stride %d, want %d", node, r.Stride, first)
				}
			}
		}
	}
}

func TestRequestsWaitForTheClusterRecord(t *testing.T) {
	w := newWorld(t)
	w.s.Inject(memory.Rule{Key: format.ClusterKey(), Times: 3, Fault: memory.Fault{Reject: store.Transient}})
	w.add("a", "c1")
	ref := w.d.Call("a", Describe{Name: "orders"})
	if _, ok := w.d.Reply(ref); ok {
		t.Fatal("answered before cluster.json was settled")
	}
	w.d.RunUntilIdle(time.Minute)
	if r, _ := w.d.Reply(ref); r.(Result).Outcome != NotFound {
		t.Fatalf("got %+v", r)
	}
}

func TestCreateWritesRevisionOneAndIsIdempotent(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	r := w.want("a", orders, OK)
	if !r.Changed || r.Topic.Rev != 1 || r.Topic.Partitions != 4 || r.Topic.CGSize != 1 || r.Topic.MaxRecordBytes != DefaultMaxRecordBytes {
		t.Fatalf("created %+v", r)
	}
	if r.Topic.Producers.Window != 5 || r.Topic.Producers.ExpiryMs != 7*24*3600*1000 || r.Topic.Agent != "agent-a" {
		t.Fatalf("recorded %+v", r.Topic)
	}
	raw := w.stored(format.TopicRevisionKey("orders", 1))
	if got, err := format.DecodeTopicRevision(raw); err != nil || got.TopicID != r.Topic.TopicID {
		t.Fatalf("stored %s: %v", raw, err)
	}
	if again := w.want("a", orders, OK); again.Changed || again.Topic.TopicID != r.Topic.TopicID {
		t.Fatalf("second create %+v", again)
	}
	w.want("a", Create{Name: "orders", Partitions: 8}, Exists)
	if d := w.want("a", Describe{Name: "orders"}, OK); d.Topic.TopicID != r.Topic.TopicID {
		t.Fatalf("describe %+v", d.Topic)
	}
	w.add("b", "c1")
	if d := w.want("b", Describe{Name: "orders"}, OK); d.Topic.TopicID != r.Topic.TopicID {
		t.Fatalf("a second catalog sees %+v", d.Topic)
	}
}

func TestCreateRejectsBadRequestsWithoutWriting(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	w.want("a", Ready{}, OK)
	for _, c := range []Create{
		{Name: "", Partitions: 1},
		{Name: "a/b", Partitions: 1},
		{Name: strings.Repeat("t", format.MaxTopicLen+1), Partitions: 1},
		{Name: "orders"},
		{Name: "orders", Partitions: format.MaxPartitions + 1},
		{Name: "orders", Partitions: 1, CGSize: 2},
		{Name: "orders", Partitions: 6, CGSize: 4},
		{Name: "orders", Partitions: 4, CGSize: 8},
		{Name: "orders", Partitions: 1, RetentionMs: -1},
		{Name: "orders", Partitions: 1, MaxRecordBytes: format.MaxRecordLimit + 1},
	} {
		w.want("a", c, Invalid)
	}
	w.want("a", "not a request", Invalid)
	if n := len(w.s.Snapshot()); n != 1 {
		t.Fatalf("%d objects stored, want only cluster.json", n)
	}
}

func TestLostCreateReplyIsReadBack(t *testing.T) {
	w := newWorld(t)
	w.d.Record = true
	key := format.TopicRevisionKey("orders", 1)
	w.s.Inject(memory.Rule{Op: store.OpPut, Key: key, Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}})
	w.add("a", "c1")
	r := w.want("a", orders, OK)
	if !r.Changed {
		t.Fatal("our own landed create was not recognized")
	}
	if w.puts(key) != 2 {
		t.Fatalf("%d creates of rev 1, want the original and one identical retry", w.puts(key))
	}
	var bodies [][]byte
	for _, e := range w.d.Log() {
		for _, eff := range e.Effects {
			if p, ok := eff.(core.StorePut); ok && p.Key == key {
				bodies = append(bodies, p.Body)
			}
		}
	}
	if !bytes.Equal(bodies[0], bodies[1]) {
		t.Fatal("the retry changed the bytes")
	}
}

func TestCreateRaceIsSettledByTheStoredRevision(t *testing.T) {
	for _, tc := range []struct {
		name    string
		theirs  Create
		want    Outcome
		changed bool
	}{
		{"identical settings", orders, OK, false},
		{"other settings", Create{Name: "orders", Partitions: 2}, Exists, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t)
			w.add("a", "c1")
			w.add("b", "c1")
			w.want("a", Ready{}, OK)
			w.want("b", Ready{}, OK)
			// a's probe runs before b's create lands, so a builds its own rev 1.
			key := format.TopicRevisionKey("orders", 1)
			w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
				if g, ok := eff.(core.StoreGet); ok && node == "a" && g.Key == key {
					w.d.Intercept = nil
					w.want("b", tc.theirs, OK)
					return store.Result{Outcome: store.NotFound}, true
				}
				return store.Result{}, false
			}
			r := w.want("a", orders, tc.want)
			if r.Changed != tc.changed || r.Topic.Agent != "agent-b" {
				t.Fatalf("got %+v", r)
			}
		})
	}
}

func TestAlterAppendsLinkedRevisions(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	first := w.want("a", orders, OK).Topic
	grown := w.want("a", Alter{Name: "orders", Partitions: u32(8)}, OK)
	if !grown.Changed || grown.Topic.Rev != 2 || grown.Topic.Partitions != 8 || grown.Topic.TopicID != first.TopicID {
		t.Fatalf("alter %+v", grown.Topic)
	}
	if grown.Topic.Prev.SHA256 != format.SumSHA256(w.stored(format.TopicRevisionKey("orders", 1))) {
		t.Fatal("rev 2 does not link to rev 1")
	}
	ret := w.want("a", Alter{Name: "orders", RetentionMs: i64(3600_000), RetentionBytes: i64(1 << 30)}, OK)
	if ret.Topic.Rev != 3 || ret.Topic.Partitions != 8 || ret.Topic.RetentionMs != 3600_000 {
		t.Fatalf("alter %+v", ret.Topic)
	}
	if same := w.want("a", Alter{Name: "orders", Partitions: u32(8)}, OK); same.Changed || same.Topic.Rev != 3 {
		t.Fatalf("a no-op alter wrote %+v", same)
	}
	w.want("a", Alter{Name: "orders", Partitions: u32(2)}, Invalid)
	w.want("a", Alter{Name: "orders", MaxRecordBytes: u32(0)}, Invalid)
	w.want("a", Alter{Name: "orders", RetentionMs: i64(-5)}, Invalid)
	w.want("a", Alter{Name: "nope", Partitions: u32(2)}, NotFound)
	w.add("b", "c1")
	if d := w.want("b", Describe{Name: "orders"}, OK); d.Topic.Rev != 3 {
		t.Fatalf("fresh catalog sees rev %d", d.Topic.Rev)
	}
}

// A group gets all of its partitions when it is created: its genesis lists
// them for good.
func TestATopicOnlyHasWholeGroups(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	r := w.want("a", Create{Name: "orders", Partitions: 8, CGSize: 4}, OK)
	if r.Topic.CGSize != 4 || r.Topic.Group(3) != "orders.g0" || r.Topic.Group(4) != "orders.g1" {
		t.Fatalf("%+v", r.Topic)
	}
	if r := w.want("a", Alter{Name: "orders", Partitions: u32(10)}, Invalid); !strings.Contains(r.Reason, "multiple of cg_size, 4") {
		t.Fatal(r.Reason)
	}
	if r := w.want("a", Alter{Name: "orders", Partitions: u32(12)}, OK); r.Topic.Partitions != 12 || r.Topic.CGSize != 4 {
		t.Fatalf("%+v", r.Topic)
	}
	if r := w.want("a", Create{Name: "orders", Partitions: 12, CGSize: 2}, Exists); r.Topic.CGSize != 4 {
		t.Fatalf("%+v", r.Topic)
	}
}

func TestConcurrentAltersCannotBothWin(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	w.add("b", "c1")
	w.want("a", orders, OK)
	w.want("b", Describe{Name: "orders"}, OK)
	w.want("a", Alter{Name: "orders", Partitions: u32(6)}, OK)
	// b misses a's revision on its probe and builds the same slot.
	key := format.TopicRevisionKey("orders", 2)
	w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if g, ok := eff.(core.StoreGet); ok && node == "b" && g.Key == key {
			w.d.Intercept = nil
			return store.Result{Outcome: store.NotFound}, true
		}
		return store.Result{}, false
	}
	r := w.want("b", Alter{Name: "orders", Partitions: u32(10)}, Conflict)
	if r.Topic.Rev != 2 || r.Topic.Partitions != 6 {
		t.Fatalf("conflict shows %+v", r.Topic)
	}
	if again := w.want("b", Alter{Name: "orders", Partitions: u32(10)}, OK); again.Topic.Rev != 3 {
		t.Fatalf("retry wrote rev %d", again.Topic.Rev)
	}
}

// An alter retried after an unknown answer may race its own earlier attempt,
// still in flight when the retry probed. The revision that won already holds
// the change, so the retry is settled, as a repeated create is.
func TestAnAlterWhoseChangeAlreadyWonIsSettled(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	w.add("b", "c1")
	w.want("a", orders, OK)
	w.want("b", Describe{Name: "orders"}, OK)
	w.want("a", Alter{Name: "orders", Partitions: u32(6), RetentionMs: i64(60_000)}, OK)
	key := format.TopicRevisionKey("orders", 2)
	w.d.Intercept = func(node string, eff core.Effect) (store.Result, bool) {
		if g, ok := eff.(core.StoreGet); ok && node == "b" && g.Key == key {
			w.d.Intercept = nil
			return store.Result{Outcome: store.NotFound}, true
		}
		return store.Result{}, false
	}
	r := w.want("b", Alter{Name: "orders", Partitions: u32(6)}, OK)
	if r.Changed || r.Topic.Rev != 2 || r.Topic.Partitions != 6 {
		t.Fatalf("settled %+v", r)
	}
	if w.puts(format.TopicRevisionKey("orders", 3)) != 0 {
		t.Fatal("a settled alter wrote another revision")
	}
}

// An alter based on a revision targets the slot after it: a copy of an
// alter delivered after newer ones have landed must not roll them back.
func TestAnAlterBasedOnAnOldRevisionCannotRollTheTopicBack(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	w.add("b", "c1")
	w.want("a", orders, OK)
	first := Alter{Name: "orders", RetentionMs: i64(60_000), IfRev: 1}
	if r := w.want("a", first, OK); r.Topic.Rev != 2 || !r.Changed {
		t.Fatalf("first %+v", r)
	}
	if r := w.want("a", Alter{Name: "orders", RetentionMs: i64(90_000), IfRev: 2}, OK); r.Topic.Rev != 3 {
		t.Fatalf("second %+v", r.Topic)
	}
	r := w.want("b", first, OK)
	if r.Changed || r.Topic.Rev != 3 || r.Topic.RetentionMs != 90_000 {
		t.Fatalf("the late copy settled as %+v changed %v", r.Topic, r.Changed)
	}
	if w.puts(format.TopicRevisionKey("orders", 4)) != 0 {
		t.Fatal("the late copy wrote a revision")
	}
	if r := w.want("b", Alter{Name: "orders", RetentionMs: i64(30_000), IfRev: 1}, Conflict); r.Topic.Rev != 3 {
		t.Fatalf("a different change on an old base: %+v", r.Topic)
	}
	if r := w.want("b", Alter{Name: "orders", RetentionMs: i64(30_000), IfRev: 9}, Conflict); r.Topic.Rev != 3 {
		t.Fatalf("a base from the future: %+v", r.Topic)
	}
	if r := w.want("b", Alter{Name: "orders", RetentionMs: i64(30_000), IfRev: 3}, OK); r.Topic.Rev != 4 || r.Topic.RetentionMs != 30_000 {
		t.Fatalf("on the head: %+v", r.Topic)
	}
}

func TestBrokenRevisionsStopTheTopic(t *testing.T) {
	cases := map[string]func(r *format.TopicRevision){
		"wrong prev hash":   func(r *format.TopicRevision) { r.Prev.SHA256 = format.SumSHA256([]byte("x")) },
		"shrinks":           func(r *format.TopicRevision) { r.Partitions = 2 },
		"new topic id":      func(r *format.TopicRevision) { r.TopicID = "01JC2Q7Z5T9V4M3K8R6W2X1Y0B" },
		"new cg size":       func(r *format.TopicRevision) { r.CGSize = 2 },
		"new producer rule": func(r *format.TopicRevision) { r.Producers.Window = 9 },
		"other cluster":     func(r *format.TopicRevision) { r.Cluster = "c9" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.add("a", "c1")
			first := w.want("a", orders, OK).Topic
			next := *first
			next.Rev, next.Prev = 2, &format.RevLink{Rev: 1, SHA256: format.SumSHA256(w.stored(format.TopicRevisionKey("orders", 1)))}
			mutate(&next)
			raw, err := format.EncodeTopicRevision(&next)
			if err != nil {
				t.Fatal(err)
			}
			w.plant(format.TopicRevisionKey("orders", 2), raw)
			w.add("b", "c1")
			r := w.want("b", Describe{Name: "orders"}, Unavailable)
			if !strings.Contains(r.Reason, "revision 2") {
				t.Fatalf("reason %q", r.Reason)
			}
			w.want("b", Alter{Name: "orders", Partitions: u32(9)}, Unavailable)
			if l := w.want("b", List{}, OK); len(l.Topics) != 0 || len(l.Skipped) != 1 {
				t.Fatalf("list %+v", l)
			}
		})
	}
	t.Run("garbage", func(t *testing.T) {
		w := newWorld(t)
		w.add("a", "c1")
		w.plant(format.TopicRevisionKey("orders", 1), []byte("{not json"))
		w.want("a", Describe{Name: "orders"}, Unavailable)
		w.want("a", orders, Unavailable)
	})
}

func TestListFindsEveryTopicAcrossPages(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	for _, n := range []string{"payments", "orders", "audit"} {
		w.want("a", Create{Name: n, Partitions: 1}, OK)
	}
	w.want("a", Alter{Name: "orders", Partitions: u32(3)}, OK)
	w.plant("topics/stray", []byte("x"))
	w.plant(format.TopicRevisionKey("ghost", 2), []byte("x"))
	w.add("b", "c1")
	l := w.want("b", List{}, OK)
	var names []string
	for _, r := range l.Topics {
		names = append(names, r.Topic)
	}
	if strings.Join(names, ",") != "audit,orders,payments" || l.Topics[1].Rev != 2 || len(l.Skipped) != 0 {
		t.Fatalf("list %v %+v", names, l)
	}
}

func TestAmbiguousCreatePastTheDeadlineIsUnknownThenSettles(t *testing.T) {
	w := newWorld(t)
	key := format.TopicRevisionKey("orders", 1)
	w.s.Inject(memory.Rule{Op: store.OpPut, Key: key, Fault: memory.Fault{Mask: store.Ambiguous}})
	w.add("a", "c1")
	r := w.want("a", orders, Unknown)
	if !strings.Contains(r.Reason, "ask again") {
		t.Fatalf("reason %q", r.Reason)
	}
	w.s.ClearFaults()
	if again := w.want("a", orders, OK); again.Changed {
		t.Fatalf("settled create %+v", again)
	}
}

func TestRefusedCreateIsUnavailable(t *testing.T) {
	w := newWorld(t)
	w.s.Inject(memory.Rule{Op: store.OpPut, Prefix: "topics/", Fault: memory.Fault{Reject: store.Fatal}})
	w.add("a", "c1")
	w.want("a", orders, Unavailable)
	if w.stored(format.TopicRevisionKey("orders", 1)) != nil {
		t.Fatal("a refused create stored something")
	}
}

func TestStoreOutageAnswersUnavailable(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	w.want("a", Ready{}, OK)
	w.s.Inject(memory.Rule{Op: store.OpGet, Fault: memory.Fault{Reject: store.Transient}})
	w.want("a", Describe{Name: "orders"}, Unavailable)
	w.s.Inject(memory.Rule{Op: store.OpList, Fault: memory.Fault{Reject: store.Throttled}})
	w.want("a", List{}, Unavailable)
}

func TestRequestsAreServedInArrivalOrder(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	refs := []core.ClientRef{
		w.d.Call("a", Describe{Name: "orders"}),
		w.d.Call("a", orders),
		w.d.Call("a", Describe{Name: "orders"}),
		w.d.Call("a", Alter{Name: "orders", Partitions: u32(5)}),
	}
	w.d.Shuffle = true
	w.d.RunUntilIdle(time.Minute)
	want := []Outcome{NotFound, OK, OK, OK}
	for i, ref := range refs {
		r, ok := w.d.Reply(ref)
		if !ok || r.(Result).Outcome != want[i] {
			t.Fatalf("request %d: %+v", i, r)
		}
	}
	if r, _ := w.d.Reply(refs[3]); r.(Result).Topic.Rev != 2 {
		t.Fatal("alter did not follow the create")
	}
}

// Revisions are immutable, so a known topic costs one probe of the next one.
func TestKnownTopicCostsOneProbe(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	w.want("a", orders, OK)
	w.d.Record = true
	w.want("a", Describe{Name: "orders"}, OK)
	var gets []string
	for _, e := range w.d.Log() {
		for _, eff := range e.Effects {
			if g, ok := eff.(core.StoreGet); ok {
				gets = append(gets, g.Key)
			}
		}
	}
	if len(gets) != 1 || gets[0] != format.TopicRevisionKey("orders", 2) {
		t.Fatalf("describe read %v", gets)
	}
}

// Requests for one topic wait for each other, not for those of another.
func TestATroubledTopicDoesNotHoldUpTheOthers(t *testing.T) {
	w := newWorld(t)
	w.add("a", "c1")
	w.want("a", orders, OK)
	w.want("a", Create{Name: "users", Partitions: 1}, OK)
	w.add("b", "c1")
	w.want("b", Ready{}, OK)
	w.s.Inject(memory.Rule{Prefix: "topics/orders/", Fault: memory.Fault{Reject: store.Transient}})
	stuck := []core.ClientRef{w.d.Call("b", Describe{Name: "orders"}), w.d.Call("b", Alter{Name: "orders", Partitions: u32(9)})}
	w.d.Settle()
	for i, body := range []any{Describe{Name: "users"}, Create{Name: "carts", Partitions: 1}, Alter{Name: "users", Partitions: u32(3)}, Describe{Name: "users"}} {
		ref := w.d.Call("b", body)
		w.d.Settle()
		if r, ok := w.d.Reply(ref); !ok || r.(Result).Outcome != OK {
			t.Fatalf("request %d, %T, waits for another topic: %+v", i, body, r)
		}
	}
	for _, ref := range stuck {
		if _, ok := w.d.Reply(ref); ok {
			t.Fatal("answered for a topic nobody can read")
		}
	}
	w.d.RunUntilIdle(5 * time.Minute)
	for _, ref := range stuck {
		if r, _ := w.d.Reply(ref); r.(Result).Outcome != Unavailable {
			t.Fatalf("%+v", r)
		}
	}
}

// A listing reads every topic while they change under it, on this agent and
// on another.
func TestAListingBesideChangesBreaksNothing(t *testing.T) {
	for seed := range uint64(200) {
		w := newWorld(t)
		w.d = coretest.New(w.s, w.d.Clock(), seed)
		w.d.Shuffle = true
		w.add("a", "c1")
		w.add("bb", "c1")
		w.want("a", orders, OK)
		w.want("a", Create{Name: "users", Partitions: 1}, OK)
		var refs []core.ClientRef
		for i := range uint32(6) {
			for _, n := range []string{"a", "bb"} {
				refs = append(refs, w.d.Call(n, List{}), w.d.Call(n, Alter{Name: "orders", Partitions: u32(5 + i)}), w.d.Call(n, Describe{Name: "orders"}), w.d.Call(n, Alter{Name: "users", RetentionMs: i64(int64(i))}))
			}
		}
		w.d.RunUntilIdle(5 * time.Minute)
		for i, ref := range refs {
			r, ok := w.d.Reply(ref)
			if !ok {
				t.Fatalf("seed %d: request %d has no answer", seed, i)
			}
			switch res := r.(Result); res.Outcome {
			case OK, Conflict, Invalid:
				if len(res.Skipped) > 0 {
					t.Fatalf("seed %d: request %d skipped %v", seed, i, res.Skipped)
				}
			default:
				t.Fatalf("seed %d: request %d answered %+v", seed, i, res)
			}
		}
		for _, n := range []string{"a", "bb"} {
			if r := w.want(n, Describe{Name: "orders"}, OK); r.Topic.Partitions != 10 {
				t.Fatalf("seed %d: %s ends at %+v", seed, n, r.Topic)
			}
		}
	}
}

// hand runs a catalog against the store at once, except for the first PUT
// after hold, whose answer it keeps.
type hand struct {
	c       *Catalog
	s       *memory.Store
	env     env.Env
	refs    core.ClientRef
	hold    bool
	held    core.StoreResult
	gets    int
	replies map[core.ClientRef]Result
}

func (h *hand) send(ev core.Event) {
	for _, eff := range h.c.Handle(ev, h.env) {
		switch e := eff.(type) {
		case core.StorePut:
			r := core.ResultFor(e.ID, h.s.Put(context.Background(), e.Request()))
			if h.hold {
				h.hold, h.held = false, r
				continue
			}
			h.send(r)
		case core.StoreGet:
			h.gets++
			h.send(core.ResultFor(e.ID, h.s.Get(context.Background(), e.Request())))
		case core.StoreList:
			h.send(core.ResultFor(e.ID, h.s.List(context.Background(), e.Request())))
		case core.Reply:
			h.replies[e.To] = e.Body.(Result)
		}
	}
}

func (h *hand) call(body any) Result {
	h.refs++
	h.send(core.Request{From: h.refs, Body: body})
	return h.replies[h.refs]
}

// The answer to a create may come long after it landed. A listing that has
// read past it by then keeps what it knows.
func TestALateAnswerDoesNotTakeTheCacheBack(t *testing.T) {
	s := memory.New(memory.Config{})
	var hands [2]*hand
	for i := range hands {
		c, err := New(Config{Cluster: "c1", Agent: "agent-a"})
		if err != nil {
			t.Fatal(err)
		}
		hands[i] = &hand{c: c, s: s, env: env.NewSystem(), replies: map[core.ClientRef]Result{}}
		hands[i].send(core.Start{})
	}
	a, b := hands[0], hands[1]
	a.call(orders)
	a.hold = true
	a.call(Alter{Name: "orders", Partitions: u32(5)})
	alter := a.refs
	for _, n := range []uint32{6, 7} {
		if r := b.call(Alter{Name: "orders", Partitions: u32(n)}); r.Outcome != OK {
			t.Fatalf("%+v", r)
		}
	}
	if r := a.call(List{}); r.Outcome != OK || r.Topics[0].Rev != 4 {
		t.Fatalf("%+v", r)
	}
	a.send(a.held)
	if r := a.replies[alter]; r.Outcome != OK || r.Topic.Rev != 2 {
		t.Fatalf("%+v", r)
	}
	a.gets = 0
	if r := a.call(Describe{Name: "orders"}); r.Outcome != OK || r.Topic.Rev != 4 || a.gets != 1 {
		t.Fatalf("%+v after %d GETs", r.Topic, a.gets)
	}
}
