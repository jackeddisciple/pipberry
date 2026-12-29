package pipberry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func fill(t testing.TB, c *Client, n int) {
	t.Helper()
	p := c.Producer("orders", ProducerOptions{})
	for i := range n {
		p.SendTo(testCtx(t), 0, Record{Value: fmt.Appendf(nil, "v%d", i)})
	}
	if err := p.Close(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

func read(t testing.TB, c *Consumer, n int) {
	t.Helper()
	for i := range n {
		if !c.Next(testCtx(t)) {
			t.Fatalf("record %d of %d: %v", i, n, c.Err())
		}
	}
}

func on(g uint64) *uint64 { return &g }

func TestAGroupResumesWhereItCommitted(t *testing.T) {
	a := newAgent(t)
	c := dial(t, a.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	fill(t, c, 10)
	ctx := testCtx(t)
	first := c.Consumer("orders", 0, Group("billing", "m1"))
	if err := first.Commit(ctx); err != nil || first.Offset() != 0 {
		t.Fatalf("nothing read, nothing to commit: %v", err)
	}
	read(t, first, 4)
	if err := first.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	read(t, first, 2)
	if err := first.CommitWith(ctx, "after six"); err != nil {
		t.Fatal(err)
	}
	read(t, first, 1)

	got, ok, err := c.FetchOffset(ctx, "billing", "orders", 0)
	if err != nil || !ok || got.Offset != 6 || got.Generation != 2 || got.Member != "m1" || got.Metadata != "after six" || got.Agent != "agent-b" || got.Committed.IsZero() {
		t.Fatalf("%+v %v %v", got, ok, err)
	}
	next := c.Consumer("orders", 0, Group("billing", "m1"), FromEnd(), StopAtEnd())
	read(t, next, 1)
	if off := next.Record().Offset; off != 6 {
		t.Fatalf("resumed at %d, want 6", off)
	}
	// A group without an offset starts where the consumer says.
	other := c.Consumer("orders", 0, Group("search", "m1"), FromOffset(9))
	read(t, other, 1)
	if off := other.Record().Offset; off != 9 {
		t.Fatalf("a new group started at %d, want 9", off)
	}
	if _, ok, err := c.FetchOffset(ctx, "search", "orders", 0); ok || err != nil {
		t.Fatalf("search has an offset: %v %v", ok, err)
	}
	if err := c.Consumer("orders", 0).Commit(ctx); !errors.Is(err, ErrInvalid) {
		t.Fatalf("commit without a group: %v", err)
	}
}

func TestAStolenPartitionIsNoticedAtTheNextCommit(t *testing.T) {
	a := newAgent(t)
	c := dial(t, a.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	fill(t, c, 10)
	ctx := testCtx(t)
	one, two := c.Consumer("orders", 0, Group("billing", "m1")), c.Consumer("orders", 0, Group("billing", "m2"))
	read(t, one, 2)
	read(t, two, 5)
	if err := two.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	err := one.Commit(ctx)
	var conflict *OffsetConflictError
	if !errors.Is(err, ErrOffsetConflict) || !errors.As(err, &conflict) || conflict.Current.Member != "m2" || conflict.Current.Offset != 5 || !strings.Contains(err.Error(), "m2") {
		t.Fatalf("%v", err)
	}
	if got, _, _ := c.FetchOffset(ctx, "billing", "orders", 0); got.Member != "m2" || got.Generation != 1 {
		t.Fatalf("the refused commit changed %+v", got)
	}
	// Committing again says the partition is still ours.
	if err := one.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := two.Commit(ctx); err != nil {
		t.Fatalf("nothing new to commit: %v", err)
	}
	read(t, two, 1)
	if err := two.Commit(ctx); !errors.As(err, &conflict) || conflict.Current.Member != "m1" || conflict.Current.Offset != 2 {
		t.Fatalf("%v", err)
	}
}

func TestCommitOffsetWithoutAConsumer(t *testing.T) {
	a := newAgent(t)
	c := dial(t, a.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	fill(t, c, 10)
	ctx := testCtx(t)
	put := func(offset uint64, member string, base *uint64) (GroupOffset, error) {
		return c.CommitOffset(ctx, OffsetCommit{Group: "billing", Topic: "orders", Offset: offset, Member: member, On: base})
	}
	if got, err := put(3, "m1", on(0)); err != nil || got.Generation != 1 || got.Offset != 3 {
		t.Fatalf("%+v %v", got, err)
	}
	if got, err := put(4, "m2", on(0)); !errors.Is(err, ErrOffsetConflict) || got.Member != "m1" {
		t.Fatalf("%+v %v", got, err)
	}
	if got, err := put(1, "ops", nil); err != nil || got.Generation != 2 || got.Offset != 1 {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := put(11, "m1", nil); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("past the end: %v", err)
	}
	if _, err := put(1, "", nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("no member: %v", err)
	}
	if _, _, err := c.FetchOffset(ctx, "billing", "nope", 0); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("no topic: %v", err)
	}
}

// lossy fails some calls to one RPC after the agent served them, or before.
type lossy struct {
	h     http.Handler
	rpc   string
	calls atomic.Int32
	fail  func(n int32) (before, after bool)
	// healed ends the failures. Requests may still be on their way by then.
	healed atomic.Bool
}

func (l *lossy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.URL.Path, "/"+l.rpc) || l.healed.Load() {
		l.h.ServeHTTP(w, r)
		return
	}
	before, after := l.fail(l.calls.Add(1))
	if !before {
		if !after {
			l.h.ServeHTTP(w, r)
			return
		}
		l.h.ServeHTTP(discard{}, r)
	}
	panic(http.ErrAbortHandler)
}

type discard struct{}

func (discard) Header() http.Header         { return http.Header{} }
func (discard) Write(b []byte) (int, error) { return len(b), nil }
func (discard) WriteHeader(int)             {}

func TestLostOffsetRepliesNeitherRepeatNorUndoACommit(t *testing.T) {
	a := newAgent(t)
	l := &lossy{h: server.NewHandler(a.Agent, server.HTTPConfig{}), rpc: "CommitOffset"}
	c := dial(t, h2cServer(t, l).URL)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	fill(t, c, 10)
	ctx := testCtx(t)
	l.fail = func(n int32) (bool, bool) { return n%3 == 1, n%3 == 2 }
	cons := c.Consumer("orders", 0, Group("billing", "m1"))
	for i := range 5 {
		read(t, cons, 2)
		if err := cons.Commit(ctx); err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
	}
	got, _, err := c.FetchOffset(ctx, "billing", "orders", 0)
	if err != nil || got.Offset != 10 || got.Generation != 5 {
		t.Fatalf("%+v %v after 5 commits", got, err)
	}
	// Without a base, a lost reply is settled before anything is sent again.
	if got, err := c.CommitOffset(ctx, OffsetCommit{Group: "billing", Topic: "orders", Offset: 3, Member: "ops"}); err != nil || got.Generation != 6 {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestACommitInDoubtIsRecognizedAsOurs(t *testing.T) {
	a := newAgent(t)
	l := &lossy{h: server.NewHandler(a.Agent, server.HTTPConfig{}), rpc: "CommitOffset"}
	c := dial(t, h2cServer(t, l).URL)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	fill(t, c, 10)
	cons := c.Consumer("orders", 0, Group("billing", "m1"))
	read(t, cons, 2)
	short, cancel := context.WithTimeout(testCtx(t), 100*time.Millisecond)
	defer cancel()
	l.fail = func(int32) (bool, bool) { return false, true }
	if err := cons.Commit(short); !errors.Is(err, ErrUnknownResult) {
		t.Fatalf("%v", err)
	}
	l.healed.Store(true)
	read(t, cons, 3)
	if err := cons.Commit(testCtx(t)); err != nil {
		t.Fatalf("the commit in doubt was our own: %v", err)
	}
	if got, _, err := c.FetchOffset(testCtx(t), "billing", "orders", 0); err != nil || got.Offset != 5 || got.Generation != 2 {
		t.Fatalf("%+v %v", got, err)
	}
}

// An outage may outlast more than one commit. Whichever of them landed, it was
// this member and nobody else.
func TestSeveralCommitsInDoubtAreRecognizedAsOurs(t *testing.T) {
	a := newAgent(t)
	l := &lossy{h: server.NewHandler(a.Agent, server.HTTPConfig{}), rpc: "CommitOffset"}
	c := dial(t, h2cServer(t, l).URL)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	fill(t, c, 10)
	cons := c.Consumer("orders", 0, Group("billing", "m1"))
	l.fail = func(int32) (bool, bool) { return false, true }
	for range 2 {
		read(t, cons, 2)
		short, cancel := context.WithTimeout(testCtx(t), 100*time.Millisecond)
		if err := cons.Commit(short); !errors.Is(err, ErrUnknownResult) {
			t.Fatalf("%v", err)
		}
		cancel()
	}
	l.healed.Store(true)
	read(t, cons, 1)
	if err := cons.Commit(testCtx(t)); err != nil {
		t.Fatalf("the commits in doubt were our own: %v", err)
	}
	if got, _, err := c.FetchOffset(testCtx(t), "billing", "orders", 0); err != nil || got.Offset != 5 || got.Generation != 2 {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestOffsetsSurviveTheAgentThatWroteThem(t *testing.T) {
	s := memory.New(memory.Config{})
	a, b := startAgent(t, s, "agent-a"), startAgent(t, s, "agent-b")
	c := dial(t, a.url, WithEndpoints(b.url))
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	fill(t, c, 10)
	cons := c.Consumer("orders", 0, Group("billing", "m1"))
	read(t, cons, 4)
	if err := cons.Commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	a.srv.CloseClientConnections()
	a.srv.Close()
	a.Close()
	read(t, cons, 3)
	if err := cons.Commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if got, _, err := c.FetchOffset(testCtx(t), "billing", "orders", 0); err != nil || got.Offset != 7 || got.Generation != 2 || got.Agent != "agent-b" {
		t.Fatalf("%+v %v", got, err)
	}
	var keys []string
	for k := range s.Snapshot() {
		if strings.HasPrefix(k, "groups/") {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	if len(keys) != 2 || !strings.HasSuffix(keys[1], "00000000000000000002.json") {
		t.Fatalf("chain is %v", keys)
	}
}

func TestAnUnavailableStoreDoesNotLoseACommit(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	c := dial(t, a.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	fill(t, c, 3)
	cons := c.Consumer("orders", 0, Group("billing", "m1"))
	read(t, cons, 3)
	s.Inject(memory.Rule{Op: store.OpPut, Prefix: "groups/", Times: 4, Fault: memory.Fault{Reject: store.Throttled}})
	if err := cons.Commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

// A group that was away for longer than retention keeps records.
func TestAGroupThatFellBehindRetention(t *testing.T) {
	c := dial(t, newAgent(t).url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	ctx := testCtx(t)
	fill(t, c, 5)
	if _, err := c.CommitOffset(ctx, OffsetCommit{Group: "billing", Topic: "orders", Offset: 2, Member: "m1"}); err != nil {
		t.Fatal(err)
	}
	reading := c.Consumer("orders", 0, FromOffset(4), Fresh())
	read(t, reading, 1)
	fill(t, c, 1)
	newest := int64(1)
	if _, _, err := c.AlterTopic(ctx, "orders", TopicChange{RetentionBytes: &newest}); err != nil {
		t.Fatal(err)
	}
	for {
		info, err := c.DescribePartition(ctx, "orders", 0)
		if err != nil {
			t.Fatal(err)
		}
		if info.LogStart == 5 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	strict := c.Consumer("orders", 0, Group("billing", "m1"), Fresh(), OnTrimmed(FailTrimmed))
	if strict.Next(ctx) || !errors.Is(strict.Err(), ErrOffsetOutOfRange) {
		t.Fatalf("got %v, %v", strict.Record(), strict.Err())
	}
	late := c.Consumer("orders", 0, Group("billing", "m1"), Fresh())
	read(t, late, 1)
	if late.Record().Offset != 5 || late.Skipped() != 3 {
		t.Fatalf("resumed at %d having skipped %d", late.Record().Offset, late.Skipped())
	}
	if read(t, reading, 1); reading.Record().Offset != 5 || reading.Skipped() != 0 {
		t.Fatalf("a reader that kept up is at %d having skipped %d", reading.Record().Offset, reading.Skipped())
	}
}
