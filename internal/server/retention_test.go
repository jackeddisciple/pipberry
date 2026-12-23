package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func retaining(every time.Duration) func(*AgentConfig) {
	return func(c *AgentConfig) { c.RetentionInterval = every }
}

func trimsIn(t testing.TB, s store.Store, cg string) (trims int) {
	t.Helper()
	for gen := uint64(1); ; gen++ {
		r := s.Get(testCtx(t), store.GetRequest{Key: format.LogKey(cg, gen)})
		if r.Outcome != store.OK {
			return trims
		}
		c, err := format.DecodeCommit(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		if c.Kind == format.KindTrim {
			trims++
		}
	}
}

func fill(t testing.TB, a *Agent, topic string, from, n int) {
	t.Helper()
	for i := range n {
		mustProduce(t, a, writer.Produce{Topic: topic, Producer: producerA, Seq: uint64(from + i), Records: recs("k", 2)}, core.Committed)
	}
}

func TestTheOwnerTrimsWhatRetentionLetsGo(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startTuned(t, s, retaining(20*time.Millisecond))
	ctx := testCtx(t)
	for _, c := range []topics.Create{{Name: "aged", Partitions: 2, RetentionMs: 150}, {Name: "sized", Partitions: 1, RetentionBytes: 1}, {Name: "kept", Partitions: 1}} {
		if res, err := a.CreateTopic(ctx, c); err != nil || res.Outcome != topics.OK {
			t.Fatalf("create: %+v %v", res, err)
		}
	}
	for _, name := range []string{"aged", "sized", "kept"} {
		fill(t, a, name, 0, 3)
	}
	start := func(topic string, p uint32) uint64 {
		info, refusal, err := a.DescribePartition(ctx, topic, p)
		if err != nil || refusal != nil {
			t.Fatal(refusal, err)
		}
		return info.LogStart
	}
	eventually(t, "both logs are trimmed", func() bool { return start("aged", 0) == 6 && start("sized", 0) == 4 })
	time.Sleep(100 * time.Millisecond)
	if start("kept", 0) != 0 || start("aged", 1) != 0 || trimsIn(t, s, format.GroupID("kept", 0, 1)) != 0 {
		t.Fatal("trimmed a log that nothing asks to")
	}
	// It goes on where it was, and stops once there is nothing to do.
	fill(t, a, "sized", 3, 1)
	eventually(t, "the next batch pushes the last one out", func() bool { return start("sized", 0) == 6 })
	n := trimsIn(t, s, format.GroupID("sized", 0, 1))
	time.Sleep(100 * time.Millisecond)
	if again := trimsIn(t, s, format.GroupID("sized", 0, 1)); again != n {
		t.Fatalf("%d trims became %d with nothing to trim", n, again)
	}
	res, err := a.Fetch(ctx, reader.Fetch{Topic: "sized", Mode: reader.Fresh})
	if err != nil || res.Code != core.OffsetOutOfRange || res.LogStart != 6 {
		t.Fatalf("%+v %v", res, err)
	}
}

// The policy that counts is the topic's newest revision, whoever wrote it.
func TestRetentionFollowsARevisionAnotherAgentWrote(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startTuned(t, s, retaining(20*time.Millisecond))
	b := startAgent(t, s, "agent-b")
	mustCreate(t, a, "orders", 1)
	fill(t, a, "orders", 0, 3)
	one := int64(1)
	if res, err := b.AlterTopic(testCtx(t), topics.Alter{Name: "orders", RetentionBytes: &one}); err != nil || res.Outcome != topics.OK {
		t.Fatalf("alter: %+v %v", res, err)
	}
	eventually(t, "the owner trims by the new policy", func() bool { return describe(t, a).LogStart == 4 })
}

func TestOnlyTheOwnerTrims(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	b := startTuned(t, s, func(c *AgentConfig) { c.Agent = "agent-b"; c.RetentionInterval = 10 * time.Millisecond })
	if res, err := a.CreateTopic(testCtx(t), topics.Create{Name: "orders", Partitions: 1, RetentionBytes: 1}); err != nil || res.Outcome != topics.OK {
		t.Fatalf("create: %+v %v", res, err)
	}
	fill(t, a, "orders", 0, 3)
	if info := describe(t, b); info.Owner != "agent-a" {
		t.Fatalf("got %+v", info)
	}
	time.Sleep(100 * time.Millisecond)
	if n := trimsIn(t, s, format.GroupID("orders", 0, 1)); n != 0 {
		t.Fatalf("%d trims by an agent that owns nothing", n)
	}
}

type countingStore struct {
	store.Store
	keys chan string
}

func (c *countingStore) Get(ctx context.Context, req store.GetRequest) store.Result {
	select {
	case c.keys <- req.Key:
	default:
	}
	return c.Store.Get(ctx, req)
}

// Topics that keep everything cost retention nothing but a look at the
// topic itself.
func TestRetentionReadsNoChainWithoutAPolicy(t *testing.T) {
	s := &countingStore{Store: memory.New(memory.Config{}), keys: make(chan string, 10_000)}
	a := startTuned(t, s, retaining(10*time.Millisecond))
	mustCreate(t, a, "orders", 1)
	fill(t, a, "orders", 0, 2)
	for len(s.keys) > 0 {
		<-s.keys
	}
	time.Sleep(100 * time.Millisecond)
	looked := 0
	for len(s.keys) > 0 {
		if k := <-s.keys; strings.HasPrefix(k, "topics/") {
			looked++
		} else if strings.HasPrefix(k, "cg/") {
			t.Fatalf("read %s", k)
		}
	}
	if looked == 0 {
		t.Fatal("never looked at the topic")
	}
}
