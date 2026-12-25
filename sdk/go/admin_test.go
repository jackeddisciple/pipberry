package pipberry

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func TestAdmin(t *testing.T) {
	a := newAgent(t)
	c := dial(t, a.url)
	ctx := testCtx(t)
	start := time.Now().Add(-time.Second)
	topic, created, err := c.CreateTopic(ctx, "orders", TopicSpec{Partitions: 2, RetentionMs: 3600_000})
	if err != nil || !created || topic.Partitions != 2 || topic.Revision != 1 || topic.CGSize != 1 || topic.MaxRecordBytes != 1<<20 || len(topic.ID) != 26 || topic.Created.Before(start) {
		t.Fatalf("create %+v %v %v", topic, created, err)
	}
	if again, created, err := c.CreateTopic(ctx, "orders", TopicSpec{Partitions: 2, RetentionMs: 3600_000}); err != nil || created || again != topic {
		t.Fatalf("repeat create %+v %v %v", again, created, err)
	}
	if _, _, err := c.CreateTopic(ctx, "orders", TopicSpec{Partitions: 3}); !errors.Is(err, ErrTopicExists) {
		t.Fatalf("clash: %v", err)
	}
	if _, _, err := c.CreateTopic(ctx, "bad/name", TopicSpec{Partitions: 1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid: %v", err)
	}
	if got, err := c.DescribeTopic(ctx, "orders"); err != nil || got != topic {
		t.Fatalf("describe %+v %v", got, err)
	}
	if _, err := c.DescribeTopic(ctx, "nope"); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("missing: %v", err)
	}
	four := uint32(4)
	altered, changed, err := c.AlterTopic(ctx, "orders", TopicChange{Partitions: &four})
	if err != nil || !changed || altered.Partitions != 4 || altered.Revision != 2 || altered.ID != topic.ID {
		t.Fatalf("alter %+v %v %v", altered, changed, err)
	}
	if _, changed, err := c.AlterTopic(ctx, "orders", TopicChange{Partitions: &four}); err != nil || changed {
		t.Fatalf("repeat alter %v %v", changed, err)
	}
	if _, changed, err := c.AlterTopic(ctx, "orders", TopicChange{Partitions: &four, IfRevision: 1}); err != nil || changed {
		t.Fatalf("late copy of the alter %v %v", changed, err)
	}
	five := uint32(5)
	if _, _, err := c.AlterTopic(ctx, "orders", TopicChange{Partitions: &five, IfRevision: 1}); !errors.Is(err, ErrConflict) {
		t.Fatalf("alter on an old revision: %v", err)
	}
	two := uint32(2)
	if _, _, err := c.AlterTopic(ctx, "orders", TopicChange{Partitions: &two}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("shrink: %v", err)
	}
	createTopic(t, c, "audit", TopicSpec{Partitions: 1})
	list, err := c.ListTopics(ctx)
	if err != nil || len(list) != 2 || list[0].Name != "audit" || list[1].Name != "orders" || list[1].Partitions != 4 {
		t.Fatalf("list %+v %v", list, err)
	}
	if _, err := c.Producer("orders", ProducerOptions{}).SendTo(ctx, 3, Record{Value: []byte("x")}).Wait(ctx); err != nil {
		t.Fatal(err)
	}
	info, err := c.DescribePartition(ctx, "orders", 3)
	want := PartitionInfo{Topic: "orders", Partition: 3, CommitGroup: "orders.g3", Owner: "agent-b", Epoch: 1, Head: 2, NextOffset: 1, State: "serving"}
	if err != nil || info != want {
		t.Fatalf("partition %+v %v", info, err)
	}
	if _, err := c.DescribePartition(ctx, "orders", 9); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("missing partition: %v", err)
	}
	agents, err := c.Agents(ctx)
	if err != nil || len(agents) != 1 || !reflect.DeepEqual(agents[0], AgentInfo{ID: "agent-b", Cluster: "c1", State: "live", Version: "test", Mode: "multi-agent", URL: a.url}) {
		t.Fatalf("agents %+v %v", agents, err)
	}
}

func TestAdminRetriesAcrossEndpoints(t *testing.T) {
	a := newAgent(t)
	dead := newAgent(t)
	dead.srv.Close()
	c := dial(t, dead.url, WithEndpoints(a.url))
	if _, _, err := c.CreateTopic(testCtx(t), "orders", TopicSpec{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	if agents, err := c.Agents(testCtx(t)); err == nil || agents[0].ID != "" || agents[1].ID != "agent-b" {
		t.Fatalf("agents %+v %v", agents, err)
	}
}

func TestTokens(t *testing.T) {
	a := startAgent(t, memory.New(memory.Config{}), "agent-b", "s3cret")
	if _, err := Dial(testCtx(t), a.url); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("no token: %v", err)
	}
	c := dial(t, a.url, WithToken("s3cret"))
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	if _, err := c.Producer("orders", ProducerOptions{}).Send(testCtx(t), Record{Value: []byte("x")}).Wait(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

// A token that is good for less is refused at once. Nothing was written, so
// the producer is as good as before.
func TestATokenThatIsNotGoodForIt(t *testing.T) {
	token, grant, err := server.NewToken("app", []server.Scope{server.ScopeConsume})
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "tokens")
	if err := os.WriteFile(file, []byte(grant.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	tokens, err := server.ReadTokens(file, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	a := startLive(t, memory.New(memory.Config{}), "agent-a", server.HTTPConfig{Tokens: tokens})
	c := dial(t, a.url, WithToken(token))
	p := c.Producer("orders", ProducerOptions{})
	for range 2 {
		if _, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t)); connect.CodeOf(err) != connect.CodePermissionDenied || errors.Is(err, ErrUnknownResult) || errors.Is(err, ErrNotSent) {
			t.Fatal(err)
		}
	}
	if _, _, err := c.CreateTopic(testCtx(t), "orders", TopicSpec{Partitions: 1}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatal(err)
	}
}

func TestGRPC(t *testing.T) {
	a := newAgent(t)
	c := dial(t, a.url, WithGRPC())
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	if off, err := c.Producer("orders", ProducerOptions{}).Send(testCtx(t), Record{Value: []byte("x")}).Wait(testCtx(t)); err != nil || off != 0 {
		t.Fatalf("%d %v", off, err)
	}
}

func TestDialFailures(t *testing.T) {
	for _, bad := range []string{"localhost:9090", "ftp://x", "http://", "::"} {
		if _, err := Dial(testCtx(t), bad); err == nil || !strings.Contains(err.Error(), "not an http or https URL") {
			t.Errorf("%q: %v", bad, err)
		}
	}
	dead := newAgent(t)
	dead.srv.Close()
	if _, err := Dial(testCtx(t), dead.url, WithAttemptTimeout(time.Second)); err == nil || !strings.Contains(err.Error(), "no agent answered") {
		t.Fatalf("dead agent: %v", err)
	}
}
