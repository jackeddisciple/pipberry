package bench

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// All groups of a topic start on the agent that created it. If they stayed
// there, eight agents would be measured as one.
func TestEachAgentGetsTheGroupsThatBelongToIt(t *testing.T) {
	ids, s := []string{"bench-1", "bench-2", "bench-3"}, memory.New(memory.Config{})
	var urls []string
	for _, id := range ids {
		a, err := server.StartAgent(t.Context(), server.AgentConfig{Cluster: "c1", Agent: id, Store: s, Writer: writer.Config{IdleProbe: 10 * time.Millisecond}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(a.Close)
		srv := httptest.NewServer(server.NewHandler(a, server.HTTPConfig{}))
		t.Cleanup(srv.Close)
		urls = append(urls, srv.URL)
	}
	c, err := pipberry.Dial(t.Context(), urls[0], pipberry.WithEndpoints(urls[1:]...))
	if err != nil {
		t.Fatal(err)
	}
	at := &Point{Partitions: 24, CGSize: 2}
	if _, _, err := c.CreateTopic(t.Context(), topic, pipberry.TopicSpec{Partitions: 24, CGSize: 2}); err != nil {
		t.Fatal(err)
	}
	if err := spread(t.Context(), c, at, ids); err != nil {
		t.Fatal(err)
	}
	owned, end := map[string]int{}, time.Now().Add(10*time.Second)
	for p := uint32(0); p < 24; {
		got, err := c.DescribePartition(t.Context(), topic, p)
		if err != nil {
			t.Fatal(err)
		}
		if want := liveness.Winner(format.GroupID(topic, p, 2), ids); got.Owner == want {
			owned[want]++
			p++
		} else if time.Now().After(end) {
			t.Fatalf("partition %d is owned by %s and belongs to %s", p, got.Owner, want)
		}
		// The one before hears of it only when it looks.
	}
	if len(owned) != len(ids) {
		t.Errorf("%v", owned)
	}
}
