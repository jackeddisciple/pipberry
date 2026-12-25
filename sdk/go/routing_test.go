package pipberry

import (
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const testLease = 400 * time.Millisecond

type liveAgent struct {
	*server.Agent
	url string
	srv *http.Server
}

// kill stops the agent the way a crash does: connections drop and nothing
// is handed over.
func (a *liveAgent) kill() {
	_ = a.srv.Close()
	a.Close()
}

func startLive(t testing.TB, s store.Store, id string, http server.HTTPConfig) *liveAgent {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + ln.Addr().String()
	if http.TLS != nil {
		url = "https://" + ln.Addr().String()
	}
	a, err := server.StartAgent(testCtx(t), server.AgentConfig{
		Cluster: "c1", Agent: id, Store: s, Version: "test",
		Writer:   writer.Config{MaxBatchDelay: 2 * time.Millisecond, IdleProbe: 50 * time.Millisecond},
		Reader:   reader.Config{RefreshInterval: 20 * time.Millisecond},
		Liveness: &liveness.Config{Endpoint: url, Heartbeat: 40 * time.Millisecond, Listing: 60 * time.Millisecond, Lease: testLease, MinDwell: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := server.NewHTTPServer("", server.NewHandler(a, http), http.TLS, slog.New(slog.DiscardHandler))
	go func() { _ = server.Serve(srv, ln) }()
	l := &liveAgent{Agent: a, url: url, srv: srv}
	t.Cleanup(l.kill)
	return l
}

func waitLive(t testing.TB, c *Client, want ...string) {
	t.Helper()
	var got []string
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		agents, err := c.Agents(testCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		got = nil
		for _, a := range agents {
			if a.State == "live" {
				got = append(got, a.ID)
			}
		}
		if slices.Equal(got, want) {
			return
		}
	}
	t.Fatalf("live agents %v, want %v", got, want)
}

func TestClientFollowsAHintToAnAgentItWasNotToldAbout(t *testing.T) {
	s := memory.New(memory.Config{})
	a, b := startLive(t, s, "agent-a", server.HTTPConfig{}), startLive(t, s, "agent-b", server.HTTPConfig{})
	onB := dial(t, b.url)
	createTopic(t, onB, "orders", TopicSpec{Partitions: 1})
	c := dial(t, a.url)
	waitLive(t, c, "agent-a", "agent-b")
	p := c.Producer("orders", ProducerOptions{})
	for i := range 3 {
		if off, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t)); err != nil || off != uint64(i) {
			t.Fatalf("%d %v", off, err)
		}
	}
	if ep := c.route(partKey{"orders", 0}); ep.url != b.url {
		t.Fatalf("still routed to %s, the owner is at %s", ep.url, b.url)
	}
	if own, err := c.TakeOverPartition(testCtx(t), "agent-b", "orders", 0); err != nil || own.Owner != "agent-b" {
		t.Fatalf("an agent the client learned about cannot be named: %+v %v", own, err)
	}
}

// The one agent the client was given dies. It carries on with the others.
func TestClientOutlivesTheOnlyAgentItWasGiven(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startLive(t, s, "agent-a", server.HTTPConfig{})
	setup := dial(t, a.url)
	createTopic(t, setup, "orders", TopicSpec{Partitions: 2})
	startLive(t, s, "agent-b", server.HTTPConfig{})
	startLive(t, s, "agent-c", server.HTTPConfig{})
	waitLive(t, setup, "agent-a", "agent-b", "agent-c")

	c := dial(t, a.url)
	p := c.Producer("orders", ProducerOptions{})
	send := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			for part := range uint32(2) {
				if off, err := p.SendTo(testCtx(t), part, Record{Value: fmt.Append(nil, i)}).Wait(testCtx(t)); err != nil || off != uint64(i) {
					t.Fatalf("record %d: offset %d %v", i, off, err)
				}
			}
		}
	}
	send(0, 5)
	a.kill()
	send(5, 10)
	if got := drain(t, c.Consumer("orders", 1, StopAtEnd(), Fresh())); len(got) != 10 {
		t.Fatalf("read %d records", len(got))
	}
}

func TestForwardingAgentHidesTheOwnerFromTheClient(t *testing.T) {
	s := memory.New(memory.Config{})
	cfg := server.HTTPConfig{Tokens: accept(t, "secret"), ForwardToOwner: true}
	a, b := startLive(t, s, "agent-a", cfg), startLive(t, s, "agent-b", cfg)
	createTopic(t, dial(t, b.url, WithToken("secret")), "orders", TopicSpec{Partitions: 1})
	c := dial(t, a.url, WithToken("secret"))
	waitLive(t, c, "agent-a", "agent-b")
	p := c.Producer("orders", ProducerOptions{})
	for i := range 3 {
		if off, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t)); err != nil || off != uint64(i) {
			t.Fatalf("%d %v", off, err)
		}
	}
	if ep := c.route(partKey{"orders", 0}); ep.url != a.url {
		t.Fatalf("the client was sent to %s", ep.url)
	}
	b.kill()
	if off, err := p.SendTo(testCtx(t), 0, Record{Value: []byte("x")}).Wait(testCtx(t)); err != nil || off != 3 {
		t.Fatalf("after the owner died: %d %v", off, err)
	}
}

func TestLearnedEndpointsAreNoWeakerThanTheirSource(t *testing.T) {
	for _, tc := range []struct {
		from, to string
		ok       bool
	}{
		{"http://10.0.0.1:9090", "http://10.0.0.2:9090", true},
		{"http://10.0.0.1:9090", "https://10.0.0.2:9090", true},
		{"https://a.example.com", "https://b.example.com", true},
		{"https://a.example.com", "http://b.example.com", false},
		{"http://a.example.com:9090", "http://127.0.0.1:9090", false},
		{"http://a.example.com:9090", "http://localhost:9090", false},
		{"http://127.0.0.1:9090", "http://localhost:9091", true},
		{"http://a.example.com:9090", "ftp://b.example.com", false},
		{"http://a.example.com:9090", "", false},
	} {
		if got := trusted(tc.from, tc.to); got != tc.ok {
			t.Errorf("%s told about %s: %v", tc.from, tc.to, got)
		}
	}
}

func TestRotationSkipsLearnedEndpointsThatAreGone(t *testing.T) {
	c := &Client{eps: []*endpoint{{url: "http://10.0.0.1:1"}, {url: "http://10.0.0.2:1"}}, routes: map[partKey]*endpoint{}, learned: map[string]*endpoint{}}
	k := partKey{"orders", 0}
	c.meet("agent-c", "http://10.0.0.3:1", c.eps[0])
	var seen []string
	for range 4 {
		ep := c.route(k)
		seen = append(seen, ep.url)
		c.rotate(k, ep)
	}
	if want := []string{"http://10.0.0.1:1", "http://10.0.0.2:1", "http://10.0.0.3:1", "http://10.0.0.1:1"}; !slices.Equal(seen, want) {
		t.Fatalf("tried %v", seen)
	}
	old := c.learned["agent-c"]
	c.meet("agent-c", "http://10.0.0.4:1", c.eps[0])
	c.routes[k] = old
	c.rotate(k, old)
	if ep := c.route(k); ep != c.eps[0] {
		t.Fatalf("a route to a forgotten endpoint moved to %s", ep.url)
	}
}
