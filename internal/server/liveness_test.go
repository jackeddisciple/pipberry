package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func liveConfig(agent string) *liveness.Config {
	return &liveness.Config{
		Endpoint: "http://" + agent + ":9090", Heartbeat: 40 * time.Millisecond, Listing: 60 * time.Millisecond,
		Lease: 400 * time.Millisecond, MinDwell: 500 * time.Millisecond,
	}
}

func startLive(t testing.TB, s store.Store, agent string) *Agent {
	t.Helper()
	cfg := testAgentConfig(s, agent)
	cfg.Writer.IdleProbe = 50 * time.Millisecond
	cfg.Liveness = liveConfig(agent)
	a, err := StartAgent(testCtx(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	return a
}

// ownerOf is the owner the stored chain names, "" while it is sealed.
func ownerOf(t testing.TB, s store.Store, cg string) string {
	t.Helper()
	st := replayGroup(t, s, cg)
	if st.Sealed {
		return ""
	}
	return st.Owner
}

func assigned(t testing.TB, s store.Store, topic string, partitions int, agents ...string) bool {
	t.Helper()
	for p := range partitions {
		cg := format.GroupID(topic, uint32(p), 1)
		if ownerOf(t, s, cg) != liveness.Winner(cg, agents) {
			return false
		}
	}
	return true
}

func waitMembers(t testing.TB, a *Agent, want ...string) {
	t.Helper()
	eventually(t, fmt.Sprintf("%s sees %v", a.ID(), want), func() bool {
		v, err := a.Members(testCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		var live []string
		for _, m := range v.Agents {
			if m.State == liveness.Live {
				live = append(live, m.Agent)
			}
		}
		return slices.Equal(live, want)
	})
}

// waitNamed waits until all have heard that agent owns that many groups. One
// that no heartbeat has named is found by the first request for it only.
func waitNamed(t testing.TB, all []*Agent, agent string, groups int) {
	t.Helper()
	for _, a := range all {
		eventually(t, fmt.Sprintf("%s hears of %d groups of %s", a.ID(), groups, agent), func() bool {
			v, err := a.Members(testCtx(t))
			if err != nil {
				t.Fatal(err)
			}
			return slices.ContainsFunc(v.Agents, func(m liveness.AgentView) bool { return m.Agent == agent && len(m.Owned) == groups })
		})
	}
}

func TestSurvivorsServeTheGroupsOfADeadAgentWithoutBeingAsked(t *testing.T) {
	s := memory.New(memory.Config{})
	a, b, c := startLive(t, s, "agent-a"), startLive(t, s, "agent-b"), startLive(t, s, "agent-c")
	mustCreate(t, a, "orders", 8)
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("a", 2)}, core.Committed)
	waitMembers(t, b, "agent-a", "agent-b", "agent-c")
	waitNamed(t, []*Agent{b, c}, "agent-a", 8)
	a.Close()
	eventually(t, "every group has a new owner", func() bool { return assigned(t, s, "orders", 8, "agent-b", "agent-c") })
	res, _ := follow(t, []*Agent{b, c}, 0, writer.Produce{Topic: "orders", Producer: producerA, Seq: 1, Records: recs("b", 1)})
	if res.Code != core.Committed || res.Offsets.First != 2 {
		t.Fatalf("%+v", res)
	}
}

// A client that asks a survivor is not sent to the dead agent for long, and
// the agent the group belongs to takes it over when asked.
func TestRequestsGetPastADeadOwner(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a") // sends no heartbeats, so nobody knows its groups
	mustCreate(t, a, "orders", 4)
	h, err := format.EncodeHeartbeat(&format.Heartbeat{Format: 1, Cluster: "c1", Agent: "agent-a", Incarnation: format.NewULID(1, [10]byte{}), Seq: 7})
	if err != nil {
		t.Fatal(err)
	}
	if r := s.Put(testCtx(t), store.PutRequest{Key: format.AgentKey("agent-a"), Body: h}); r.Outcome != store.OK {
		t.Fatal(r.Outcome)
	}
	a.Close()
	b, c := startLive(t, s, "agent-b"), startLive(t, s, "agent-c")
	waitMembers(t, b, "agent-b", "agent-c")
	waitMembers(t, c, "agent-b", "agent-c")
	for p := range uint32(4) {
		cg := format.GroupID("orders", p, 1)
		heir := liveness.Winner(cg, []string{"agent-b", "agent-c"})
		agents := map[string]*Agent{"agent-b": b, "agent-c": c}
		other := map[string]string{"agent-b": "agent-c", "agent-c": "agent-b"}[heir]
		req := writer.Produce{Topic: "orders", Partition: p, Producer: producerA, Records: recs("x", 1)}
		if r := mustProduce(t, agents[other], req, core.NotOwner); r.Owner != heir {
			t.Fatalf("%s sent the client to %q, not %s", other, r.Owner, heir)
		}
		mustProduce(t, agents[heir], req, core.Committed)
	}
}

func produceVia(t testing.TB, h http.Handler, header, seq string) *pipberryv1.ProduceResponse {
	t.Helper()
	srv := httptest.NewServer(h)
	defer srv.Close()
	req := connect.NewRequest(&pipberryv1.ProduceRequest{Topic: "orders", ProducerId: producerA[:], Records: []*pipberryv1.Record{{Value: []byte(seq)}}})
	if header != "" {
		req.Header().Set(ForwardedHeader, header)
	}
	res, err := pipberryv1connect.NewLogServiceClient(srv.Client(), srv.URL).Produce(testCtx(t), req)
	if err != nil {
		t.Fatal(err)
	}
	return res.Msg
}

// The owner does not answer where its heartbeat says. A forwarded batch may
// have reached it, so it is never called refused, and a batch that was
// already forwarded goes back to the client.
func TestForwardingNeverGuessesAndNeverLoops(t *testing.T) {
	s := memory.New(memory.Config{})
	b := startLive(t, s, "agent-b") // advertises http://agent-b:9090
	mustCreate(t, b, "orders", 1)
	a := startLive(t, s, "agent-a")
	waitMembers(t, a, "agent-a", "agent-b")
	h := NewHandler(a, HTTPConfig{ForwardToOwner: true})
	if r := produceVia(t, h, "", "x"); r.Result != pipberryv1.Result_RESULT_UNKNOWN_RESULT || !strings.Contains(r.Reason, "agent-b") {
		t.Fatalf("%+v", r)
	}
	if r := produceVia(t, h, "agent-c", "x"); r.Result != pipberryv1.Result_RESULT_NOT_OWNER || r.OwnerHint != "agent-b" || r.OwnerEndpoint != "http://agent-b:9090" {
		t.Fatalf("%+v", r)
	}
	if r := produceVia(t, NewHandler(a, HTTPConfig{}), "", "x"); r.Result != pipberryv1.Result_RESULT_NOT_OWNER || r.OwnerEndpoint != "http://agent-b:9090" {
		t.Fatalf("%+v", r)
	}
}

func TestShutdownHandsGroupsOverBeforeTheAgentIsGone(t *testing.T) {
	s := memory.New(memory.Config{})
	a, b := startLive(t, s, "agent-a"), startLive(t, s, "agent-b")
	mustCreate(t, a, "orders", 6)
	waitMembers(t, a, "agent-a", "agent-b")
	waitMembers(t, b, "agent-a", "agent-b")
	if err := a.Leave(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "agent-b owns everything", func() bool { return assigned(t, s, "orders", 6, "agent-b") })
	for p := range 6 {
		r := s.Get(testCtx(t), store.GetRequest{Key: format.LogKey(format.GroupID("orders", uint32(p), 1), 3)})
		rec, err := format.DecodeCommit(r.Body)
		if err != nil || rec.Change == nil || rec.Change.Reason != format.ReasonHandoff {
			t.Fatalf("partition %d: record 3 is %+v %v", p, rec, err)
		}
	}
	// It still tells clients where to go.
	if r := mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("x", 1)}, core.NotOwner); r.Owner != "agent-b" {
		t.Fatalf("hint %q", r.Owner)
	}
}

func TestShutdownOfTheOnlyAgentSealsNothingAndEnds(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startLive(t, s, "agent-a")
	mustCreate(t, a, "orders", 2)
	if err := a.Leave(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if st := replayGroup(t, s, "orders.g0"); st.Sealed || st.Head != 1 {
		t.Fatalf("%+v", st)
	}
}

func TestShutdownGivesUpWhenItsContextEnds(t *testing.T) {
	s := &stall{Store: memory.New(memory.Config{})}
	a := startLive(t, s, "agent-a")
	b := startLive(t, s.Store, "agent-b")
	mustCreate(t, a, "orders", 2)
	waitMembers(t, a, "agent-a", "agent-b")
	waitMembers(t, b, "agent-a", "agent-b")
	s.shut()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := a.Leave(ctx); err == nil {
		t.Fatal("a shutdown that could not hand over says it did")
	}
	s.open()
}

func TestARestartedAgentOpensItsGroupsByItself(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startLive(t, s, "agent-a")
	mustCreate(t, a, "orders", 3)
	eventually(t, "a heartbeat with all three groups", func() bool {
		r := s.Get(testCtx(t), store.GetRequest{Key: format.AgentKey("agent-a")})
		h, err := format.DecodeHeartbeat(r.Body)
		return err == nil && len(h.Owned) == 3
	})
	a.Close()
	startLive(t, s, "agent-a")
	eventually(t, "a new epoch in every group", func() bool {
		for p := range uint32(3) {
			if replayGroup(t, s, format.GroupID("orders", p, 1)).Epoch != 2 {
				return false
			}
		}
		return true
	})
}

// Agents are replaced one after another while producers keep going. No batch
// is lost, doubled or refused for good.
func TestRollingRestartUnderLoad(t *testing.T) {
	s := memory.New(memory.Config{})
	ids := []string{"agent-a", "agent-b", "agent-c"}
	var mu sync.Mutex
	agents := map[string]*Agent{}
	for _, id := range ids {
		agents[id] = startLive(t, s, id)
	}
	mustCreate(t, agents["agent-a"], "orders", 3)
	for _, id := range ids {
		waitMembers(t, agents[id], ids...)
	}
	at := func(id string) *Agent {
		mu.Lock()
		defer mu.Unlock()
		return agents[id]
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	counts := make([]uint64, 3)
	for p := range uint32(3) {
		wg.Go(func() {
			target := "agent-a"
			for seq := uint64(0); ; seq++ {
				select {
				case <-stop:
					counts[p] = seq
					return
				default:
				}
				for try := 0; ; try++ {
					res, err := at(target).Produce(context.Background(), writer.Produce{Topic: "orders", Partition: p, Producer: format.UUID{1, byte(p)}, Seq: seq, Records: recs(fmt.Sprint(seq), 1)})
					if err == nil && (res.Code == core.Committed || res.Code == core.Duplicate) {
						if res.Offsets.First != seq {
							t.Errorf("partition %d seq %d at offset %d", p, seq, res.Offsets.First)
						}
						break
					}
					if try > 2000 {
						t.Errorf("partition %d seq %d stuck: %+v %v", p, seq, res, err)
						return
					}
					if res.Owner != "" {
						target = res.Owner
					} else {
						target = ids[try%len(ids)]
					}
					time.Sleep(2 * time.Millisecond)
				}
			}
		})
	}
	for range 2 {
		for _, id := range ids {
			if err := at(id).Leave(testCtx(t)); err != nil {
				t.Error(err)
			}
			at(id).Close()
			next := startLive(t, s, id)
			mu.Lock()
			agents[id] = next
			mu.Unlock()
			waitMembers(t, next, ids...)
		}
	}
	close(stop)
	wg.Wait()
	for p, n := range counts {
		if st := replayGroup(t, s, format.GroupID("orders", uint32(p), 1)); st.Partitions[0].NextOffset != n || n == 0 {
			t.Errorf("partition %d: %d records in the chain, %d acknowledged", p, st.Partitions[0].NextOffset, n)
		}
	}
}

// stall is a store that stops answering while shut.
type stall struct {
	store.Store
	mu     sync.RWMutex
	closed chan struct{}
}

func (g *stall) shut() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = make(chan struct{})
}

func (g *stall) open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	close(g.closed)
	g.closed = nil
}

func (g *stall) wait(ctx context.Context) {
	g.mu.RLock()
	c := g.closed
	g.mu.RUnlock()
	if c == nil {
		return
	}
	select {
	case <-c:
	case <-ctx.Done():
	}
}

func (g *stall) Put(ctx context.Context, r store.PutRequest) store.Result {
	g.wait(ctx)
	return g.Store.Put(ctx, r)
}

func (g *stall) Get(ctx context.Context, r store.GetRequest) store.Result {
	g.wait(ctx)
	return g.Store.Get(ctx, r)
}
