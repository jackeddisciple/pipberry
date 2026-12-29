package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

const maxAgents = 9

// agentAt is an agent that runs, and where.
type agentAt struct {
	ID   string `json:"id"`
	URL  string `json:"url"`
	stop func()
}

// cluster is some real agents on one bucket in memory.
type cluster struct {
	ID     string    `json:"id"`
	Agents []agentAt `json:"agents"`
	// Token is good for everything, and Held is held to the limits asked for.
	Token string `json:"token,omitempty"`
	Held  string `json:"held,omitempty"`

	bucket store.Store
	tokens *server.Tokens
}

type clusters struct {
	mu      sync.Mutex
	last    int
	running map[string]*cluster
}

// create takes {"agents": 2}, "token" if they should ask for one, "limits" such
// as ["open=1"] for a token of its own that is held to them, and "faults" for a
// store that loses replies and is throttled now and then.
func (cs *clusters) create(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Agents int      `json:"agents"`
		Token  string   `json:"token"`
		Limits []string `json:"limits"`
		Faults bool     `json:"faults"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Agents < 1 || in.Agents > maxAgents {
		http.Error(w, fmt.Sprintf("1 to %d agents: %v", maxAgents, err), http.StatusBadRequest)
		return
	}
	c := &cluster{bucket: bucket(in.Faults), Token: in.Token}
	if len(in.Limits) > 0 {
		scopes := []server.Scope{server.ScopeProduce, server.ScopeConsume, server.ScopeAdmin}
		all, every, err := server.NewToken("all", scopes)
		held, some, no := server.NewToken("ada", scopes, in.Limits...)
		if err = cmp.Or(err, no); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		c.tokens, c.Token, c.Held = server.Accept(every, some), all, held
	} else if in.Token != "" {
		var err error
		if c.tokens, err = server.ReadTokens("", []string{in.Token}, slog.New(slog.DiscardHandler)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	for i := range in.Agents {
		a, err := c.serve("agent-" + string(rune('a'+i)))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		c.Agents = append(c.Agents, a)
	}
	if err := c.settle(r.Context()); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.last++
	c.ID = strconv.Itoa(cs.last)
	cs.running[c.ID] = c
	answer(w, c)
}

func (cs *clusters) kill(w http.ResponseWriter, r *http.Request) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	c, i := cs.find(r)
	if i < 0 {
		http.NotFound(w, r)
		return
	}
	c.Agents[i].stop()
	c.Agents = append(c.Agents[:i], c.Agents[i+1:]...)
	w.WriteHeader(http.StatusNoContent)
}

// start brings back an agent that was killed, at another address.
func (cs *clusters) start(w http.ResponseWriter, r *http.Request) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	c, i := cs.find(r)
	switch {
	case c == nil:
		http.NotFound(w, r)
		return
	case i >= 0:
		http.Error(w, "it runs", http.StatusConflict)
		return
	}
	a, err := c.serve(r.PathValue("agent"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	c.Agents = append(c.Agents, a)
	answer(w, a)
}

func (cs *clusters) stop(w http.ResponseWriter, r *http.Request) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	c, _ := cs.find(r)
	if c == nil {
		http.NotFound(w, r)
		return
	}
	delete(cs.running, c.ID)
	for _, a := range c.Agents {
		a.stop()
	}
	w.WriteHeader(http.StatusNoContent)
}

func (cs *clusters) find(r *http.Request) (*cluster, int) {
	c := cs.running[r.PathValue("id")]
	if c == nil {
		return nil, -1
	}
	for i, a := range c.Agents {
		if a.ID == r.PathValue("agent") {
			return c, i
		}
	}
	return c, -1
}

// settle waits until every agent has heard of all others. A client that asks
// before that learns of one, and is lost when that one goes.
func (c *cluster) settle(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for _, a := range c.Agents {
		client, err := pipberry.Dial(ctx, a.URL, pipberry.WithToken(c.Token))
		if err != nil {
			return err
		}
		for {
			all, err := client.Agents(ctx)
			if err != nil {
				return err
			}
			if len(all) == len(c.Agents) && !slices.ContainsFunc(all, func(o pipberry.AgentInfo) bool { return o.State != "live" }) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	return nil
}

// serve runs an agent that others take over from within half a second.
func (c *cluster) serve(id string) (agentAt, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return agentAt{}, err
	}
	url := "http://" + ln.Addr().String()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, err := server.StartAgent(ctx, server.AgentConfig{
		Cluster: "real", Agent: id, Store: c.bucket, Version: "test",
		Writer:            writer.Config{MaxBatchDelay: 2 * time.Millisecond, IdleProbe: 50 * time.Millisecond},
		Reader:            reader.Config{RefreshInterval: 20 * time.Millisecond},
		Liveness:          &liveness.Config{Endpoint: url, Heartbeat: 40 * time.Millisecond, Listing: 60 * time.Millisecond, Lease: 400 * time.Millisecond, MinDwell: time.Hour},
		RetentionInterval: 20 * time.Millisecond,
	})
	if err != nil {
		_ = ln.Close()
		return agentAt{}, err
	}
	srv := server.NewHTTPServer("", server.NewHandler(a, server.HTTPConfig{Tokens: c.tokens, AllowOrigins: []string{"localhost"}}), nil, slog.New(slog.DiscardHandler))
	go func() { _ = server.Serve(srv, ln) }()
	return agentAt{ID: id, URL: url, stop: func() { _ = srv.Close(); a.Close() }}, nil
}

// bucket is in memory. With faults some replies get lost after the write, some
// writes fail in a way nobody can tell from that, and some calls are throttled.
func bucket(faults bool) store.Store {
	s := memory.New(memory.Config{Seed: 9})
	if faults {
		s.SetHook(func(c memory.Call) memory.Fault {
			switch {
			case c.Op == store.OpPut && c.Seq%7 == 3:
				return memory.Fault{Mask: store.Ambiguous}
			case c.Op == store.OpPut && c.Seq%11 == 5:
				return memory.Fault{Mask: store.Transient}
			case c.Op == store.OpPut && c.Seq%17 == 2, c.Op == store.OpGet && c.Seq%9 == 4:
				return memory.Fault{Reject: store.Throttled}
			}
			return memory.Fault{}
		})
	}
	return s
}

func answer(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
