package pipberry

import (
	"crypto/tls"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/tlstest"
)

func bothSides(t *testing.T) (*server.TLS, *tls.Config) {
	t.Helper()
	ca, err := tlstest.New(t.TempDir(), "ca")
	if err != nil {
		t.Fatal(err)
	}
	cert, key, err := ca.Issue("agents")
	if err != nil {
		t.Fatal(err)
	}
	agents, err := server.NewTLS(server.TLSFiles{Cert: cert, Key: key, ClientCA: ca.File}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	clients, err := server.ClientTLS(server.TLSFiles{CA: ca.File, Cert: cert, Key: key})
	if err != nil {
		t.Fatal(err)
	}
	return agents, clients
}

// Both sides show certificates, in either protocol, to the agent a client was
// given and to the one it learned of.
func TestClientsOverTLS(t *testing.T) {
	secure, own := bothSides(t)
	s := memory.New(memory.Config{})
	a, b := startLive(t, s, "agent-a", server.HTTPConfig{TLS: secure}), startLive(t, s, "agent-b", server.HTTPConfig{TLS: secure})
	for topic, opts := range map[string][]Option{"connect": nil, "grpc": {WithGRPC()}} {
		opts = append(opts, WithTLS(own))
		createTopic(t, dial(t, b.url, opts...), topic, TopicSpec{Partitions: 1})
		c := dial(t, a.url, opts...)
		waitLive(t, c, "agent-a", "agent-b")
		if off, err := c.Producer(topic, ProducerOptions{}).SendTo(testCtx(t), 0, Record{Value: []byte("v")}).Wait(testCtx(t)); err != nil || off != 0 {
			t.Fatalf("%s: %d %v", topic, off, err)
		}
		if to := c.route(partKey{topic, 0}).url; to != b.url || !strings.HasPrefix(to, "https://") {
			t.Errorf("%s: routed to %s, the owner is at %s", topic, to, b.url)
		}
	}
}

// The agent turns a client without a certificate away once the client takes
// the connection for established. However that fails, it has to say why.
func TestAClientWithoutACertificateLearnsWhy(t *testing.T) {
	secure, own := bothSides(t)
	a := startLive(t, memory.New(memory.Config{}), "agent-a", server.HTTPConfig{TLS: secure})
	for i := range 100 {
		opts := []Option{WithTLS(&tls.Config{RootCAs: own.RootCAs})}
		if i%2 == 1 {
			opts = append(opts, WithGRPC())
		}
		if _, err := Dial(testCtx(t), a.url, opts...); err == nil || !strings.Contains(err.Error(), "certificate required") {
			t.Fatalf("try %d: %v", i, err)
		}
	}
	if _, err := Dial(testCtx(t), a.url, WithTLS(&tls.Config{Certificates: own.Certificates, GetClientCertificate: own.GetClientCertificate})); err == nil || strings.Contains(err.Error(), "certificate required") {
		t.Fatalf("with a certificate, but no CA to trust: %v", err)
	}
}

// One agent after the other moves to TLS under a client that has their old
// addresses and the CA. The old addresses are gone by the end.
func TestAClusterMovesToTLSUnderItsClients(t *testing.T) {
	secure, own := bothSides(t)
	s := memory.New(memory.Config{})
	a, b := startLive(t, s, "agent-a", server.HTTPConfig{}), startLive(t, s, "agent-b", server.HTTPConfig{})
	createTopic(t, dial(t, b.url), "orders", TopicSpec{Partitions: 2})
	c := dial(t, a.url, WithEndpoints(b.url), WithTLS(own))
	waitLive(t, c, "agent-a", "agent-b")
	p, sent := c.Producer("orders", ProducerOptions{}), uint64(0)
	send := func() {
		t.Helper()
		for part := range uint32(2) {
			if off, err := p.SendTo(testCtx(t), part, Record{Value: []byte("v")}).Wait(testCtx(t)); err != nil || off != sent {
				t.Fatalf("record %d: %d %v", sent, off, err)
			}
		}
		sent++
	}
	until := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("never: %s", what)
			}
		}
	}
	send()
	move := func(old, other *liveAgent) *liveAgent {
		t.Helper()
		old.kill()
		send()
		moved := startLive(t, s, old.ID(), server.HTTPConfig{TLS: secure})
		view := dial(t, other.url, WithTLS(own))
		until(other.ID()+" knows where "+old.ID()+" is now", func() bool {
			agents, _ := view.Agents(testCtx(t))
			return slices.ContainsFunc(agents, func(a AgentInfo) bool { return a.URL == moved.url && a.State == "live" })
		})
		// Half a minute later the client asks who the agents are.
		c.mu.Lock()
		c.asked = c.asked.Add(-peersEvery)
		c.mu.Unlock()
		send()
		until("the client does", func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			ep := c.learned[old.ID()]
			return ep != nil && ep.url == moved.url
		})
		return moved
	}
	a = move(a, b)
	move(b, a)
	send()
	if to := c.route(partKey{"orders", 0}).url; !strings.HasPrefix(to, "https://") {
		t.Fatalf("still at %s", to)
	}
}
