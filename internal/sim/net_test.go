package sim

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

type netRig struct {
	s   *Scheduler
	tr  *Trace
	net *Network
	got map[string][]int
}

func newNet(seed uint64, cfg LinkConfig) *netRig {
	e := NewEntropy(seed)
	s := NewScheduler(e.Stream("sched/ties"))
	tr := NewTrace(s, true)
	return &netRig{s: s, tr: tr, net: NewNetwork(s, e, tr, cfg), got: map[string][]int{}}
}

func (r *netRig) send(from, to string, i int) {
	r.net.Send(from, to, "msg", func() { r.got[from+">"+to] = append(r.got[from+">"+to], i) }, nil)
}

func (r *netRig) burst(from, to string, n int) {
	for i := range n {
		r.s.At(time.Duration(i)*time.Microsecond, func() { r.send(from, to, i) })
	}
}

func inOrder(xs []int) bool {
	for i := 1; i < len(xs); i++ {
		if xs[i] < xs[i-1] {
			return false
		}
	}
	return true
}

func clean() LinkConfig {
	return LinkConfig{Delay: Latency{Min: 100 * time.Microsecond, Typical: 2 * time.Millisecond, Max: 50 * time.Millisecond, Tail: Percent(5)}}
}

func TestLinksDeliverInOrderWithinTheirDelay(t *testing.T) {
	for seed := range uint64(20) {
		r := newNet(seed, clean())
		var at time.Duration
		r.net.Send("client-1", "agent-a", "msg", func() { at = r.s.Now() }, nil)
		r.burst("client-2", "agent-a", 200)
		r.s.Run(nil, Limits{})
		if at < 100*time.Microsecond || at > 50*time.Millisecond {
			t.Fatalf("delivered after %v", at)
		}
		if got := r.got["client-2>agent-a"]; len(got) != 200 || !inOrder(got) {
			t.Fatalf("seed %d: %d delivered, in order %v", seed, len(got), inOrder(got))
		}
	}
}

func TestDropsDuplicatesAndReorders(t *testing.T) {
	cfg := clean()
	cfg.Drop = Certain
	r := newNet(1, cfg)
	r.burst("a", "b", 10)
	r.s.Run(nil, Limits{})
	if len(r.got["a>b"]) != 0 || !strings.Contains(r.tr.Text(), "net.drop to=b m=1 reason=drop") {
		t.Fatalf("dropped link delivered %v", r.got["a>b"])
	}

	cfg = clean()
	cfg.Dup = Certain
	r = newNet(1, cfg)
	r.burst("a", "b", 10)
	r.s.Run(nil, Limits{})
	if len(r.got["a>b"]) != 20 || !strings.Contains(r.tr.Text(), "net.dup to=b m=1") {
		t.Fatalf("duplicating link delivered %d", len(r.got["a>b"]))
	}

	cfg = clean()
	cfg.Reorder = Percent(50)
	reordered := false
	for seed := range uint64(10) {
		r = newNet(seed, cfg)
		r.burst("a", "b", 50)
		r.s.Run(nil, Limits{})
		if len(r.got["a>b"]) != 50 {
			t.Fatalf("reordering link lost messages: %d", len(r.got["a>b"]))
		}
		reordered = reordered || !inOrder(r.got["a>b"])
	}
	if !reordered {
		t.Fatal("a reordering link never reordered")
	}
}

func TestPartitionsCutBothWaysOrOneAndFailFast(t *testing.T) {
	r := newNet(1, clean())
	r.net.Partition("agent-a", "agent-b", false)
	failed := 0
	r.net.Send("agent-a", "agent-b", "msg", func() { t.Fatal("crossed a partition") }, func() { failed++ })
	r.net.Send("agent-b", "agent-a", "msg", func() { t.Fatal("crossed a partition") }, func() { failed++ })
	r.send("agent-a", "agent-c", 1)
	r.s.Run(nil, Limits{})
	if failed != 2 || len(r.got["agent-a>agent-c"]) != 1 {
		t.Fatalf("failed %d, other link %v", failed, r.got)
	}
	r.net.Heal()
	r.send("agent-a", "agent-b", 2)
	r.s.Run(nil, Limits{})
	if len(r.got["agent-a>agent-b"]) != 1 {
		t.Fatal("healed link did not deliver")
	}

	r = newNet(1, clean())
	r.net.Partition("agent-a", "agent-b", true)
	r.send("agent-a", "agent-b", 1)
	r.send("agent-b", "agent-a", 1)
	r.s.Run(nil, Limits{})
	if len(r.got["agent-a>agent-b"]) != 0 || len(r.got["agent-b>agent-a"]) != 1 {
		t.Fatalf("one way partition: %v", r.got)
	}
	if !strings.Contains(r.tr.Text(), "reason=partition") {
		t.Fatal("partition drop not traced")
	}
}

// A half-open connection swallows what the sender sends without telling
// it, so the sender only learns from its own timeout.
func TestHalfOpenSwallowsSilently(t *testing.T) {
	r := newNet(1, clean())
	r.net.HalfOpen("client-1", "agent-a")
	failed := false
	r.net.Send("client-1", "agent-a", "msg", func() { t.Fatal("delivered over a half-open link") }, func() { failed = true })
	r.send("agent-a", "client-1", 1)
	r.s.Run(nil, Limits{})
	if failed || len(r.got["agent-a>client-1"]) != 1 {
		t.Fatalf("failed %v, reverse %v", failed, r.got)
	}
	if !strings.Contains(r.tr.Text(), "reason=half_open") {
		t.Fatal("half-open drop not traced")
	}
}

func TestPartitionDropsMessagesAlreadyInFlight(t *testing.T) {
	r := newNet(1, LinkConfig{Delay: Latency{Min: 10 * time.Millisecond, Typical: 10 * time.Millisecond}})
	r.send("a", "b", 1)
	r.s.At(5*time.Millisecond, func() { r.net.Partition("a", "b", false) })
	r.s.Run(nil, Limits{})
	if len(r.got["a>b"]) != 0 {
		t.Fatal("a message in flight crossed a new partition")
	}
}

func TestNetworkReplaysExactly(t *testing.T) {
	cfg := clean()
	cfg.Drop, cfg.Dup, cfg.Reorder = Percent(10), Percent(10), Percent(20)
	run := func(seed uint64) string {
		r := newNet(seed, cfg)
		for i := range 300 {
			r.s.At(time.Duration(i)*100*time.Microsecond, func() {
				r.send(fmt.Sprintf("client-%d", i%3), fmt.Sprintf("agent-%d", i%2), i)
			})
		}
		r.s.At(15*time.Millisecond, func() { r.net.Partition("agent-0", "client-1", false) })
		r.s.Run(nil, Limits{})
		return r.tr.Sum()
	}
	first, again := run(3), run(3)
	if first != again || first == run(4) {
		t.Fatal("the network does not replay exactly per seed")
	}
}
