package sim

import (
	"time"
)

// LinkConfig is how every link behaves unless partitioned or half-open.
type LinkConfig struct {
	// Delay is one way.
	Delay Latency
	// Drop loses a message, Dup delivers it twice, and Reorder lets it
	// overtake or fall behind the messages around it.
	Drop, Dup, Reorder Prob
}

func DefaultLinkConfig() LinkConfig {
	return LinkConfig{Delay: Latency{Min: 100 * time.Microsecond, Typical: time.Millisecond, Max: 20 * time.Millisecond, Tail: Percent(1)}}
}

type pair struct{ from, to string }

type link struct {
	last time.Duration
}

// Network carries messages between clients and agents. Links are FIFO
// unless a message is reordered. A partition drops what crosses it, even
// messages already in flight, and tells the sender quickly, as a refused
// connection would; a half-open link swallows messages without a word.
type Network struct {
	s        *Scheduler
	e        *Entropy
	tr       *Trace
	cfg      LinkConfig
	links    map[pair]*link
	cut      map[pair]bool
	halfOpen map[pair]bool
	n        uint64
}

func NewNetwork(s *Scheduler, e *Entropy, tr *Trace, cfg LinkConfig) *Network {
	return &Network{s: s, e: e, tr: tr, cfg: cfg, links: map[pair]*link{}, cut: map[pair]bool{}, halfOpen: map[pair]bool{}}
}

// SetLinks changes how links behave from now on.
func (n *Network) SetLinks(cfg LinkConfig) { n.cfg = cfg }

// Partition cuts a from b, and b from a unless oneWay.
func (n *Network) Partition(a, b string, oneWay bool) {
	n.cut[pair{a, b}] = true
	if !oneWay {
		n.cut[pair{b, a}] = true
	}
	n.tr.Line("net", "partition").S("from", a).S("to", b).S("one_way", boolString(oneWay)).End()
}

// HalfOpen makes from's messages to to vanish silently.
func (n *Network) HalfOpen(from, to string) {
	n.halfOpen[pair{from, to}] = true
	n.tr.Line("net", "half_open").S("from", from).S("to", to).End()
}

// Heal removes every partition and half-open link.
func (n *Network) Heal() {
	n.cut, n.halfOpen = map[pair]bool{}, map[pair]bool{}
	n.tr.Line("net", "heal").End()
}

func boolString(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

// Send carries a message from from to to. deliver runs when it arrives;
// failed, if set, runs when a partition refuses it. Neither runs for a
// message that is lost.
func (n *Network) Send(from, to, kind string, deliver, failed func()) {
	n.n++
	m := n.n
	p := pair{from, to}
	rnd := n.e.Stream("net/" + from)
	n.tr.Line(from, "net.send").S("to", to).S("kind", kind).U("m", m).End()
	switch {
	case n.cut[p]:
		n.refuse(p, m, rnd, failed)
		return
	case n.halfOpen[p]:
		n.drop(p, m, "half_open")
		return
	case rnd.Decide("net.drop", n.cfg.Drop):
		n.drop(p, m, "drop")
		return
	}
	n.schedule(p, m, rnd, deliver, failed)
	if rnd.Decide("net.dup", n.cfg.Dup) {
		n.tr.Line(from, "net.dup").S("to", to).U("m", m).End()
		n.schedule(p, m, rnd, deliver, failed)
	}
}

func (n *Network) schedule(p pair, m uint64, rnd *Stream, deliver, failed func()) {
	l := n.links[p]
	if l == nil {
		l = &link{}
		n.links[p] = l
	}
	at := n.s.Now() + n.cfg.Delay.Draw(rnd)
	if rnd.Decide("net.reorder", n.cfg.Reorder) {
		at += rnd.Between(0, max(n.cfg.Delay.Max, n.cfg.Delay.Typical))
	} else {
		at = max(at, l.last+1)
		l.last = at
	}
	n.s.At(at, func() {
		if n.cut[p] {
			n.refuse(p, m, rnd, failed)
			return
		}
		n.tr.Line(p.to, "net.recv").S("from", p.from).U("m", m).End()
		deliver()
	})
}

func (n *Network) drop(p pair, m uint64, why string) {
	n.tr.Line(p.from, "net.drop").S("to", p.to).U("m", m).S("reason", why).End()
}

func (n *Network) refuse(p pair, m uint64, rnd *Stream, failed func()) {
	n.drop(p, m, "partition")
	if failed != nil {
		n.s.After(n.cfg.Delay.Draw(rnd), failed)
	}
}
