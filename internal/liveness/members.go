package liveness

import (
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const agentsPrefix = "agents/"

// peer is another agent, as its heartbeats show it.
type peer struct {
	last *format.Heartbeat
	// read is when a read of its heartbeat last succeeded, quiet how much
	// time reads that found no change since have covered.
	read, quiet time.Duration
	known       bool
	dead        bool
	reading     bool
}

func (p *peer) state() State {
	switch {
	case p.dead:
		return Dead
	case p.last.Leaving:
		return Leaving
	default:
		return Live
	}
}

// round is one look at the cluster: a LIST to learn of new agents, then a
// GET of every heartbeat.
type round struct {
	n       uint64
	listing bool
	after   string
	waiting int
}

func (m *Machine) startRound() {
	m.after(m.jitter(m.cfg.Listing), op{kind: opRound})
	if m.round != nil {
		// Something in the last round never answered. Go by the rest.
		m.evaluate()
	}
	m.rounds++
	m.round = &round{n: m.rounds, listing: true}
	m.list()
}

func (m *Machine) list() {
	id := m.ids.Next()
	m.ops[id] = op{kind: opList, round: m.round.n}
	m.emit(core.StoreList{ID: id, Prefix: agentsPrefix, StartAfter: m.round.after, Max: m.cfg.ListPage})
}

func (m *Machine) listed(o op, r core.StoreResult) {
	if m.round == nil || m.round.n != o.round || !m.round.listing {
		return
	}
	if r.Outcome == store.OK {
		for _, key := range r.Keys {
			id, err := format.ParseAgentKey(key)
			if err == nil && id != m.cfg.Agent && m.peers[id] == nil {
				m.peers[id] = &peer{}
			}
		}
		if n := len(r.Keys); r.Truncated && n > 0 && r.Keys[n-1] > m.round.after {
			m.round.after = r.Keys[n-1]
			m.list()
			return
		}
	}
	m.round.listing = false
	m.readPeers()
}

func (m *Machine) readPeers() {
	for _, id := range core.SortedKeys(m.peers) {
		p := m.peers[id]
		if p.reading || p.dead && m.rounds%absentEvery != 0 {
			continue
		}
		p.reading = true
		m.round.waiting++
		op := op{kind: opPeer, round: m.round.n, peer: id}
		n := m.ids.Next()
		m.ops[n] = op
		m.emit(core.StoreGet{ID: n, Key: format.AgentKey(id)})
	}
	m.endRound()
}

func (m *Machine) endRound() {
	if m.round != nil && !m.round.listing && m.round.waiting == 0 {
		m.round = nil
		m.evaluate()
	}
}

func (m *Machine) peerRead(o op, r core.StoreResult) {
	p := m.peers[o.peer]
	p.reading = false
	switch r.Outcome {
	case store.OK:
		h, err := format.DecodeHeartbeat(r.Body)
		if err != nil || h.Cluster != m.cfg.Cluster || h.Agent != o.peer {
			h = p.last
		}
		m.saw(p, h)
	case store.NotFound:
		m.saw(p, p.last)
	default:
		// An answer from the store about itself says nothing of the agent.
	}
	if m.round != nil && m.round.n == o.round {
		m.round.waiting--
		m.endRound()
	}
}

// saw judges an agent by what a read of its heartbeat found. Only reads
// that found the same heartbeat again count against it, and each for no more
// time than usually passes between two: whoever was paused or cut off from
// the store knows nothing of the time in between.
func (m *Machine) saw(p *peer, h *format.Heartbeat) {
	now, before, known := m.env.Now(), p.read, p.known
	p.read, p.known = now, true
	if h == nil {
		return
	}
	if p.last == nil || h.Incarnation != p.last.Incarnation || h.Seq != p.last.Seq {
		m.claimed(p.last, h)
		p.last, p.quiet, p.dead = h, 0, false
		return
	}
	if known {
		p.quiet += min(now-before, m.cfg.Listing*3/2)
	}
	if !p.dead && p.quiet >= m.cfg.Lease {
		p.dead = true
		m.release(p.last, nil)
	}
}
