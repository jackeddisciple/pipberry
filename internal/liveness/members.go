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
	// time reads that found no change since have covered. age is how old the
	// heartbeat was when it was first read.
	read, quiet, age time.Duration
	known            bool
	dead             bool
	reading          bool
	// lastCall is the timer for when its lease runs out, if that is before
	// the next round.
	lastCall uint64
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
		m.round.waiting++
		m.readPeer(id, m.round.n)
	}
	m.endRound()
}

func (m *Machine) readPeer(id string, round uint64) {
	m.peers[id].reading = true
	n := m.ids.Next()
	m.ops[n] = op{kind: opPeer, round: round, peer: id}
	m.emit(core.StoreGet{ID: n, Key: format.AgentKey(id)})
}

// lastCall reads the heartbeat of an agent whose lease runs out now.
func (m *Machine) lastCall(id uint64, o op) {
	if p := m.peers[o.peer]; p.lastCall == id && !p.reading {
		m.readPeer(o.peer, 0)
	}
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
		m.saw(o.peer, h, r.Age)
	case store.NotFound:
		m.saw(o.peer, p.last, 0)
	default:
		// An answer from the store about itself says nothing of the agent.
	}
	switch {
	case m.round != nil && m.round.n == o.round:
		m.round.waiting--
		m.endRound()
	case o.round == 0 && p.dead:
		m.evaluate()
	}
}

// saw judges an agent by what a read of its heartbeat found, and how long ago
// the store says that was written. Reads that found the same heartbeat again
// count against the agent, each for no more time than usually passes between
// two: whoever was paused or cut off from the store knows nothing of the time
// in between.
func (m *Machine) saw(id string, h *format.Heartbeat, age time.Duration) {
	p, usual := m.peers[id], m.cfg.Listing*3/2
	since := m.env.Now() - p.read
	watched := p.known && since <= usual
	p.read, p.known, p.lastCall = m.env.Now(), true, 0
	switch {
	case h == nil:
		return
	case p.last == nil || h.Incarnation != p.last.Incarnation || h.Seq != p.last.Seq:
		m.claimed(p.last, h)
		p.last, p.quiet, p.age, p.dead = h, 0, 0, false
		if watched {
			// It was not there at the read before.
			p.age = min(age, since)
		}
	case watched:
		p.quiet += since
	default:
		p.quiet, p.age = p.quiet+min(since, usual), 0
	}
	switch left := m.cfg.Lease - p.age - p.quiet; {
	case p.dead:
	case left <= 0:
		p.dead = true
		m.release(p.last, nil)
	case watched && left < m.cfg.Listing:
		p.lastCall = m.after(left, op{kind: opLastCall, peer: id})
	}
}
