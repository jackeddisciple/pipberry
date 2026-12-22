package liveness

import (
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/format"
)

type Action uint8

const (
	// Open the group's writer. It takes back what an earlier incarnation of
	// this agent owned and leaves everything else alone.
	Open Action = iota + 1
	// Take the group over, unless one of Spare owns it by now.
	Take
	// Hand the group over to Successor.
	Hand
	// Check the chain: another agent claims the group at Epoch.
	Check
)

func (a Action) String() string {
	switch a {
	case Open:
		return "open"
	case Take:
		return "take"
	case Hand:
		return "hand"
	case Check:
		return "check"
	default:
		return "invalid"
	}
}

// Order is what the machine tells its host to do about a group. The host
// answers a Take or a Hand with Done.
type Order struct {
	Action    Action
	CG        string
	Spare     []string
	Successor string
	// Force skips the writer's own dwell check: this agent is leaving.
	Force bool
	Epoch uint64
}

// Done reports how a Take or a Hand went. Owner is who has the group if the
// answer was NOT_OWNER.
type Done struct {
	CG    string
	Code  core.Code
	Owner string
}

// Leave makes this agent give up its groups. It is answered once none are
// left, or nobody is there to take them, and a heartbeat has said so.
type Leave struct{}

type Left struct{}

// Locate asks where requests for CG go, Owner being who the local writer
// names. Locate is how a client gets past an owner that died.
type Locate struct {
	CG, Owner string
}

// Location answers Locate. Self means this agent should take the group over
// now, sparing Spare.
type Location struct {
	Agent, Endpoint string
	Self            bool
	Spare           []string
}

type group struct {
	held ownership.Holding
	// since is when this agent began to serve the group.
	since time.Duration
	// idle is since when no agent alive claims the group.
	idle   time.Duration
	idling bool
	// released: its owner died or gave it up, so there is nobody to wait for.
	released bool
	// refused: the chain said a live agent owns it although none claims it.
	refused bool
	// named: a heartbeat that says this agent serves the group has landed.
	// Before that it is not given up, as nobody might ever hear of it.
	named bool
	busy  bool
	tries int
	after time.Duration
	// checked is the highest epoch a rival's claim made the writer look for.
	checked uint64
}

type claim struct {
	agent string
	epoch uint64
}

func (m *Machine) group(cg string) *group {
	g := m.groups[cg]
	if g == nil {
		g = &group{}
		m.groups[cg] = g
	}
	return g
}

// Knows reports whether this agent has heard of the group.
func (m *Machine) Knows(cg string) bool { return m.groups[cg] != nil }

func (m *Machine) order(o Order) { m.emit(core.Tell{Body: o}) }

// holding takes note of what the local writer says about its group.
func (m *Machine) holding(h ownership.Holding) {
	g := m.group(h.CG)
	was := g.held
	g.held = h
	if h.Serving && (!was.Serving || was.Epoch != h.Epoch) {
		g.since, g.idling, g.released, g.refused, g.tries, g.after = m.env.Now(), false, false, false, 0, 0
		g.named = false
	}
	if was.Serving != h.Serving || h.Serving && was.Epoch != h.Epoch {
		m.changed()
	}
}

// claimed compares an agent's new heartbeat with the one before it. A group
// it dropped is free at once, as is one it gave up on its way out; one its
// earlier incarnation had is not, as it is about to take it back.
func (m *Machine) claimed(old, now *format.Heartbeat) {
	for _, o := range now.Owned {
		m.group(o.CG)
	}
	for _, cg := range now.Free {
		g := m.group(cg)
		if old != nil && now.Leaving && !slices.Contains(old.Free, cg) {
			g.released = true
		}
	}
	if old != nil && old.Incarnation == now.Incarnation {
		m.release(old, now)
	}
}

func (m *Machine) release(old, now *format.Heartbeat) {
	for _, o := range old.Owned {
		if now == nil || !slices.ContainsFunc(now.Owned, func(n format.OwnedGroup) bool { return n.CG == o.CG }) {
			m.group(o.CG).released = true
		}
	}
}

// live lists the agents that may own groups, sorted.
func (m *Machine) live() []string {
	var out []string
	for _, id := range core.SortedKeys(m.peers) {
		if p := m.peers[id]; p.last != nil && p.state() == Live {
			out = append(out, id)
		}
	}
	if m.alive() && !m.leaving {
		i, _ := slices.BinarySearch(out, m.cfg.Agent)
		out = slices.Insert(out, i, m.cfg.Agent)
	}
	return out
}

// running names the live processes. An agent that restarted is another one:
// one that does so over and over never looks settled enough to get groups.
func (m *Machine) running(live []string) []string {
	out := make([]string, len(live))
	for i, id := range live {
		inc := m.incarnation
		if p := m.peers[id]; p != nil {
			inc = p.last.Incarnation
		}
		out[i] = id + "/" + inc
	}
	return out
}

func (m *Machine) others(live []string) []string {
	return slices.DeleteFunc(slices.Clone(live), func(a string) bool { return a == m.cfg.Agent })
}

// claims maps each group to the agent that says it serves it at the highest
// epoch. An agent that is leaving still serves what it lists.
func (m *Machine) claims() map[string]claim {
	out := map[string]claim{}
	for _, id := range core.SortedKeys(m.peers) {
		p := m.peers[id]
		if p.last == nil || p.dead {
			continue
		}
		for _, o := range p.last.Owned {
			if o.Epoch > out[o.CG].epoch {
				out[o.CG] = claim{agent: id, epoch: o.Epoch}
			}
		}
	}
	return out
}

// taken reports whether c, the best claim there is, holds. One older than
// what the local writer saw in the chain does not.
func (g *group) taken(c claim) bool {
	return c.epoch > g.held.Epoch || c.epoch == g.held.Epoch && c.epoch > 0 && !g.held.Sealed
}

func (m *Machine) gone(agent string) bool {
	p := m.peers[agent]
	return p != nil && p.last != nil && p.dead
}

// evaluate goes over every known group and says what to do about each.
func (m *Machine) evaluate() {
	now, live, claims := m.env.Now(), m.live(), m.claims()
	if running := m.running(live); !slices.Equal(running, m.known) {
		m.known, m.settled = running, now
	}
	groups := core.SortedKeys(m.groups)
	moves := m.moves(groups)
	for _, cg := range groups {
		g := m.groups[cg]
		c := claims[cg]
		winner := Winner(cg, live)
		if g.held.Serving {
			g.idling, g.released = false, false
			if c.epoch > g.held.Epoch && c.epoch > g.checked {
				g.checked = c.epoch
				m.order(Order{Action: Check, CG: cg, Epoch: c.epoch})
			}
			if winner == "" || winner == m.cfg.Agent || !g.named || g.busy || now < g.after {
				continue
			}
			if m.leaving {
				g.busy = true
				m.order(Order{Action: Hand, CG: cg, Successor: winner, Force: true})
			} else if moves > 0 && m.trusts(winner) && now-g.since >= m.cfg.MinDwell {
				moves--
				g.busy = true
				m.order(Order{Action: Hand, CG: cg, Successor: winner})
			}
			continue
		}
		if g.taken(c) {
			g.idling, g.released, g.refused, g.tries = false, false, false, 0
			continue
		}
		if !g.idling {
			g.idling, g.idle = true, now
		}
		if m.leaving || !m.alive() || g.busy || now < g.after {
			continue
		}
		// The agent the group belongs to may never have heard of it, or be
		// unable to take it. The next in line then steps in.
		wait := m.cfg.Lease * time.Duration(rank(cg, m.cfg.Agent, live))
		if !g.released && !g.held.Sealed && !m.gone(g.held.Owner) {
			wait += m.cfg.Lease
		}
		if now-g.idle < wait {
			continue
		}
		o := Order{Action: Take, CG: cg}
		if !g.refused {
			o.Spare = m.others(live)
		}
		g.busy = true
		m.order(o)
	}
}

// trusts reports whether agent looks fit to be given a group that is served
// well where it is: nobody came, went or restarted for a lease timeout, and
// it was seen alive just now. A heartbeat read now may be a listing old.
func (m *Machine) trusts(agent string) bool {
	return m.alive() && m.peers[agent].quiet == 0 && m.env.Now()-m.settled >= m.cfg.Lease+m.cfg.Listing*3/2
}

// moves is how many more groups may move to a better owner right now. A
// moving group stalls for a moment, so only a tenth of them do at once.
func (m *Machine) moves(groups []string) int {
	serving, busy := 0, 0
	for _, cg := range groups {
		if g := m.groups[cg]; g.held.Serving {
			serving++
			if g.busy {
				busy++
			}
		}
	}
	return max(1, serving/10) - busy
}

func (m *Machine) done(d Done) {
	g := m.group(d.CG)
	g.busy = false
	switch d.Code {
	case core.OK:
		g.tries, g.after = 0, 0
		return
	case core.NotOwner:
		// Lost to a live agent. Its heartbeat will claim the group; if none
		// does for a lease timeout, it does not know that it owns it.
		g.refused, g.released, g.idling = true, false, false
	default:
	}
	wait := min(m.cfg.Heartbeat<<min(g.tries, 16), 4*m.cfg.Lease)
	g.tries++
	g.after = m.env.Now() + m.jitter(wait)
}

func (m *Machine) locate(l Locate) Location {
	live := m.live()
	at := func(agent string) Location {
		loc := Location{Agent: agent}
		if p := m.peers[agent]; p != nil && p.last != nil {
			loc.Endpoint = p.last.Endpoint
		}
		return loc
	}
	if c, ok := m.claims()[l.CG]; ok && c.epoch > m.group(l.CG).held.Epoch {
		return at(c.agent)
	}
	if l.Owner != "" && l.Owner != m.cfg.Agent && !m.gone(l.Owner) {
		return at(l.Owner)
	}
	switch w := Winner(l.CG, live); w {
	case "":
		return at(l.Owner)
	case m.cfg.Agent:
		return Location{Agent: w, Endpoint: m.cfg.Endpoint, Self: true, Spare: m.others(live)}
	default:
		return at(w)
	}
}
