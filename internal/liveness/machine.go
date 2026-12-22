package liveness

import (
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	DefaultHeartbeat = 2 * time.Second
	DefaultListing   = 5 * time.Second
	DefaultLease     = 10 * time.Second
	DefaultMinDwell  = 30 * time.Second
	// absentEvery is how many rounds pass between reads of an agent that is
	// gone, so one that is gone for good costs little.
	absentEvery = 4
)

type Config struct {
	Cluster, Agent string
	// Endpoint is where others reach this agent; empty if it serves no API.
	Endpoint string
	// Heartbeat is how often this agent says it is alive, Listing how often
	// it looks who else is.
	Heartbeat, Listing time.Duration
	// Lease is how long an agent may show no sign of life, on the clock of
	// the one watching, before it is presumed dead.
	Lease time.Duration
	// MinDwell is how long a group stays before it moves to a better owner.
	MinDwell time.Duration
	ListPage int
}

func (c Config) withDefaults() Config {
	if c.Heartbeat <= 0 {
		c.Heartbeat = DefaultHeartbeat
	}
	if c.Listing <= 0 {
		c.Listing = DefaultListing
	}
	if c.Lease <= 0 {
		c.Lease = max(DefaultLease, 2*c.Heartbeat)
	}
	if c.MinDwell < 0 {
		c.MinDwell = 0
	}
	if c.ListPage <= 0 || c.ListPage > store.MaxListKeys {
		c.ListPage = store.MaxListKeys
	}
	return c
}

// Machine is one agent's view of the cluster.
type Machine struct {
	cfg Config
	ids core.IDs
	ops map[uint64]op

	incarnation string
	seq         uint64
	// read: the heartbeat of the incarnation before was read, so it may be
	// replaced. It can be the last to name a group.
	read      bool
	beating   bool
	beatTimer uint64
	// news: the groups changed since the last heartbeat was sent.
	news, hurried bool
	// landed is when a heartbeat of ours was last known to be stored.
	landed time.Duration
	up     bool

	peers  map[string]*peer
	rounds uint64
	round  *round

	groups map[string]*group
	// known are the live processes as last evaluated, settled since when.
	known   []string
	settled time.Duration
	leaving bool
	leavers []core.ClientRef

	env env.Env
	out []core.Effect
}

type opKind uint8

const (
	opBeat opKind = iota + 1
	opBeatPut
	opRound
	opList
	opPeer
	opResume
)

type op struct {
	kind  opKind
	round uint64
	peer  string
	at    time.Duration
	// names are the groups in the heartbeat being written.
	names []string
}

// Look asks for the View.
type Look struct{}

type State string

const (
	Live State = "live"
	Dead State = "dead"
	// Leaving agents are shutting down and hand their groups over.
	Leaving State = "leaving"
)

// View is what an agent knows of the cluster, itself included.
type View struct {
	Self   string
	Agents []AgentView
	Groups []GroupView
}

// GroupView is a group by the highest epoch anyone claims it at.
type GroupView struct {
	CG, Owner string
	Epoch     uint64
	// Assigned is the agent the group belongs on.
	Assigned string
}

type AgentView struct {
	Agent, Incarnation, Endpoint string
	Seq                          uint64
	State                        State
	Owned                        []format.OwnedGroup
}

func New(cfg Config) (*Machine, error) {
	cfg = cfg.withDefaults()
	for _, id := range []string{cfg.Cluster, cfg.Agent} {
		if err := format.ValidateID(id); err != nil {
			return nil, fmt.Errorf("liveness: %w", err)
		}
	}
	if cfg.Endpoint != "" {
		if err := format.ValidateEndpoint(cfg.Endpoint); err != nil {
			return nil, fmt.Errorf("liveness: %w", err)
		}
	}
	if cfg.Lease < 2*cfg.Heartbeat {
		return nil, fmt.Errorf("liveness: a lease timeout of %v leaves no room for a missed heartbeat, sent every %v", cfg.Lease, cfg.Heartbeat)
	}
	return &Machine{cfg: cfg, ops: map[uint64]op{}, peers: map[string]*peer{}, groups: map[string]*group{}}, nil
}

func (m *Machine) Handle(ev core.Event, e env.Env) []core.Effect {
	m.env, m.out = e, nil
	switch ev := ev.(type) {
	case core.Start:
		ms := max(e.Wall().UnixMilli(), 0)
		m.incarnation = m.ulid(uint64(ms))
		m.resume()
		m.beatTimer = m.after(m.jitter(m.cfg.Heartbeat), op{kind: opBeat})
		m.startRound()
	case core.Request:
		m.request(ev)
	case core.StoreResult:
		if o, ok := m.ops[ev.ID]; ok {
			delete(m.ops, ev.ID)
			m.stored(o, ev)
		}
	case core.TimerFired:
		if o, ok := m.ops[ev.ID]; ok {
			delete(m.ops, ev.ID)
			m.fired(ev.ID, o)
		}
	}
	m.leave()
	out := m.out
	m.env, m.out = nil, nil
	return out
}

func (m *Machine) request(req core.Request) {
	switch b := req.Body.(type) {
	case ownership.Holding:
		m.holding(b)
	case Done:
		m.done(b)
		m.evaluate()
	case Locate:
		m.emit(core.Reply{To: req.From, Body: m.locate(b)})
	case Look:
		m.emit(core.Reply{To: req.From, Body: m.view()})
	case Leave:
		m.leavers = append(m.leavers, req.From)
		if !m.leaving {
			m.leaving, m.news = true, true
			m.evaluate()
			m.beat()
		}
	default:
		if req.From != 0 {
			m.emit(core.Reply{To: req.From, Body: fmt.Errorf("liveness: unknown request %T", req.Body)})
		}
	}
}

func (m *Machine) stored(o op, r core.StoreResult) {
	switch o.kind {
	case opBeatPut:
		m.beating = false
		if r.Outcome != store.OK {
			// Not retried: the next heartbeat says the same and more.
			m.news = true
			return
		}
		// The time it was sent: how long the answer took must not count as a
		// sign of life.
		m.landed, m.up = o.at, true
		for _, cg := range o.names {
			m.group(cg).named = true
		}
		if m.news {
			m.changed()
		}
		if m.leaving {
			m.evaluate()
		}
	case opResume:
		m.resumed(r)
	case opList:
		m.listed(o, r)
	case opPeer:
		m.peerRead(o, r)
	case opBeat, opRound:
	}
}

func (m *Machine) fired(id uint64, o op) {
	switch o.kind {
	case opBeat:
		if id == m.beatTimer {
			m.hurried = false
			m.beat()
		}
	case opRound:
		m.startRound()
	case opResume:
		m.resume()
	case opBeatPut, opList, opPeer:
	}
}

func (m *Machine) emit(eff core.Effect) { m.out = append(m.out, eff) }

func (m *Machine) after(d time.Duration, o op) uint64 {
	id := m.ids.Next()
	m.ops[id] = o
	m.emit(core.SetTimer{ID: id, After: d})
	return id
}

// jitter is d give or take a tenth, so agents started together drift apart.
func (m *Machine) jitter(d time.Duration) time.Duration {
	return d - d/10 + time.Duration(m.env.Rand().Int64N(int64(d/5)+1))
}

func (m *Machine) ulid(ms uint64) string {
	r := m.env.Rand()
	var entropy [10]byte
	a, b := r.Uint64(), r.Uint64()
	for i := range 8 {
		entropy[i] = byte(a >> (8 * i))
	}
	entropy[8], entropy[9] = byte(b), byte(b>>8)
	return format.NewULID(ms, entropy)
}

// resume reads the heartbeat an earlier incarnation left, before the first
// of this one replaces it: the groups it lists are worth opening at once.
func (m *Machine) resume() {
	id := m.ids.Next()
	m.ops[id] = op{kind: opResume}
	m.emit(core.StoreGet{ID: id, Key: format.AgentKey(m.cfg.Agent)})
}

func (m *Machine) resumed(r core.StoreResult) {
	if r.Outcome != store.OK && r.Outcome != store.NotFound {
		m.after(m.jitter(m.cfg.Heartbeat/4), op{kind: opResume})
		return
	}
	if r.Outcome == store.OK {
		h, err := format.DecodeHeartbeat(r.Body)
		if err == nil && h.Cluster == m.cfg.Cluster && h.Agent == m.cfg.Agent && h.Incarnation != m.incarnation {
			for _, o := range h.Owned {
				m.group(o.CG)
				m.order(Order{Action: Open, CG: o.CG})
			}
			for _, cg := range h.Free {
				m.group(cg)
			}
		}
	}
	m.read = true
	m.beat()
}

// changed sends the next heartbeat soon rather than when it is due, but
// lets changes that come together share one.
func (m *Machine) changed() {
	m.news = true
	switch {
	case m.leaving:
		m.beat()
	case !m.hurried:
		m.hurried = true
		m.beatTimer = m.after(m.cfg.Heartbeat/8, op{kind: opBeat})
	}
}

// leave answers Leave once nothing is left to say or hand over.
func (m *Machine) leave() {
	if len(m.leavers) == 0 || m.news || m.beating {
		return
	}
	if len(m.live()) > 0 {
		for _, g := range m.groups { //pipberry:orderless any serving group will do
			if g.held.Serving {
				return
			}
		}
	}
	for _, to := range m.leavers {
		m.emit(core.Reply{To: to, Body: Left{}})
	}
	m.leavers = nil
}

// beat overwrites this agent's heartbeat, unless the last write is still on
// its way.
func (m *Machine) beat() {
	m.beatTimer = m.after(m.jitter(m.cfg.Heartbeat), op{kind: opBeat})
	if m.beating || !m.read {
		return
	}
	m.news, m.hurried = false, false
	m.seq++
	h := &format.Heartbeat{
		Format: format.HeartbeatFormat, Cluster: m.cfg.Cluster, Agent: m.cfg.Agent, Incarnation: m.incarnation, Seq: m.seq,
		Endpoint: m.cfg.Endpoint, Leaving: m.leaving,
	}
	claims := m.claims()
	var names []string
	for _, cg := range core.SortedKeys(m.groups) {
		if g := m.groups[cg]; g.held.Serving {
			names = append(names, cg)
			h.Owned = append(h.Owned, format.OwnedGroup{CG: cg, Epoch: g.held.Epoch})
		} else if !g.taken(claims[cg]) {
			h.Free = append(h.Free, cg)
		}
	}
	raw, err := format.EncodeHeartbeat(h)
	if err != nil {
		m.emit(core.Alert{Code: core.AlertImpossible, Reason: fmt.Sprintf("bug: own heartbeat is invalid: %v", err)})
		return
	}
	m.beating = true
	id := m.ids.Next()
	m.ops[id] = op{kind: opBeatPut, at: m.env.Now(), names: names}
	m.emit(core.StorePut{ID: id, Key: format.AgentKey(m.cfg.Agent), Body: raw, Cond: store.Unconditional(), SHA256: format.SumSHA256(raw)})
}

// alive reports whether others can still see this agent's heartbeats.
func (m *Machine) alive() bool { return m.up && m.env.Now()-m.landed < m.cfg.Lease }

func (m *Machine) view() View {
	self := AgentView{Agent: m.cfg.Agent, Incarnation: m.incarnation, Endpoint: m.cfg.Endpoint, Seq: m.seq, State: Dead}
	switch {
	case m.alive() && m.leaving:
		self.State = Leaving
	case m.alive():
		self.State = Live
	}
	claims, live := m.claims(), m.live()
	groups := make([]GroupView, 0, len(m.groups))
	for _, cg := range core.SortedKeys(m.groups) {
		g := m.groups[cg]
		v := GroupView{CG: cg, Assigned: Winner(cg, live), Owner: claims[cg].agent, Epoch: claims[cg].epoch}
		if g.held.Serving {
			self.Owned = append(self.Owned, format.OwnedGroup{CG: cg, Epoch: g.held.Epoch})
		}
		if g.held.Epoch >= v.Epoch {
			v.Owner, v.Epoch = g.held.Owner, g.held.Epoch
		}
		groups = append(groups, v)
	}
	v := View{Self: m.cfg.Agent, Agents: []AgentView{self}, Groups: groups}
	for _, id := range core.SortedKeys(m.peers) {
		if p := m.peers[id]; p.last != nil {
			v.Agents = append(v.Agents, AgentView{
				Agent: id, Incarnation: p.last.Incarnation, Endpoint: p.last.Endpoint, Seq: p.last.Seq, State: p.state(), Owned: p.last.Owned,
			})
		}
	}
	slices.SortFunc(v.Agents, func(a, b AgentView) int {
		if a.Agent < b.Agent {
			return -1
		}
		return 1
	})
	return v
}
