package liveness

import (
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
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
	beating     bool
	beatTimer   uint64
	// landed is when a heartbeat of ours was last known to be stored.
	landed time.Duration
	up     bool

	peers  map[string]*peer
	rounds uint64
	round  *round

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
)

type op struct {
	kind  opKind
	round uint64
	peer  string
	at    time.Duration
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
	return &Machine{cfg: cfg, ops: map[uint64]op{}, peers: map[string]*peer{}}, nil
}

func (m *Machine) Handle(ev core.Event, e env.Env) []core.Effect {
	m.env, m.out = e, nil
	switch ev := ev.(type) {
	case core.Start:
		ms := max(e.Wall().UnixMilli(), 0)
		m.incarnation = m.ulid(uint64(ms))
		m.beat()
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
	out := m.out
	m.env, m.out = nil, nil
	return out
}

func (m *Machine) request(req core.Request) {
	switch req.Body.(type) {
	case Look:
		m.emit(core.Reply{To: req.From, Body: m.view()})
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
		if r.Outcome == store.OK {
			// The time it was sent: how long the answer took must not count
			// as a sign of life.
			m.landed, m.up = o.at, true
		}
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
			m.beat()
		}
	case opRound:
		m.startRound()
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

// beat overwrites this agent's heartbeat, unless the last write is still on
// its way. A failed one is not retried: the next says the same and more.
func (m *Machine) beat() {
	m.beatTimer = m.after(m.jitter(m.cfg.Heartbeat), op{kind: opBeat})
	if m.beating {
		return
	}
	m.seq++
	h := &format.Heartbeat{
		Format: format.HeartbeatFormat, Cluster: m.cfg.Cluster, Agent: m.cfg.Agent, Incarnation: m.incarnation, Seq: m.seq,
		Endpoint: m.cfg.Endpoint,
	}
	raw, err := format.EncodeHeartbeat(h)
	if err != nil {
		m.emit(core.Alert{Code: core.AlertImpossible, Reason: fmt.Sprintf("bug: own heartbeat is invalid: %v", err)})
		return
	}
	m.beating = true
	id := m.ids.Next()
	m.ops[id] = op{kind: opBeatPut, at: m.env.Now()}
	m.emit(core.StorePut{ID: id, Key: format.AgentKey(m.cfg.Agent), Body: raw, Cond: store.Unconditional(), SHA256: format.SumSHA256(raw)})
}

// alive reports whether others can still see this agent's heartbeats.
func (m *Machine) alive() bool { return m.up && m.env.Now()-m.landed < m.cfg.Lease }

func (m *Machine) view() View {
	self := AgentView{Agent: m.cfg.Agent, Incarnation: m.incarnation, Endpoint: m.cfg.Endpoint, Seq: m.seq, State: Dead}
	if m.alive() {
		self.State = Live
	}
	v := View{Self: m.cfg.Agent, Agents: []AgentView{self}}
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
