package recovery

import (
	"fmt"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
)

// Recover asks for the group's state as of a head confirmed after the
// request arrived.
type Recover struct{}

// Machine answers Recover requests with cold runs. Requests that arrive
// during a run wait for the next one, so no answer is older than its request.
type Machine struct {
	cfg     Config
	ids     core.IDs
	run     *Run
	serving []core.ClientRef
	queued  []core.ClientRef
}

func New(cfg Config) (*Machine, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Machine{cfg: cfg}, nil
}

func (m *Machine) Handle(ev core.Event, e env.Env) []core.Effect {
	var out []core.Effect
	switch ev := ev.(type) {
	case core.Request:
		if _, ok := ev.Body.(Recover); !ok {
			return []core.Effect{core.Reply{To: ev.From, Body: Result{Code: core.InvalidRequest, Reason: fmt.Sprintf("recovery takes Recover, not %T", ev.Body)}}}
		}
		m.queued = append(m.queued, ev.From)
	case core.StoreResult:
		if m.run != nil && m.run.Owns(ev.ID) {
			out = m.run.Handle(ev, e)
		}
	case core.TimerFired:
		if m.run != nil && m.run.Owns(ev.ID) {
			out = m.run.Handle(ev, e)
		}
	}
	return append(out, m.advance(e)...)
}

func (m *Machine) advance(e env.Env) []core.Effect {
	var out []core.Effect
	for {
		if m.run != nil {
			res, done := m.run.Done()
			if !done {
				return out
			}
			for _, to := range m.serving {
				r := *res
				r.State, r.Delta = res.State.Clone(), res.Delta.Clone()
				out = append(out, core.Reply{To: to, Body: r})
			}
			m.run, m.serving = nil, nil
		}
		if len(m.queued) == 0 {
			return out
		}
		var effects []core.Effect
		m.serving, m.queued = m.queued, nil
		m.run, effects = Start(m.cfg, nil, &m.ids, e)
		out = append(out, effects...)
	}
}
