package server

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/ownership"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/metrics"
)

type stage uint8

const (
	// stageWait is until the batch is full or due and has a slot.
	stageWait stage = iota
	// stageSegment is until its blocks are stored. Inline ones skip it.
	stageSegment
	// stageCommit is until the store has the record, with the wait for the
	// commit before it.
	stageCommit
	// stageReadBack is from the first look at a slot whose create got no clear
	// answer until it is decided.
	stageReadBack
	// stageAll is what the client waited for, from request to answer.
	stageAll
	numStages
)

func (s stage) String() string {
	return [numStages]string{"wait", "segment", "commit", "readback", "all"}[s]
}

// Why an agent stopped serving a group.
const (
	steppedFenced  = "fenced"
	steppedHandoff = "handoff"
	steppedHalted  = "halted"
)

var (
	takeoverReasons = []format.ChangeReason{format.ReasonTakeover, format.ReasonHandoff}
	stepdownReasons = []string{steppedFenced, steppedHandoff, steppedHalted}
	readModes       = []reader.Mode{reader.Cached, reader.Fresh}
	refusals        = []connect.Code{connect.CodeUnauthenticated, connect.CodePermissionDenied, connect.CodeResourceExhausted}
	appendCodes     = []core.Code{core.Committed, core.Duplicate, core.NotOwner, core.UnknownResult, core.Unavailable, core.OutOfOrderSequence, core.UnknownProducer, core.InvalidRequest, core.TopicNotFound}
)

// telemetry is what an agent has to say about itself at /metrics.
type telemetry struct {
	self     string
	results  map[core.Code]*atomic.Uint64
	gaveUp   atomic.Uint64
	appends  [numStages]*metrics.Histogram
	fetches  map[reader.Mode]*metrics.Histogram
	outcomes map[writer.Outcome]*atomic.Uint64
	alerts   map[core.AlertCode]*atomic.Uint64
	refused  map[connect.Code]*atomic.Uint64

	mu     sync.Mutex
	groups map[string]*groupMeters
}

type groupMeters struct {
	at        writer.Standing
	held      ownership.Holding
	takeovers map[format.ChangeReason]uint64
	stepdowns map[string]uint64
}

func newTelemetry(self string) *telemetry {
	t := &telemetry{self: self, results: map[core.Code]*atomic.Uint64{}, fetches: map[reader.Mode]*metrics.Histogram{}, outcomes: map[writer.Outcome]*atomic.Uint64{}, alerts: map[core.AlertCode]*atomic.Uint64{}, refused: map[connect.Code]*atomic.Uint64{}, groups: map[string]*groupMeters{}}
	for i := range t.appends {
		t.appends[i] = metrics.NewHistogram(metrics.Latencies...)
	}
	for _, c := range appendCodes {
		t.results[c] = new(atomic.Uint64)
	}
	for _, m := range readModes {
		t.fetches[m] = metrics.NewHistogram(metrics.Latencies...)
	}
	for _, o := range writer.Outcomes() {
		t.outcomes[o] = new(atomic.Uint64)
	}
	for _, c := range core.AlertCodes() {
		t.alerts[c] = new(atomic.Uint64)
	}
	for _, c := range refusals {
		t.refused[c] = new(atomic.Uint64)
	}
	return t
}

// refuse counts a request turned away for its token.
func (t *telemetry) refuse(c connect.Code) { t.refused[c].Add(1) }

func (t *telemetry) group(cg string) *groupMeters {
	g := t.groups[cg]
	if g == nil {
		g = &groupMeters{takeovers: map[format.ChangeReason]uint64{}, stepdowns: map[string]uint64{}}
		t.groups[cg] = g
	}
	return g
}

// told takes what the machines of the agent tell it. It is called from the
// goroutines of all of them. before is where the group was, if this is news
// about that.
func (t *telemetry) told(body any) (before writer.Standing) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch b := body.(type) {
	case writer.Standing:
		g := t.group(b.CG)
		before, g.at = g.at, b
	case writer.Attempt:
		t.outcomes[b.Outcome].Add(1)
		if b.Kind == format.KindEpochChange && (b.Outcome == writer.Committed || b.Outcome == writer.ReadBackOurs) {
			t.group(b.CG).takeovers[b.Reason]++
		}
	case ownership.Holding:
		g := t.group(b.CG)
		if g.held.Serving && !b.Serving {
			g.stepdowns[t.stepped(b, g.held.Epoch)]++
		}
		g.held = b
	}
	return before
}

// serves tells whether the agent has the group, by what its writer said last.
func (t *telemetry) serves(cg string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	g := t.groups[cg]
	return g != nil && g.held.Serving
}

func (t *telemetry) stepped(now ownership.Holding, epoch uint64) string {
	switch {
	case now.Epoch != epoch || now.Owner != t.self:
		return steppedFenced
	case now.Sealed:
		return steppedHandoff
	default:
		return steppedHalted
	}
}

// stagesOf is how long each stage of an append took. One it did not go
// through is negative.
func stagesOf(r writer.Result, all time.Duration) [numStages]time.Duration {
	a, sent := r.Attempt, r.Attempt.Decided
	out := [numStages]time.Duration{stageWait: a.Sealed - r.Accepted, stageSegment: -1, stageReadBack: -1, stageAll: all}
	if a.Segment != "" {
		out[stageSegment] = a.Stored - a.Sealed
	}
	if a.ReadBack > 0 {
		out[stageReadBack], sent = a.Decided-a.ReadBack, a.ReadBack
	}
	out[stageCommit] = sent - a.Stored
	return out
}

// appended counts an append, and times it if it was committed. One that failed
// or was committed before says nothing about how long appends take. With an
// error nobody was there any more to hear the answer.
func (t *telemetry) appended(r writer.Result, err error, all time.Duration) {
	if err != nil {
		t.gaveUp.Add(1)
		return
	}
	if n := t.results[r.Code]; n != nil {
		n.Add(1)
	}
	if r.Code != core.Committed || r.Attempt == nil {
		return
	}
	for s, took := range stagesOf(r, all) {
		if took >= 0 {
			t.appends[s].Observe(took)
		}
	}
}

// fetched times a fetch that brought records, without what it waited for them
// to be there. A poll of an idle partition says nothing about reading.
func (t *telemetry) fetched(mode reader.Mode, r reader.Result, all time.Duration) {
	if h := t.fetches[mode]; h != nil && r.Code == core.OK && len(r.Records) > 0 {
		h.Observe(all - r.Waited)
	}
}

// Metrics is the agent's own part of a scrape.
func (a *Agent) Metrics(w *metrics.Writer) {
	about(w, a.ID(), a.Cluster(), a.Version())
	a.meters.write(w)
	a.buffers(w)
	a.members(w)
}

func about(w *metrics.Writer, agent, cluster, version string) {
	const name = "pipberry_agent_info"
	w.Gauge(name, "Which agent this is. Always 1.")
	w.Sample(name, 1, "agent", agent, "cluster", cluster, "version", version)
}

func (t *telemetry) write(w *metrics.Writer) {
	const results, appends, outcomes, alerts = "pipberry_appends_total", "pipberry_append_latency_seconds", "pipberry_commit_outcomes_total", "pipberry_alerts_total"
	w.Counter(results, "Appends by what the client heard.")
	for _, c := range appendCodes {
		w.Sample(results, float64(t.results[c].Load()), "result", strings.ToLower(c.String()))
	}
	w.Sample(results, float64(t.gaveUp.Load()), "result", "gave_up")
	w.Histogram(appends, "Time committed appends spent in each stage, and all in all.")
	for s, h := range t.appends {
		w.Distribution(appends, h, "stage", stage(s).String())
	}
	const fetches = "pipberry_fetch_latency_seconds"
	w.Histogram(fetches, "Time fetches took that brought records, without the wait for new ones.")
	for _, m := range readModes {
		w.Distribution(fetches, t.fetches[m], "mode", m.String())
	}
	w.Counter(outcomes, "How tries to fill a slot of a log went.")
	for _, o := range writer.Outcomes() {
		w.Sample(outcomes, float64(t.outcomes[o].Load()), "outcome", string(o))
	}
	w.Counter(alerts, "What an operator has to look at. The log says more.")
	for _, c := range core.AlertCodes() {
		w.Sample(alerts, float64(t.alerts[c].Load()), "code", string(c))
	}
	const refused = "pipberry_refused_calls_total"
	w.Counter(refused, "Requests turned away for their token.")
	for _, c := range refusals {
		w.Sample(refused, float64(t.refused[c].Load()), "reason", c.String())
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	cgs := core.SortedKeys(t.groups)
	each := func(add func(cg string, g *groupMeters)) {
		for _, cg := range cgs {
			add(cg, t.groups[cg])
		}
	}
	const state, head, epoch = "pipberry_group_state", "pipberry_head_generation", "pipberry_epoch"
	w.Gauge(state, "What the agent does with a group: 1 for the state it is in.")
	each(func(cg string, g *groupMeters) {
		if g.at.Phase != "" {
			w.Sample(state, 1, "cg", cg, "state", g.at.Phase)
		}
	})
	// Only an owner knows how far a log is.
	w.Gauge(head, "The newest generation of a group, from its owner.")
	each(func(cg string, g *groupMeters) {
		if g.held.Serving {
			w.Sample(head, float64(g.at.Head), "cg", cg)
		}
	})
	w.Gauge(epoch, "The epoch of a group, from its owner.")
	each(func(cg string, g *groupMeters) {
		if g.held.Serving {
			w.Sample(epoch, float64(g.at.Epoch), "cg", cg)
		}
	})
	const takeovers, stepdowns = "pipberry_takeovers_total", "pipberry_stepdowns_total"
	w.Counter(takeovers, "Times the agent took a group over, from an owner that was gone or by handoff.")
	each(func(cg string, g *groupMeters) {
		for _, r := range takeoverReasons {
			w.Sample(takeovers, float64(g.takeovers[r]), "cg", cg, "reason", string(r))
		}
	})
	w.Counter(stepdowns, "Times the agent stopped serving a group.")
	each(func(cg string, g *groupMeters) {
		for _, r := range stepdownReasons {
			w.Sample(stepdowns, float64(g.stepdowns[r]), "cg", cg, "reason", r)
		}
	})
}

func (a *Agent) buffers(w *metrics.Writer) {
	held := map[string]int64{}
	a.mu.Lock()
	for cg, g := range a.groups {
		select {
		case <-g.ready:
			if g.writer != nil {
				held[cg] = g.writer.Buffered()
			}
		default:
		}
	}
	a.mu.Unlock()
	group, agent := a.rt.Caps()
	writeBuffers(w, a.rt.Buffered(), held, group, agent)
}

func writeBuffers(w *metrics.Writer, all int64, held map[string]int64, groupCap, agentCap int64) {
	const name, limit = "pipberry_buffer_bytes", "pipberry_buffer_limit_bytes"
	w.Gauge(name, "Bytes of appends without an answer yet.")
	w.Sample(name, float64(all), "scope", "agent")
	for _, cg := range core.SortedKeys(held) {
		w.Sample(name, float64(held[cg]), "scope", "group", "cg", cg)
	}
	w.Gauge(limit, "How many of them there may be. Past that appends are refused.")
	w.Sample(limit, float64(agentCap), "scope", "agent")
	w.Sample(limit, float64(groupCap), "scope", "group")
}

type clusterCount struct{ live, leaving, dead, owned, free int }

// members counts the cluster as this agent knows it. One that died says
// nothing about its groups any more, so the others do.
func (a *Agent) members(w *metrics.Writer) {
	if a.liveness() == nil {
		return
	}
	ctx, cancel := context.WithTimeout(a.ctx, time.Second)
	defer cancel()
	v, err := a.Members(ctx)
	if err != nil {
		return
	}
	var n clusterCount
	up := map[string]bool{}
	for _, m := range v.Agents {
		up[m.Agent] = m.State != liveness.Dead
		switch m.State {
		case liveness.Live:
			n.live++
		case liveness.Leaving:
			n.leaving++
		case liveness.Dead:
			n.dead++
		}
	}
	for _, g := range v.Groups {
		if up[g.Owner] {
			n.owned++
		} else {
			n.free++
		}
	}
	writeMembers(w, n)
}

func writeMembers(w *metrics.Writer, n clusterCount) {
	const agents, groups = "pipberry_cluster_agents", "pipberry_cluster_groups"
	w.Gauge(agents, "Agents this one knows of.")
	w.Sample(agents, float64(n.live), "state", string(liveness.Live))
	w.Sample(agents, float64(n.leaving), "state", string(liveness.Leaving))
	w.Sample(agents, float64(n.dead), "state", string(liveness.Dead))
	w.Gauge(groups, "Groups this agent knows of, by whether one that is up owns them.")
	w.Sample(groups, float64(n.owned), "owned", "true")
	w.Sample(groups, float64(n.free), "owned", "false")
}

// scraped are the sources of a scrape, the agent's own first.
func (a *Agent) scraped(more []metrics.Source) []metrics.Source {
	return slices.Concat([]metrics.Source{a.Metrics}, more)
}
