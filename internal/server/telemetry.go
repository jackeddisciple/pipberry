package server

import (
	"slices"
	"sync/atomic"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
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

// telemetry is what an agent has to say about itself at /metrics.
type telemetry struct {
	appends  [numStages]*metrics.Histogram
	outcomes map[writer.Outcome]*atomic.Uint64
}

func newTelemetry() *telemetry {
	t := &telemetry{outcomes: map[writer.Outcome]*atomic.Uint64{}}
	for i := range t.appends {
		t.appends[i] = metrics.NewHistogram(metrics.Latencies...)
	}
	for _, o := range writer.Outcomes() {
		t.outcomes[o] = new(atomic.Uint64)
	}
	return t
}

// told takes what the machines of the agent tell it. It is called from the
// goroutines of all of them.
func (t *telemetry) told(body any) {
	if a, ok := body.(writer.Attempt); ok {
		t.outcomes[a.Outcome].Add(1)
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

// appended times an append that was committed. One that failed or was
// committed before says nothing about how long appends take.
func (t *telemetry) appended(r writer.Result, all time.Duration) {
	if r.Code != core.Committed || r.Attempt == nil {
		return
	}
	for s, took := range stagesOf(r, all) {
		if took >= 0 {
			t.appends[s].Observe(took)
		}
	}
}

// Metrics is the agent's own part of a scrape.
func (a *Agent) Metrics(w *metrics.Writer) {
	const appends, outcomes = "pipberry_append_latency_seconds", "pipberry_commit_outcomes_total"
	w.Histogram(appends, "Time committed appends spent in each stage, and all in all.")
	for s, h := range a.meters.appends {
		w.Distribution(appends, h, "stage", stage(s).String())
	}
	w.Counter(outcomes, "How tries to fill a slot of a log went.")
	for _, o := range writer.Outcomes() {
		w.Sample(outcomes, float64(a.meters.outcomes[o].Load()), "outcome", string(o))
	}
}

// scraped are the sources of a scrape, the agent's own first.
func (a *Agent) scraped(more []metrics.Source) []metrics.Source {
	return slices.Concat([]metrics.Source{a.Metrics}, more)
}
