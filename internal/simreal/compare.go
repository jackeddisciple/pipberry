package simreal

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Slack is how many times apart the two sides may be. It was set before
// anything was compared.
const Slack = 2.0

// Row is one scenario over all its seeds, on both sides.
type Row struct {
	ID, Name  string
	Sim, Real Side
}

// Compare runs seeds 1 to n of sc on both sides, one after the other so
// that they do not slow each other down. open names a fresh prefix.
func Compare(ctx context.Context, sc sim.Scenario, cal *sim.Calibration, n, stretch int, open func(run string) func(context.Context) (store.Store, error)) (Row, error) {
	row := Row{ID: sc.ID, Name: sc.Name}
	fast, err := sc.Calibrated(cal)
	if err != nil {
		return row, err
	}
	for seed := uint64(1); seed <= uint64(n); seed++ {
		s, err := Simulate(Workload(fast, seed, stretch))
		if err != nil {
			return row, fmt.Errorf("simulator: %w", err)
		}
		r, err := Real(ctx, Workload(sc, seed, stretch), open(fmt.Sprintf("%s-%d", sc.Name, seed)))
		if err != nil {
			return row, fmt.Errorf("real store, seed %d: %w", seed, err)
		}
		if s.Batches != r.Batches || r.Acked != r.Batches || s.Acked != s.Batches {
			return row, fmt.Errorf("seed %d: %d of %d batches acknowledged in the simulator, %d of %d on the real store", seed, s.Acked, s.Batches, r.Acked, r.Batches)
		}
		row.Sim.add(s)
		row.Real.add(r)
	}
	return row, nil
}

type line struct {
	what      string
	sim, real float64
	text      func(float64) string
	// judged lines have to agree within Slack.
	judged bool
}

func (r Row) lines() []line {
	ms := func(v float64) string { return fmt.Sprintf("%.1f ms", v) }
	count := func(v float64) string { return fmt.Sprintf("%.0f", v) }
	secs := func(v float64) string { return fmt.Sprintf("%.1f s", v) }
	wait := func(s Side, q int) float64 { return float64(s.Quantile(q)) / float64(time.Millisecond) }
	total := func(s Side) float64 { return float64(s.Sent.Total()) }
	return []line{
		{"wait for an ack, median", wait(r.Sim, 500), wait(r.Real, 500), ms, true},
		{"wait for an ack, p90", wait(r.Sim, 900), wait(r.Real, 900), ms, false},
		{"wait for an ack, p99", wait(r.Sim, 990), wait(r.Real, 990), ms, true},
		{"commits", float64(r.Sim.Commits), float64(r.Real.Commits), count, true},
		{"requests", total(r.Sim), total(r.Real), count, true},
		{"requests refused with 503", float64(r.Sim.Throttled), float64(r.Real.Throttled), count, false},
		{"time to the last ack", r.Sim.Took.Seconds(), r.Real.Took.Seconds(), secs, false},
	}
}

// ratio is real over simulated.
func (l line) ratio() float64 {
	if l.sim == 0 {
		return 0
	}
	return l.real / l.sim
}

func (l line) close() bool { return l.ratio() <= Slack && l.ratio() >= 1/Slack }

// Close reports whether every judged number agrees.
func (r Row) Close() bool {
	for _, l := range r.lines() {
		if l.judged && !l.close() {
			return false
		}
	}
	return true
}

const intro = `# Simulator against a real store

The same clients and agents run twice: in the simulator, on a store as fast as the provider lab
measured ` + "`%s`" + ` (suites %s, %s), and as real agents in one process on the real store. The
simulator was given the latency of single requests and nothing about these runs. The median and
p99 wait, the commits and the requests have to agree within %.0f times, a limit set before the first
comparison. Written by ` + "`make sim-real`" + ` on %s.

- A scenario's latency spikes and 503 bursts are put in front of the real store at the same times.
  A spike of 40 adds 39 times what requests of the same run take in calm times, not of what the
  request itself took: in a spike the store is nearly idle, and an idle local MinIO is slower.
- Slow agents are left out, because nobody can slow a real processor down on cue. Every partition
  is a commit group of its own, which is all that real agents support so far.
- Refusals are not judged. They come in storms, when a consumer catches up during a burst, and two
  runs of the same seeds on the real store can differ several times over.

`

// Write renders the rows as markdown. on names the machine and the day.
func Write(w io.Writer, cal *sim.Calibration, on string, seeds, stretch int, rows []Row) {
	fmt.Fprintf(w, intro, cal.Provider, cal.SuiteRevision, cal.Date, Slack, on)
	for _, r := range rows {
		fmt.Fprintf(w, "## %s %s\n\n%d batches over %d seeds, with producers sending %d times what the scenario says to last until\nits faults arrive.\n\n", r.ID, r.Name, r.Sim.Batches, seeds, stretch)
		fmt.Fprint(w, "| | Simulator | Real store | Real / simulated | |\n|---|---:|---:|---:|---|\n")
		for _, l := range r.lines() {
			ratio, verdict := "", ""
			if l.sim > 0 {
				ratio = fmt.Sprintf("%.2f", l.ratio())
			}
			if l.judged {
				verdict = "agrees"
				if !l.close() {
					verdict = "**off**"
				}
			}
			fmt.Fprintf(w, "| %s | %s | %s | %s | %s |\n", l.what, l.text(l.sim), l.text(l.real), ratio, verdict)
		}
		fmt.Fprintln(w)
	}
}
