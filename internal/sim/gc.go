package sim

import (
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// GCConfig runs garbage collections during the active phase.
type GCConfig struct {
	// Every bounds the gap between passes. Zero turns the GC off.
	Every [2]time.Duration
	// Grace spares segments younger than this, as defense in depth.
	Grace time.Duration
}

func (c GCConfig) On() bool { return c.Every[1] > 0 }

// maxPasses is how many collections may run at once: nothing keeps two
// operators, or two cron jobs, from starting one each.
const maxPasses = 2

// GC is the operator's collector process. Each pass is a new collector, as
// each run of the command is, and some die partway.
type GC struct {
	w       *World
	r       *Stream
	p       *Process
	passes  uint64
	running int
	deleted int
	// trimmed counts the deleted segments that once held live records.
	trimmed int
	// overlapped and died count passes that ran beside another, and those
	// that ended partway.
	overlapped, died int
}

func newGC(w *World) *GC {
	g := &GC{w: w, r: w.e.Stream("operator/gc"), p: NewProcess(w.s, "gc")}
	g.p.Wire(Wiring{Store: w.st, Trace: w.tr, Entropy: w.e, Alert: w.alert, Cost: w.cfg.Cost, Plant: env.Plant(w.cfg.Plant), Tell: g.told})
	return g
}

func (g *GC) start() {
	cfg := g.w.cfg.Operator.GC
	for at := g.r.Between(cfg.Every[0], cfg.Every[1]); at < g.w.cfg.Active; at += g.r.Between(cfg.Every[0], cfg.Every[1]) {
		g.w.During(at, func() { g.pass(cfg.Grace) })
	}
}

func (g *GC) pass(grace time.Duration) {
	if g.running == maxPasses {
		return
	}
	c, err := gc.New(gc.Config{Cluster: g.w.cfg.Cluster, Parallel: 1 + g.r.IntN(16), ListPage: 3 + g.r.IntN(200), Producers: g.w.cfg.Writer.Producers})
	if err != nil {
		panic(fmt.Sprintf("sim: %v", err))
	}
	if g.running > 0 {
		g.overlapped++
	}
	g.running++
	g.passes++
	g.w.tr.Line("gc", "gc.pass").D("grace", grace).End()
	name := "pass-" + strconv.FormatUint(g.passes, 10)
	g.p.Host(name, c).Call(gc.Collect{Grace: grace}, func(any) { g.done(name) })
	if g.r.Hit(Percent(10)) {
		g.w.s.After(g.r.Between(0, time.Second), func() {
			if g.p.Hosted(name) != nil {
				g.p.Unhost(name)
				g.running--
				g.died++
			}
		})
	}
}

// done ends a pass. With gc.eager on, another pass with no grace may start
// at once, racing whatever commits are in flight.
func (g *GC) done(name string) {
	g.p.Unhost(name)
	g.running--
	if !g.w.quiet && g.w.buggify("gc", env.SiteGCEager) {
		g.pass(0)
	}
}

func (g *GC) told(_ string, body any) {
	v, ok := body.(gc.Verdict)
	switch {
	case !ok:
	case v.Why.Goes() && !v.Failed:
		g.deleted++
		if v.Why == gc.Trimmed {
			g.trimmed++
		}
	case v.Why == gc.Open && g.w.cfg.Plant == PlantGCSkipsSlotCheck:
		g.w.tr.Line("gc", "gc.delete").S("key", v.Key).End()
		g.w.st.Do("gc", core.StoreDelete{Key: v.Key}, func(store.Result) { g.deleted++ })
	}
}

// references reports whether c names seg in an entry that counts.
func references(c *format.Commit, seg string, counts func(*format.Entry) bool) bool {
	return slices.ContainsFunc(c.Entries, func(e format.Entry) bool {
		return counts(&e) && slices.ContainsFunc(e.Blocks, func(b format.BlockRef) bool { return b.Segment == seg })
	})
}
