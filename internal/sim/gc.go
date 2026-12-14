package sim

import (
	"fmt"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Plants are bugs a run can turn on, so a campaign can show it finds them
// and a bundle can show it replays them. Production has none of them.
const (
	// PlantGCSkipsSlotCheck makes the GC treat an empty intent slot as
	// filled, so it deletes segments a late commit may still reference.
	PlantGCSkipsSlotCheck = "gc-skips-slot-check"
)

func Plants() []string { return []string{PlantGCSkipsSlotCheck} }

// GCConfig runs the simulated garbage collector during the active phase.
type GCConfig struct {
	// Every bounds the gap between passes. Zero turns the GC off.
	Every [2]time.Duration
	// Grace spares segments younger than this, as defense in depth.
	Grace time.Duration
}

func (c GCConfig) On() bool { return c.Every[1] > 0 }

// GC deletes orphan segments by the slot-filled rule, as the collector
// will: it lists seg/ to find candidates, reads each candidate's intents,
// and deletes it only if every intent slot holds a record and none of
// those records names it. A commit may name a segment only at one of its
// intent slots, so that is the only place a reference can be.
type GC struct {
	w       *World
	r       *Stream
	running bool
	// grace is the current pass's grace; eager passes use none.
	grace   time.Duration
	queue   []string
	deleted int
}

func newGC(w *World) *GC { return &GC{w: w, r: w.e.Stream("operator/gc")} }

func (g *GC) start() {
	cfg := g.w.cfg.Operator.GC
	for at := g.r.Between(cfg.Every[0], cfg.Every[1]); at < g.w.cfg.Active; at += g.r.Between(cfg.Every[0], cfg.Every[1]) {
		g.w.During(at, func() { g.pass(cfg.Grace) })
	}
}

func (g *GC) pass(grace time.Duration) {
	if g.running {
		return
	}
	g.running, g.grace, g.queue = true, grace, nil
	g.w.tr.Line("gc", "gc.pass").D("grace", grace).End()
	g.list("")
}

func (g *GC) list(after string) {
	g.w.st.Do("gc", core.StoreList{Prefix: "seg/", StartAfter: after, Max: 100}, func(r store.Result) {
		if r.Outcome != store.OK {
			g.done()
			return
		}
		keys := r.Keys()
		g.queue = append(g.queue, keys...)
		if r.Truncated && len(keys) > 0 {
			g.list(keys[len(keys)-1])
			return
		}
		g.next()
	})
}

func (g *GC) next() {
	if len(g.queue) == 0 {
		g.done()
		return
	}
	key := g.queue[0]
	g.queue = g.queue[1:]
	g.examine(key)
}

// done ends a pass. With gc.eager on, another pass with no grace may start
// at once, racing whatever commits are in flight.
func (g *GC) done() {
	g.running = false
	if !g.w.quiet && g.w.buggify("gc", env.SiteGCEager) {
		g.pass(0)
	}
}

func (g *GC) examine(key string) {
	g.w.st.Do("gc", core.StoreGet{Key: key}, func(r store.Result) {
		if r.Outcome != store.OK {
			g.next()
			return
		}
		h, _, err := format.DecodeSegmentHeader(r.Body)
		if err != nil || g.w.s.Wall().UnixMilli()-h.CreatedMs < g.grace.Milliseconds() {
			g.next()
			return
		}
		g.slots(key, h, 0, map[format.Intent]bool{}, false)
	})
}

// slots reads each intent slot in turn: filled records whether it holds a
// record, and named whether one of them references the segment.
func (g *GC) slots(key string, h format.SegmentHeader, i int, filled map[format.Intent]bool, named bool) {
	if i == len(h.Intents) {
		g.decide(key, h, filled, named)
		return
	}
	in := h.Intents[i]
	g.w.st.Do("gc", core.StoreGet{Key: format.LogKey(in.CG, in.Gen)}, func(r store.Result) {
		switch r.Outcome {
		case store.OK:
			filled[in] = true
			if c, err := format.DecodeCommit(r.Body); err != nil || references(c, key) {
				named = true
			}
		case store.NotFound:
			filled[in] = g.w.cfg.Plant == PlantGCSkipsSlotCheck
		default:
			g.next()
			return
		}
		g.slots(key, h, i+1, filled, named)
	})
}

func (g *GC) decide(key string, h format.SegmentHeader, filled map[format.Intent]bool, named bool) {
	if named || !gc.SlotsFilled(h, func(in format.Intent) bool { return filled[in] }) {
		g.next()
		return
	}
	g.w.tr.Line("gc", "gc.delete").S("key", key).End()
	g.w.st.Delete("gc", key, func(r store.Result) {
		if r.Outcome == store.OK {
			g.deleted++
		}
		g.next()
	})
}

func references(c *format.Commit, seg string) bool {
	for _, e := range c.Entries {
		if slices.ContainsFunc(e.Blocks, func(b format.BlockRef) bool { return b.Segment == seg }) {
			return true
		}
	}
	return false
}

// deleting is INV-10 at the moment a delete lands: the segment must not be
// named by a record at any of its intent slots, and none of those slots
// may be open, or a commit could still land there and reference it.
func (w *World) deleting(key string) {
	objs := w.st.Memory().Snapshot()
	raw, ok := objs[key]
	if !ok {
		return
	}
	h, _, err := format.DecodeSegmentHeader(raw)
	if err != nil {
		return
	}
	for _, in := range h.Intents {
		rec, ok := objs[format.LogKey(in.CG, in.Gen)]
		if !ok {
			w.violate("INV-10", fmt.Sprintf("%s deleted while its intent (%s, %d) was open", key, in.CG, in.Gen))
			continue
		}
		if c, err := format.DecodeCommit(rec); err == nil && references(c, key) {
			w.violate("INV-10", fmt.Sprintf("%s deleted while %s record %d references it", key, in.CG, in.Gen))
		}
	}
}
