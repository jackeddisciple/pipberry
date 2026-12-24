package sim

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// Tolerated are the alerts a run may raise without failing: each reports
// a fault the core handled, never a broken rule.
var Tolerated = []core.AlertCode{core.AlertUncertain, core.AlertBudget, core.AlertCorruptCheckpoint}

// checker checks a finished run against the store's final contents. Where
// they are what the watcher saw land, its ledger stands; a group whose
// objects changed or vanished since is replayed from the bucket.
type checker struct {
	w *World
	b coretest.Bucket
	// keys are the bucket's, sorted; logs and ckpts are each group's.
	keys        []string
	logs, ckpts map[string][]string
	from        map[string]*ledger
	blamed      map[string]bool
	takeovers   int
	out         []Violation
}

// check runs the end-of-run invariants over b, the store's final
// contents, and over what clients and machines saw during the run.
func (w *World) check(b coretest.Bucket) []Violation {
	c := &checker{w: w, b: b, keys: core.SortedKeys(b), logs: map[string][]string{}, ckpts: map[string][]string{}, from: map[string]*ledger{}, blamed: maps.Clone(w.watch.blamed)}
	for _, key := range c.keys {
		rest, ok := strings.CutPrefix(key, "cg/")
		if !ok {
			continue
		}
		switch cg, kind, _ := strings.Cut(rest, "/"); {
		case strings.HasPrefix(kind, "log/"):
			c.logs[cg] = append(c.logs[cg], key)
		case strings.HasPrefix(kind, "ckpt/"):
			c.ckpts[cg] = append(c.ckpts[cg], key)
		}
	}
	for _, cg := range w.groups() {
		c.group(cg)
	}
	c.acks()
	c.reads()
	c.checkOffsets()
	c.checkTopics()
	c.alerts()
	w.takeovers = c.takeovers
	return c.out
}

func (c *checker) fail(inv, f string, args ...any) { c.report(inv, fmt.Sprintf(f, args...)) }

func (c *checker) report(inv, detail string) {
	c.out = append(c.out, Violation{Invariant: inv, Detail: detail, At: c.w.s.Now()})
}

func (w *World) groups() []string {
	var out []string
	for _, t := range w.topics() {
		for p := uint32(0); p < t.Partitions; p += max(t.CGSize, 1) {
			out = append(out, t.group(p))
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// intact reports whether the bucket still holds g's records as they
// landed, no others, and every segment they reference that the collector
// was not free to take.
func (c *checker) intact(g *groupLedger) bool {
	if g == nil || !c.records(g) {
		return false
	}
	for i := range g.raws {
		if g.recs[i] == nil {
			continue
		}
		for _, e := range g.recs[i].Entries {
			for _, blk := range e.Blocks {
				if _, gone := c.w.watch.gone[blk.Segment]; gone || blk.IsInline() {
					continue
				}
				if seg, ok := c.b[blk.Segment]; !ok || !bytes.Equal(seg, c.w.watch.segs[blk.Segment]) {
					return false
				}
			}
		}
	}
	return true
}

// object reads a segment as it was: replay needs what was trimmed too.
func (c *checker) object(key string) ([]byte, bool) {
	if raw, ok := c.w.watch.gone[key]; ok {
		return raw, true
	}
	raw, ok := c.b[key]
	return raw, ok
}

// group settles cg's chain, then checks live writers and checkpoints
// against it at their heads.
func (c *checker) group(cg string) {
	l := c.w.watch.l
	if g := l.groups[cg]; g == nil || !g.broken && !c.intact(g) {
		l = newLedger(l.rules, c.object, c.report)
		for gen := uint64(1); ; gen++ {
			raw, ok := c.b[format.LogKey(cg, gen)]
			if !ok {
				break
			}
			l.record(cg, gen, raw)
		}
	}
	c.from[cg] = l
	g := l.group(cg)
	c.takeovers += g.takeovers
	if g.broken {
		return
	}
	head := uint64(len(g.recs))
	if head == 0 {
		c.fail("INV-15", "%s never got a genesis", cg)
	}
	for _, key := range c.logs[cg] {
		if _, gen, err := format.ParseLogKey(key); err != nil || gen > head {
			c.fail("INV-08", "%s is detached from a chain that ends at %d", key, head)
		}
	}
	for _, a := range c.w.agents {
		wr := a.Writer(cg)
		if wr == nil {
			continue
		}
		st := wr.State()
		if ph, _ := wr.Phase(); ph == "halted" || st.Head() == 0 || ph == "fenced" && c.w.watch.pruned[cg].misled(st) {
			continue
		}
		if why := l.agrees(cg, st.Head(), a.Name()+"'s writer", coretest.ModelState(st)); why != "" {
			c.fail("INV-11", "%s", why)
		}
	}
	for _, key := range c.ckpts[cg] {
		if seen, ok := c.w.watch.ckpts[key]; ok && l == c.w.watch.l && bytes.Equal(seen, c.b[key]) {
			continue
		}
		_, gen, err := format.ParseCheckpointKey(key)
		if err != nil {
			c.fail("INV-12", "%s is not a checkpoint key", key)
			continue
		}
		if why := checkpointProblem(l, key, cg, gen, c.b[key]); why != "" {
			c.fail("INV-12", "%s", why)
		}
	}
	if p := c.w.watch.pruned[cg]; p != nil && len(p.gone) > 0 && l == c.w.watch.l {
		c.survives(l, g)
	}
}

// ledger is the one ref's group was settled by, or nil if it is broken.
func (c *checker) ledger(ref format.PartitionRef) *ledger {
	cg := c.w.groupOf(ref)
	l := c.from[cg]
	if l == nil || l.group(cg).broken {
		return nil
	}
	return l
}

func (c *checker) blame(client, inv, detail string) {
	if !c.blamed[client] {
		c.blamed[client] = true
		c.report(inv, detail)
	}
}

func sameRecord(a, b format.Record) bool {
	return bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value) && slices.EqualFunc(a.Headers, b.Headers, func(x, y format.RecordHeader) bool {
		return x.Key == y.Key && bytes.Equal(x.Value, y.Value)
	})
}

// acks checks every acknowledged batch is still in the log.
func (c *checker) acks() {
	for i := range c.w.acks {
		a := &c.w.acks[i]
		if l := c.ledger(a.Ref); l != nil {
			if why := l.ackProblem(a); why != "" {
				c.blame(a.Client, "INV-01", why)
			}
		}
	}
}

// reads checks every record a consumer read is still at its offset.
func (c *checker) reads() {
	for _, o := range c.w.obs {
		l := c.ledger(o.Ref)
		if l == nil {
			continue
		}
		log := l.logs[o.Ref]
		if o.Offset >= uint64(len(log)) || !bytes.Equal(log[o.Offset].Key, o.Key) || !bytes.Equal(log[o.Offset].Value, o.Value) {
			c.blame(o.Client, "INV-04", fmt.Sprintf("%s read %v at %d from %s, which the log does not hold there", o.Client, o.Ref, o.Offset, o.Agent))
		}
	}
}

func (c *checker) alerts() {
	for _, a := range c.w.alerts {
		if !slices.Contains(Tolerated, a.Code) && !slices.Contains(c.w.cfg.Tolerate, a.Code) {
			c.fail("ALERT", "%s %s raised %s at %v: %s", a.Node, a.Machine, a.Code, a.At, a.Reason)
		}
	}
}
