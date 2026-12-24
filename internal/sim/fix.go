package sim

import (
	"bytes"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/core"
)

// Fix draws all that the scenario varies between seeds, and returns the
// scenario that always builds what seed draws. Only the ranges a run itself
// draws from, such as the time between crashes, stay ranges. The order of
// the draws is what a seed means: keep it.
func (sp *Spec) Fix(seed uint64) *Spec {
	e := NewEntropy(seed)
	out := *sp

	s := e.Stream("scenario/params")
	out.Cluster.Agents = sp.Cluster.Agents.fix(s)
	out.Cluster.Topics = slices.Clone(sp.Cluster.Topics)
	for i := range out.Cluster.Topics {
		t := &out.Cluster.Topics[i]
		t.Partitions, t.CGSize = t.Partitions.fix(s), t.CGSize.fix(s)
		if n := sp.Cluster.CGSize; n > 0 {
			groups := (t.Partitions[0] + t.CGSize[0] - 1) / t.CGSize[0]
			all := min(groups, maxPartitions/n) * n
			t.Partitions, t.CGSize = IntRange{all, all}, IntRange{n, n}
		}
	}
	out.Cluster.CGSize = 0
	w := &out.Workload
	w.Producers, w.Consumers = w.Producers.fix(s), w.Consumers.fix(s)
	w.Batches, w.Records, w.ValueBytes = w.Batches.fix(s), w.Records.fix(s), w.ValueBytes.fix(s)
	w.Think = w.Think.fix(s)
	out.Active = sp.Active.fix(s)

	s = e.Stream("scenario/clients")
	w.RateChange = w.RateChange.fix(s)
	w.Groups, w.Members, w.MemberCrash = w.Groups.fix(s), w.Members.fix(s), w.MemberCrash.fix(s)
	if w.Admin != nil {
		s := e.Stream("scenario/admin")
		a := *w.Admin
		a.Topics, a.Partitions, a.Grow, a.Batches = a.Topics.fix(s), a.Partitions.fix(s), a.Grow.fix(s), a.Batches.fix(s)
		a.CGSize = a.CGSize.fix(s)
		if n := sp.Cluster.CGSize; n > 0 {
			a.CGSize = IntRange{n, n}
		}
		w.Admin = &a
		if a.Topics[0] == 0 {
			w.Admin = nil
		}
	}

	out.Store.fix(e.Stream("scenario/faults"), out.Active[0])

	s = e.Stream("scenario/buggify")
	out.Buggify = nil
	for _, site := range core.SortedKeys(sp.Buggify) {
		if t := sp.Buggify[site]; on(s, t.On) {
			if out.Buggify == nil {
				out.Buggify = map[string]Toggle{}
			}
			out.Buggify[site] = Toggle{P: t.P.fix(s)}
		}
	}

	s = e.Stream("scenario/operator")
	o := &out.Operator
	o.Joins, o.Leaves = o.Joins.fix(s), o.Leaves.fix(s)
	if o.GC != nil {
		o.GC = &GCSpec{Every: o.GC.Every, Grace: o.GC.Grace.fix(s)}
	}

	s = e.Stream("scenario/trim")
	if o.Trim = drawn(s, o.Trim, func(t *TrimSpec) **Pct { return &t.On }); o.Trim != nil {
		o.Trim.Keep = o.Trim.Keep.fix(s)
	}

	s = e.Stream("scenario/retention")
	if out.Cluster.Retention = drawn(s, out.Cluster.Retention, func(r *RetentionSpec) **Pct { return &r.On }); out.Cluster.Retention != nil {
		r := out.Cluster.Retention
		r.Every, r.Age, r.Bytes = r.Every.fix(s), r.Age.fix(s), r.Bytes.fix(s)
		if !on(s, r.AgeOn) {
			r.Age = DurRange{}
		}
		if !on(s, r.BytesOn) {
			r.Bytes = IntRange{}
		}
		r.AgeOn, r.BytesOn = nil, nil
	}

	s = e.Stream("scenario/prune")
	if out.Cluster.Prune = drawn(s, out.Cluster.Prune, func(p *PruneSpec) **Pct { return &p.On }); out.Cluster.Prune != nil {
		out.Cluster.Prune.Stride = out.Cluster.Prune.Stride.fix(s)
	}

	s = e.Stream("scenario/chaos")
	ch := &out.Chaos
	ch.Disrupt = drawn(s, ch.Disrupt, func(c *DisruptSpec) **Pct { return &c.On })
	ch.SplitBrain = drawn(s, ch.SplitBrain, func(c *SplitSpec) **Pct { return &c.On })
	ch.Pause = drawn(s, ch.Pause, func(c *PauseSpec) **Pct { return &c.On })
	ch.Clocks = drawn(s, ch.Clocks, func(c *ClockSpec) **Pct { return &c.On })
	ch.Slow = drawn(s, ch.Slow, func(c *SlowSpec) **Pct { return &c.On })

	s = e.Stream("scenario/deaths")
	if ch.Deaths = drawn(s, ch.Deaths, func(c *DeathSpec) **Pct { return &c.On }); ch.Deaths != nil {
		ch.Deaths.Count = ch.Deaths.Count.fix(s)
	}

	s = e.Stream("scenario/liveness")
	if out.Liveness = drawn(s, out.Liveness, func(l *LivenessSpec) **Pct { return &l.On }); out.Liveness != nil {
		l := out.Liveness
		l.Heartbeat, l.Listing, l.Lease, l.MinDwell = l.Heartbeat.fix(s), l.Listing.fix(s), l.Lease.fix(s), l.MinDwell.fix(s)
	} else {
		ch.Deaths = nil
	}

	s = e.Stream("scenario/network")
	if out.Network = drawn(s, out.Network, func(n *NetworkSpec) **Pct { return &n.On }); out.Network != nil {
		n := out.Network
		n.Drop, n.Dup, n.Reorder = n.Drop.fix(s), n.Dup.fix(s), n.Reorder.fix(s)
	}

	s = e.Stream("scenario/writer")
	wr := &out.Writer
	wr.CheckpointEvery, wr.CheckpointInterval = wr.CheckpointEvery.fix(s), wr.CheckpointInterval.fix(s)
	wr.HintEvery, wr.IdleProbe, wr.MaxBatchDelay = wr.HintEvery.fix(s), wr.IdleProbe.fix(s), wr.MaxBatchDelay.fix(s)

	s = e.Stream("scenario/inline")
	if wr.Inline = drawn(s, wr.Inline, func(i *InlineSpec) **Pct { return &i.On }); wr.Inline != nil {
		wr.Inline.Bytes = wr.Inline.Bytes.fix(s)
	}

	s = e.Stream("scenario/shared")
	if wr.Shared = drawn(s, wr.Shared, func(i *SharedSpec) **Pct { return &i.On }); wr.Shared != nil {
		wr.Shared.Linger = wr.Shared.Linger.fix(s)
	}
	return &out
}

func (st *StoreSpec) fix(s *Stream, active time.Duration) {
	st.MaxLag, st.MaxApplyDelay = st.MaxLag.fix(s), st.MaxApplyDelay.fix(s)
	var rules []RuleSpec
	for _, r := range st.Faults {
		if on(s, r.On) {
			r.On, r.P = nil, r.P.fix(s)
			rules = append(rules, r)
		}
	}
	st.Faults = rules
	if active <= 0 {
		active = 10 * time.Second
	}
	var windows []WindowSpec
	for _, ws := range st.Windows {
		if !on(s, ws.On) {
			continue
		}
		for range ws.Count.draw(s) {
			one := WindowSpec{Kind: ws.Kind, Count: IntRange{1, 1}, For: ws.For.fix(s), At: ws.At}
			if one.At == nil {
				at := Instant(s.Between(0, max(active-one.For[0], 0)))
				one.At = &at
			}
			one.Factor, one.Rate = ws.Factor.fix(s), ws.Rate.fix(s)
			windows = append(windows, one)
		}
	}
	st.Windows = windows
	if st.Throttle = drawn(s, st.Throttle, func(t *RateSpec) **Pct { return &t.On }); st.Throttle != nil {
		st.Throttle.Rate = st.Throttle.Rate.fix(s)
	}
	if st.Budget = drawn(s, st.Budget, func(b *BudgetSpec) **Pct { return &b.On }); st.Budget != nil {
		b := st.Budget
		b.ClassA, b.ClassB, b.Reserve = b.ClassA.fix(s), b.ClassB.fix(s), b.Reserve.fix(s)
		var never Pct
		if settles := on(s, b.Settle); settles {
			b.Settle = nil
		} else {
			b.Settle = &never
		}
	}
}

// drawn is a copy of an optional section if it is on for this seed, now
// for certain, and nil if it is off.
func drawn[T any](s *Stream, section *T, chance func(*T) **Pct) *T {
	if section == nil || !on(s, *chance(section)) {
		return nil
	}
	out := *section
	*chance(&out) = nil
	return &out
}

// on reports whether a toggle is on for this seed. It always draws once,
// so a toggle that is certain still takes its place in the stream.
func on(s *Stream, p *Pct) bool {
	c := Certain
	if p != nil {
		c = Prob(*p)
	}
	return s.Hit(c)
}

func (r IntRange) draw(s *Stream) int { return between(s, r[0], r[1]) }

func (r IntRange) fix(s *Stream) IntRange {
	v := r.draw(s)
	return IntRange{v, v}
}

func (r DurRange) fix(s *Stream) DurRange {
	v := s.Between(r[0], r[1])
	return DurRange{v, v}
}

func (r PctRange) fix(s *Stream) PctRange {
	v := Prob(s.Between(time.Duration(r[0]), time.Duration(r[1])))
	return PctRange{v, v}
}

func (b Bounds) fix(s *Stream) Bounds {
	lo, hi := b.Min.draw(s), b.Max.draw(s)
	lo = min(lo, hi)
	return Bounds{Min: IntRange{lo, lo}, Max: IntRange{hi, hi}}
}

func (b Bounds) ends() [2]int { return [2]int{b.Min[0], b.Max[0]} }

// YAML writes the scenario as a file ParseSpec reads back the same.
func (sp *Spec) YAML() []byte {
	var b bytes.Buffer
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	if err := enc.Encode(sp); err != nil {
		panic(fmt.Sprintf("sim: writing scenario %s: %v", sp.ID, err))
	}
	return b.Bytes()
}

func scalar(v string) *yaml.Node { return &yaml.Node{Kind: yaml.ScalarNode, Value: v} }

// pair writes a range as a single value when both ends agree.
func ends[T comparable](r [2]T, text func(T) string) *yaml.Node {
	if r[0] == r[1] {
		return scalar(text(r[0]))
	}
	return &yaml.Node{Kind: yaml.SequenceNode, Style: yaml.FlowStyle, Content: []*yaml.Node{scalar(text(r[0])), scalar(text(r[1]))}}
}

func pctText(p Prob) string {
	out := strconv.Itoa(int(p / 10_000))
	if frac := p % 10_000; frac > 0 {
		out += "." + strings.TrimRight(fmt.Sprintf("%04d", frac), "0")
	}
	return out
}

func (r IntRange) IsZero() bool { return r == IntRange{} }
func (r DurRange) IsZero() bool { return r == DurRange{} }
func (r PctRange) IsZero() bool { return r == PctRange{} }

func (r IntRange) MarshalYAML() (any, error) { return ends(r, strconv.Itoa), nil }
func (r DurRange) MarshalYAML() (any, error) { return ends(r, time.Duration.String), nil }
func (r PctRange) MarshalYAML() (any, error) { return ends(r, pctText), nil }
func (p Pct) MarshalYAML() (any, error)      { return scalar(pctText(Prob(p))), nil }
func (i Instant) MarshalYAML() (any, error)  { return scalar(time.Duration(i).String()), nil }

func (i *Instant) UnmarshalYAML(n *yaml.Node) error {
	d, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	*i = Instant(d)
	return nil
}

func (t Toggle) MarshalYAML() (any, error) {
	if t.On == nil {
		return t.P.MarshalYAML()
	}
	return struct {
		On *Pct     `yaml:"on"`
		P  PctRange `yaml:"p"`
	}{t.On, t.P}, nil
}

func (b Bounds) MarshalYAML() (any, error) {
	if b.Min[0] == b.Min[1] && b.Max[0] == b.Max[1] {
		return ends([2]int{b.Min[0], b.Max[0]}, strconv.Itoa), nil
	}
	return struct {
		Min IntRange `yaml:"min"`
		Max IntRange `yaml:"max"`
	}{b.Min, b.Max}, nil
}
