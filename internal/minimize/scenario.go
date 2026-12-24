package minimize

import (
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

// The scenario is fixed: each range below holds one value, but for those a
// run draws from as it goes. Every edit makes something smaller or takes it
// out, so the search ends.

// endings bring the quiet forward: nothing after the violation matters.
func endings(r *result) []edit {
	to := []time.Duration{time.Millisecond, r.at.Truncate(time.Millisecond) + time.Millisecond}
	for d := r.spec.Active[0] / 2; d >= 10*time.Millisecond; d /= 2 {
		to = append(to, d)
	}
	var out []edit
	for _, d := range to {
		out = append(out, func(in *input) bool { return shorten(&in.spec.Active, d) })
	}
	return out
}

func shorten(r *sim.DurRange, to time.Duration) bool {
	if r == nil || r[1] <= to {
		return false
	}
	r[0], r[1] = min(r[0], to), to
	return true
}

func lower(r *sim.IntRange, to int) bool {
	if r == nil || r[1] <= to {
		return false
	}
	r[0], r[1] = min(r[0], to), to
	return true
}

func drop[T any](p **T) bool {
	had := *p != nil
	*p = nil
	return had
}

func clear[T comparable](p *T) bool {
	var zero T
	had := *p != zero
	*p = zero
	return had
}

// sections take whole parts of the scenario out.
func sections(r *result) []edit {
	var out []edit
	spec := func(f func(*sim.Spec) bool) { out = append(out, func(in *input) bool { return f(in.spec) }) }
	spec(func(s *sim.Spec) bool { return drop(&s.Workload.Admin) })
	spec(func(s *sim.Spec) bool { return drop(&s.Operator.GC) })
	spec(func(s *sim.Spec) bool { return drop(&s.Operator.Trim) })
	spec(func(s *sim.Spec) bool { return clear(&s.Operator.Rolling) })
	spec(func(s *sim.Spec) bool { return clear(&s.Operator) })
	spec(func(s *sim.Spec) bool { return drop(&s.Network) })
	spec(func(s *sim.Spec) bool { return drop(&s.Chaos.Disrupt) })
	spec(func(s *sim.Spec) bool { return drop(&s.Chaos.SplitBrain) })
	spec(func(s *sim.Spec) bool { return drop(&s.Chaos.Pause) })
	spec(func(s *sim.Spec) bool { return drop(&s.Chaos.Clocks) })
	spec(func(s *sim.Spec) bool { return drop(&s.Chaos.Slow) })
	spec(func(s *sim.Spec) bool { return drop(&s.Chaos.Deaths) })
	spec(func(s *sim.Spec) bool { return s.Chaos.Deaths == nil && drop(&s.Liveness) })
	spec(func(s *sim.Spec) bool { return drop(&s.Store.Throttle) })
	spec(func(s *sim.Spec) bool { return drop(&s.Store.Budget) })
	spec(func(s *sim.Spec) bool { return drop(&s.Cluster.Prune) })
	spec(func(s *sim.Spec) bool { return drop(&s.Writer.Inline) })
	spec(func(s *sim.Spec) bool { return drop(&s.Writer.Shared) })
	spec(func(s *sim.Spec) bool { return clear(&s.Writer) })
	spec(func(s *sim.Spec) bool { return clear(&s.Workload.RateChange) })
	spec(func(s *sim.Spec) bool { return clear(&s.Workload.MemberCrash) })
	for _, site := range core.SortedKeys(r.spec.Buggify) {
		spec(func(s *sim.Spec) bool {
			_, had := s.Buggify[site]
			delete(s.Buggify, site)
			return had
		})
	}
	for _, rule := range r.spec.Store.Faults {
		spec(func(s *sim.Spec) bool { return remove(&s.Store.Faults, rule) })
	}
	for _, w := range r.spec.Store.Windows {
		same := func(x sim.WindowSpec) bool { return x.Kind == w.Kind && *x.At == *w.At && x.For == w.For }
		spec(func(s *sim.Spec) bool { return removeFunc(&s.Store.Windows, same) })
	}
	for _, t := range r.spec.Cluster.Topics {
		spec(func(s *sim.Spec) bool { return len(s.Cluster.Topics) > 1 && remove(&s.Cluster.Topics, t) })
	}
	return out
}

func remove[T comparable](s *[]T, v T) bool {
	return removeFunc(s, func(x T) bool { return x == v })
}

func removeFunc[T any](s *[]T, is func(T) bool) bool {
	i := slices.IndexFunc(*s, is)
	if i < 0 {
		return false
	}
	*s = slices.Delete(*s, i, i+1)
	return true
}

func (s *search) amounts(r *result) []edit { return amounts(r, s.clients) }

// amounts lower every count: agents, clients, partitions, records.
func amounts(r *result, clients int) []edit {
	var out []edit
	each := func(floor int, at func(*sim.Spec) *sim.IntRange) {
		now := at(r.spec)
		if now == nil {
			return
		}
		tried := floor - 1
		for _, to := range []int{floor, (floor + now[1]) / 2, now[1] - 1} {
			if to > tried && to < now[1] {
				tried = to
				out = append(out, func(in *input) bool { return lower(at(in.spec), to) })
			}
		}
	}
	bounds := func(floor int, at func(*sim.Spec) *sim.Bounds) {
		if at(r.spec) == nil {
			return
		}
		each(floor, func(s *sim.Spec) *sim.IntRange {
			if b := at(s); b != nil {
				return &b.Min
			}
			return nil
		})
		b := *at(r.spec)
		for _, to := range []int{max(floor, 1), max(b.Min[0], 1), (b.Min[0] + b.Max[0]) / 2} {
			if to < b.Max[0] {
				out = append(out, func(in *input) bool {
					b := at(in.spec)
					if b == nil || b.Max[1] <= to {
						return false
					}
					b.Min, b.Max = sim.IntRange{to, to}, sim.IntRange{to, to}
					return true
				})
			}
		}
		// The low end may not pass the high one.
		each(1, func(s *sim.Spec) *sim.IntRange {
			if b := at(s); b != nil && b.Max[0] > max(b.Min[1], 1) {
				return &b.Max
			}
			return nil
		})
	}
	each(1, func(s *sim.Spec) *sim.IntRange { return &s.Cluster.Agents })
	each(2, func(s *sim.Spec) *sim.IntRange {
		if s.Cluster.Prune == nil {
			return nil
		}
		return &s.Cluster.Prune.Stride
	})
	each(1, func(s *sim.Spec) *sim.IntRange { return &s.Writer.CheckpointEvery })
	each(clients, func(s *sim.Spec) *sim.IntRange { return &s.Workload.Producers })
	each(clients, func(s *sim.Spec) *sim.IntRange { return &s.Workload.Consumers })
	each(clients, func(s *sim.Spec) *sim.IntRange { return &s.Workload.Groups })
	for i := range r.spec.Cluster.Topics {
		topic := func(s *sim.Spec) *sim.TopicSpec {
			if i < len(s.Cluster.Topics) {
				return &s.Cluster.Topics[i]
			}
			return &sim.TopicSpec{}
		}
		each(1, func(s *sim.Spec) *sim.IntRange { return &topic(s).Partitions })
		each(1, func(s *sim.Spec) *sim.IntRange { return &topic(s).CGSize })
	}
	bounds(0, func(s *sim.Spec) *sim.Bounds { return &s.Workload.Batches })
	bounds(1, func(s *sim.Spec) *sim.Bounds { return &s.Workload.Records })
	bounds(0, func(s *sim.Spec) *sim.Bounds { return &s.Workload.ValueBytes })
	bounds(1, func(s *sim.Spec) *sim.Bounds { return &s.Workload.Members })
	each(0, func(s *sim.Spec) *sim.IntRange {
		if s.Chaos.Deaths == nil {
			return nil
		}
		return &s.Chaos.Deaths.Count
	})
	each(0, func(s *sim.Spec) *sim.IntRange { return &s.Operator.Joins })
	each(0, func(s *sim.Spec) *sim.IntRange { return &s.Operator.Leaves })
	admin := func(get func(*sim.AdminSpec) *sim.Bounds) func(*sim.Spec) *sim.Bounds {
		return func(s *sim.Spec) *sim.Bounds {
			if s.Workload.Admin == nil {
				return nil
			}
			return get(s.Workload.Admin)
		}
	}
	each(1, func(s *sim.Spec) *sim.IntRange {
		if s.Workload.Admin == nil {
			return nil
		}
		return &s.Workload.Admin.Topics
	})
	each(1, func(s *sim.Spec) *sim.IntRange {
		if s.Workload.Admin == nil {
			return nil
		}
		return &s.Workload.Admin.CGSize
	})
	bounds(1, admin(func(a *sim.AdminSpec) *sim.Bounds { return &a.Partitions }))
	bounds(1, admin(func(a *sim.AdminSpec) *sim.Bounds { return &a.Grow }))
	bounds(1, admin(func(a *sim.AdminSpec) *sim.Bounds { return &a.Batches }))
	return out
}

// delays shorten every wait: delays chosen for a fault, pauses, outages.
func delays(r *result) []edit {
	var out []edit
	for _, f := range r.faults {
		if f.choice != "store.apply_delay" || f.value == 0 {
			continue
		}
		for _, to := range []uint64{0, f.value / 4, f.value / 2, f.value * 3 / 4} {
			out = append(out, func(in *input) bool {
				i := slices.IndexFunc(in.faults, func(x fault) bool { return x.Key() == f.Key() })
				if i < 0 || in.faults[i].value <= to {
					return false
				}
				in.faults[i].value = to
				return true
			})
		}
	}
	each := func(at func(*sim.Spec) *sim.DurRange) {
		now := at(r.spec)
		if now == nil || now[1] == 0 {
			return
		}
		for _, to := range []time.Duration{0, now[1] / 4, now[1] / 2} {
			out = append(out, func(in *input) bool { return shorten(at(in.spec), to.Truncate(time.Microsecond)) })
		}
	}
	if l := r.spec.Liveness; l != nil {
		// A lease has to outlast two heartbeats.
		for _, to := range []time.Duration{2 * l.Heartbeat[1], l.Lease[1] / 2} {
			if to >= 2*l.Heartbeat[1] {
				out = append(out, func(in *input) bool { return in.spec.Liveness != nil && shorten(&in.spec.Liveness.Lease, to) })
			}
		}
	}
	each(func(s *sim.Spec) *sim.DurRange { return &s.Workload.Think })
	each(func(s *sim.Spec) *sim.DurRange { return &s.Store.MaxLag })
	each(func(s *sim.Spec) *sim.DurRange { return &s.Store.MaxApplyDelay })
	for i := range r.spec.Store.Windows {
		each(func(s *sim.Spec) *sim.DurRange {
			if i < len(s.Store.Windows) {
				return &s.Store.Windows[i].For
			}
			return nil
		})
	}
	each(func(s *sim.Spec) *sim.DurRange {
		if s.Chaos.Disrupt == nil {
			return nil
		}
		return &s.Chaos.Disrupt.Down
	})
	each(func(s *sim.Spec) *sim.DurRange {
		if s.Chaos.SplitBrain == nil {
			return nil
		}
		return &s.Chaos.SplitBrain.Last
	})
	each(func(s *sim.Spec) *sim.DurRange {
		if s.Chaos.Pause == nil {
			return nil
		}
		return &s.Chaos.Pause.For
	})
	each(func(s *sim.Spec) *sim.DurRange {
		if s.Chaos.Slow == nil {
			return nil
		}
		return &s.Chaos.Slow.For
	})
	each(func(s *sim.Spec) *sim.DurRange {
		if s.Operator.GC == nil {
			return nil
		}
		return &s.Operator.GC.Grace
	})
	// What comes round sooner needs less of a run before it.
	often := func(at func(*sim.Spec) *sim.DurRange) {
		now := at(r.spec)
		if now == nil {
			return
		}
		for _, to := range []time.Duration{now[1] / 8, now[1] / 2} {
			if to = to.Truncate(time.Microsecond); to >= 10*time.Millisecond {
				out = append(out, func(in *input) bool { return shorten(at(in.spec), to) })
			}
		}
	}
	often(func(s *sim.Spec) *sim.DurRange {
		if s.Operator.GC == nil {
			return nil
		}
		return &s.Operator.GC.Every
	})
	often(func(s *sim.Spec) *sim.DurRange {
		if s.Operator.Trim == nil {
			return nil
		}
		return &s.Operator.Trim.Every
	})
	often(func(s *sim.Spec) *sim.DurRange {
		if s.Workload.Admin == nil {
			return nil
		}
		return &s.Workload.Admin.Every
	})
	often(func(s *sim.Spec) *sim.DurRange { return &s.Operator.Rolling })
	often(func(s *sim.Spec) *sim.DurRange {
		if s.Chaos.Disrupt == nil {
			return nil
		}
		return &s.Chaos.Disrupt.Every
	})
	often(func(s *sim.Spec) *sim.DurRange {
		if s.Chaos.SplitBrain == nil {
			return nil
		}
		return &s.Chaos.SplitBrain.Every
	})
	often(func(s *sim.Spec) *sim.DurRange {
		if s.Chaos.Pause == nil {
			return nil
		}
		return &s.Chaos.Pause.Every
	})
	often(func(s *sim.Spec) *sim.DurRange {
		if s.Chaos.Slow == nil {
			return nil
		}
		return &s.Chaos.Slow.Every
	})
	return out
}
