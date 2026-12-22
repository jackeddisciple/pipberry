package minimize

import (
	"slices"

	"github.com/jackeddisciple/pipberry/internal/sim"
)

// fault is a decision that made a difference, with the value chosen for it
// if it needed one, such as how long to delay a write.
type fault struct {
	sim.Decision
	choice string
	value  uint64
}

// units pairs decisions with their choices.
func units(log []sim.Decision) []fault {
	var out []fault
	for _, d := range log {
		if d.Choice() {
			if len(out) > 0 {
				out[len(out)-1].choice, out[len(out)-1].value = d.Site, d.Value
			}
			continue
		}
		out = append(out, fault{Decision: d})
	}
	return out
}

// log is the decision log that makes exactly faults happen. A choice is
// numbered by the choices made before it, so taking a fault out moves the
// later ones up. A choice of zero is the default and left out.
func log(faults []fault) []sim.Decision {
	type site struct{ stream, name string }
	made := map[site]uint64{}
	var out []sim.Decision
	add := func(d sim.Decision) {
		d.Seq = uint64(len(out)) + 1
		out = append(out, d)
	}
	for _, f := range faults {
		add(f.Decision)
		if f.choice == "" {
			continue
		}
		at := site{f.Stream, f.choice}
		if f.value > 0 {
			add(sim.Decision{Stream: f.Stream, Site: f.choice, N: made[at], Value: f.value})
		}
		made[at]++
	}
	return out
}

// count says how many faults a run had: those decided one by one, and the
// scenario's standing ones. A producer changing its rate is no fault.
func count(sp *sim.Spec, faults []fault) int {
	n := len(sp.Store.Windows)
	for _, f := range faults {
		if f.Site != "producer.rate" {
			n++
		}
	}
	if sp.Store.Throttle != nil {
		n++
	}
	if sp.Store.Budget != nil {
		n++
	}
	return n
}

// earlier makes each fault hit an earlier request than it did, so that the
// work before it can go.
func earlier(r *result) []edit {
	var out []edit
	for _, f := range r.faults {
		tried := uint64(0)
		for i, to := range []uint64{0, f.N / 4, f.N / 2, f.N * 3 / 4, f.N - 1} {
			if f.N == 0 || i > 0 && to <= tried {
				continue
			}
			tried = to
			out = append(out, func(in *input) bool {
				i := slices.IndexFunc(in.faults, func(x fault) bool { return x.Key() == f.Key() })
				moved := f.Key()
				moved.N = to
				if i < 0 || slices.ContainsFunc(in.faults, func(x fault) bool { return x.Key() == moved }) {
					return false
				}
				in.faults[i].N = to
				return true
			})
		}
	}
	return out
}

func without(gone []fault) edit {
	return func(in *input) bool {
		before := len(in.faults)
		in.faults = slices.DeleteFunc(in.faults, func(f fault) bool {
			return slices.ContainsFunc(gone, func(g fault) bool { return g.Key() == f.Key() })
		})
		return len(in.faults) < before
	}
}
