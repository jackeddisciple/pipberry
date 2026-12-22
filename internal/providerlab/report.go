package providerlab

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// The suites a verdict rests on: C1, C2, a reply that got lost, and the
// whole log at the end.
var (
	createSuites = []string{"PL-01", "PL-01Q", "PL-02"}
	readSuites   = []string{"PL-04", "PL-05"}
	resultSuites = []string{"PL-07", "PL-08", "PL-15"}
)

// Source is a record and the file it came from.
type Source struct {
	File string
	*Record
}

// Runs are all the runs of one provider and variant, oldest first.
type Runs struct {
	Provider, Variant string
	Sources           []Source
}

func (r Runs) Name() string {
	if r.Variant == "" {
		return r.Provider
	}
	return r.Provider + ", " + r.Variant
}

// Collect groups records by provider and variant. Results of different
// suites are different experiments, so all have to share a revision.
func Collect(sources []Source) ([]Runs, error) {
	if len(sources) == 0 {
		return nil, errors.New("no results to report")
	}
	seen := map[string]string{}
	var out []Runs
	for _, s := range sources {
		if first := sources[0]; s.SuiteRevision != first.SuiteRevision {
			return nil, fmt.Errorf("%s was made by suites %s and %s by %s: run both again", first.File, first.SuiteRevision, s.File, s.SuiteRevision)
		}
		if old, ok := seen[s.Run]; ok {
			return nil, fmt.Errorf("%s and %s are the same run", old, s.File)
		}
		seen[s.Run] = s.File
		i := slices.IndexFunc(out, func(r Runs) bool { return r.Provider == s.Provider && r.Variant == s.Variant })
		if i < 0 {
			out = append(out, Runs{Provider: s.Provider, Variant: s.Variant})
			i = len(out) - 1
		}
		out[i].Sources = append(out[i].Sources, s)
	}
	for _, r := range out {
		slices.SortFunc(r.Sources, func(a, b Source) int { return cmp.Or(a.Started.Compare(b.Started), cmp.Compare(a.Run, b.Run)) })
	}
	slices.SortFunc(out, func(a, b Runs) int {
		return cmp.Or(cmp.Compare(a.Provider, b.Provider), cmp.Compare(a.Variant, b.Variant))
	})
	return out, nil
}

// Status is what all runs together say about a suite: a failure stands
// whatever the others say, and a pass takes every run that tried.
func (r Runs) Status(suite string) (s Status, trials uint64) {
	s = Skipped
	for _, src := range r.Sources {
		res, ok := src.Result(suite)
		if !ok || res.Status == Skipped {
			continue
		}
		trials += res.Trials
		switch {
		case s == Fail:
		case res.Status == Fail, s == Skipped:
			s = res.Status
		case res.Status == Inconclusive:
			s = Inconclusive
		case res.Status == Recorded && s == Pass:
			s = Recorded
		}
	}
	return s, trials
}

// tried is how many runs have a result for a suite.
func (r Runs) tried(suite string) int {
	n := 0
	for _, src := range r.Sources {
		if res, ok := src.Result(suite); ok && res.Status != Skipped {
			n++
		}
	}
	return n
}

// Disagreements lists the suites on which runs differ. Runs that differ, or
// a single run, prove nothing about a provider. A run that was not asked
// about a suite has no say in it.
func (r Runs) Disagreements() []string {
	var out []string
	for _, s := range Suites() {
		var first Status
		for _, src := range r.Sources {
			res, ok := src.Result(s.ID)
			if !ok {
				continue
			}
			if first == "" {
				first = res.Status
			}
			if res.Status != first {
				out = append(out, s.ID)
				break
			}
		}
	}
	return out
}

// Overspent lists the suites that sent more than was projected although
// nothing had to be sent again.
func (r Runs) Overspent() []string {
	var out []string
	for _, src := range r.Sources {
		for _, res := range src.Results {
			again := res.Counts["ambiguous"] + res.Counts["transient"] + res.Counts["throttled"] + res.Counts["conflict"]
			if again == 0 && (res.Used.ByClass(store.ClassA) > res.Projected.ByClass(store.ClassA) || res.Used.ByClass(store.ClassB) > res.Projected.ByClass(store.ClassB)) {
				out = append(out, src.Run+" "+res.Suite)
			}
		}
	}
	return out
}

// Verdict decides on authoritative mode from every variant of a provider.
// The first runs are those of the plain bucket.
func Verdict(all []Runs) (store.Verdict, string) {
	var failed, missing []string
	var plain *Runs
	for i, r := range all {
		if r.Variant == "" {
			plain = &all[i]
		}
		for _, id := range slices.Concat(createSuites, readSuites, resultSuites) {
			if s, _ := r.Status(id); s == Fail {
				failed = append(failed, id+" on "+r.Name())
			}
		}
	}
	if len(failed) > 0 {
		return store.Unsupported, "failed " + strings.Join(failed, ", ")
	}
	if plain == nil {
		return store.NotTested, "no run on a plain bucket"
	}
	needed := slices.Concat([]string{"PL-01", "PL-02"}, readSuites, resultSuites)
	for _, id := range needed {
		if s, _ := plain.Status(id); s != Pass {
			missing = append(missing, id+" "+string(s))
		}
	}
	var once []string
	for _, id := range needed {
		if plain.tried(id) < 2 {
			once = append(once, id)
		}
	}
	switch diff := plain.Disagreements(); {
	case len(missing) > 0:
		return store.Experimental, "without a pass: " + strings.Join(missing, ", ")
	case len(once) > 0:
		return store.Experimental, "run once, and it takes two that agree: " + strings.Join(once, ", ")
	case len(diff) > 0:
		return store.Experimental, "runs disagree on " + strings.Join(diff, ", ")
	}
	return store.Supported, fmt.Sprintf("%d runs agree", len(plain.Sources))
}

// Observe sums up the runs on a plain bucket for a capability profile.
func (r Runs) Observe() store.Observed {
	var o store.Observed
	latency := map[string][]Dist{}
	for _, src := range r.Sources {
		if res, ok := src.Result("PL-01"); ok {
			o.CreateIfAbsent.Trials += res.Trials
			o.CreateIfAbsent.Writers = uint64(src.Params.Writers)
			o.CreateIfAbsent.MultipleWinners += min(res.Violations, res.Trials)
		}
		for _, id := range readSuites {
			if res, ok := src.Result(id); ok {
				o.ReadAfterCreate.Trials += res.Trials
				o.ReadAfterCreate.StaleReads += min(res.Violations, res.Trials)
			}
		}
		if res, ok := src.Result("PL-07"); ok {
			o.AmbiguousResolution.Trials += res.Trials
			o.AmbiguousResolution.ResolvedByReadback += res.Counts["resolved_by_readback"]
		}
		if res, ok := src.Result("PL-14"); ok {
			for what, d := range res.Latency {
				latency[what] = append(latency[what], d)
			}
		}
	}
	for what, ds := range latency {
		if o.LatencyMS == nil {
			o.LatencyMS = map[string]store.Latency{}
		}
		d := pool(ds)
		o.LatencyMS[what] = store.Latency{P50: store.Known(wholeMs(d.At(5000))), P99: store.Known(wholeMs(d.At(9900)))}
	}
	return o
}

func wholeMs(d time.Duration) int64 { return int64((d + time.Millisecond - 1) / time.Millisecond) }

// pool averages the quantiles of runs, weighted by their samples.
func pool(ds []Dist) Dist {
	var out Dist
	for _, d := range ds {
		out.N += d.N
	}
	for i := range out.Us {
		var sum float64
		for _, d := range ds {
			sum += float64(d.Us[i]) * float64(d.N)
		}
		out.Us[i] = uint64(sum/float64(out.N) + 0.5)
	}
	return out
}

// Calibration is what the simulator needs to be as fast as this provider,
// or nothing if no run measured latency.
func (r Runs) Calibration() ([]byte, error) {
	pooled, throttle := map[string][]Dist{}, uint64(0)
	for _, src := range r.Sources {
		res, _ := src.Result("PL-14")
		for what, d := range res.Latency {
			pooled[what] = append(pooled[what], d)
		}
		if res, ok := src.Result("PL-11"); ok && res.Counts["throttled_from_per_s"] > 0 {
			if n := max(res.Counts["clean_per_s"], 1); throttle == 0 || n < throttle {
				throttle = n
			}
		}
	}
	if len(pooled) == 0 {
		return nil, nil
	}
	for _, what := range []string{"get_small", "put_small", "list", "get_large", "put_large"} {
		if len(pooled[what]) == 0 {
			return nil, fmt.Errorf("%s: no latency of %s was measured", r.Name(), what)
		}
	}
	at := func(what string) sim.Micros {
		d := pool(pooled[what])
		out := make(sim.Micros, len(d.Us))
		for i, us := range d.Us {
			out[i] = int64(us)
		}
		return out
	}
	mid := func(what string) int64 { return pool(pooled[what]).At(5000).Microseconds() }
	c := sim.Calibration{
		Provider: r.Provider, SuiteRevision: r.Sources[0].SuiteRevision, Date: r.measured(), Samples: pool(pooled["put_small"]).N,
		Store: sim.MeasuredSpec{Get: at("get_small"), Put: at("put_small"), List: at("list"), PerMiB: max(0, mid("get_large")-mid("get_small")+mid("put_large")-mid("put_small")) / 2, ThrottlePerS: int(throttle)},
	}
	var b bytes.Buffer
	fmt.Fprintf(&b, "# Latency of %s as the provider lab measured it, for pipberry sim --latency.\n# Written by make provider-evidence. Values are at the quantiles 0, 10, 25, 50, 75, 90,\n# 95, 99, 99.9 and 100%%.\n", title(Runs{Provider: r.Provider}))
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	if err := errors.Join(enc.Encode(c), enc.Close()); err != nil {
		return nil, err
	}
	_, err := sim.ParseCalibration(b.Bytes())
	return b.Bytes(), err
}

func (r Runs) measured() string { return r.Sources[len(r.Sources)-1].Started.Format(time.DateOnly) }

// UpdateProfile writes what the runs of one provider show into its
// profile, and leaves everything people wrote there alone.
func UpdateProfile(raw []byte, all []Runs) ([]byte, error) {
	i := slices.IndexFunc(all, func(r Runs) bool { return r.Variant == "" })
	if i < 0 {
		return nil, fmt.Errorf("%s: no run on a plain bucket", all[0].Provider)
	}
	plain := all[i]
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("a profile is a mapping")
	}
	verdict, _ := Verdict(all)
	for _, set := range []struct {
		key string
		to  any
	}{
		{"suite_revision", plain.Sources[0].SuiteRevision}, {"measured", plain.measured()},
		{"observed", plain.Observe()}, {"verdict", store.Verdicts{AuthoritativeMode: verdict}},
	} {
		var v yaml.Node
		if err := v.Encode(set.to); err != nil {
			return nil, err
		}
		if set.key == "observed" {
			inline(&v)
		}
		if set.key == "measured" || set.key == "suite_revision" {
			// Without quotes: a date, and digits that may look like a number.
			v.Style = 0
			if _, err := strconv.ParseFloat(v.Value, 64); err == nil {
				v.Style = yaml.DoubleQuotedStyle
			}
		}
		replace(doc.Content[0], set.key, &v)
	}
	var b bytes.Buffer
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	if err := errors.Join(enc.Encode(&doc), enc.Close()); err != nil {
		return nil, err
	}
	if p, err := store.ParseProfile(b.Bytes()); err != nil {
		return nil, err
	} else if p.Provider != plain.Provider {
		return nil, fmt.Errorf("the profile is of %s and the results are of %s", p.Provider, plain.Provider)
	}
	return b.Bytes(), nil
}

// inline puts the values of a mapping on one line each.
func inline(m *yaml.Node) {
	for i := 1; i < len(m.Content); i += 2 {
		if v := m.Content[i]; v.Kind == yaml.MappingNode {
			if m.Content[i-1].Value == "latency_ms" {
				inline(v)
				continue
			}
			v.Style = yaml.FlowStyle
		}
	}
}

func replace(m *yaml.Node, key string, v *yaml.Node) {
	for i := 0; i < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1] = v
			return
		}
	}
	m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: key}, v)
}
