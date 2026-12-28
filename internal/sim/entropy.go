package sim

import (
	"hash/fnv"
	"math/bits"
	"slices"
	"time"
)

// Entropy is the root of a run's randomness. Every component draws from its
// own stream, derived from the seed and a stable name alone, so adding a
// stream or drawing more from one never shifts the draws of another.
type Entropy struct {
	seed      uint64
	streams   map[string]*Stream
	recording bool
	decisions []Decision
	count     uint64
	driven    map[DecisionKey]uint64
	// struck counts what Decide let happen, by site.
	struck map[string]int
}

// Decision is a draw that changed behavior, such as a fault that fired or a
// delay that was chosen. Seq numbers them from 1 in the order they were
// made; N counts the earlier calls at the same stream and site, fired or
// not, which is what a driven replay matches on.
type Decision struct {
	Seq    uint64 `json:"seq"`
	Stream string `json:"stream"`
	Site   string `json:"site"`
	N      uint64 `json:"n"`
	Value  uint64 `json:"v"`
}

type DecisionKey struct {
	Stream, Site string
	N            uint64
}

const (
	siteApplyDelay = "store.apply_delay"
	siteRateMode   = "producer.rate_mode"
)

// Choice reports whether d picked a value for the decision before it, such
// as how long a delayed write takes, and did not itself make a difference.
func (d Decision) Choice() bool { return d.Site == siteApplyDelay || d.Site == siteRateMode }

func (d Decision) Key() DecisionKey { return DecisionKey{d.Stream, d.Site, d.N} }

func NewEntropy(seed uint64) *Entropy {
	return &Entropy{seed: seed, streams: map[string]*Stream{}, struck: map[string]int{}}
}

func (e *Entropy) Seed() uint64 { return e.seed }

// Stream returns the stream called name, created on first use.
func (e *Entropy) Stream(name string) *Stream {
	if s, ok := e.streams[name]; ok {
		return s
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	s := &Stream{e: e, name: name, state: mix(mix(e.seed) ^ h.Sum64())}
	e.streams[name] = s
	return s
}

// Names lists the streams created so far, sorted.
func (e *Entropy) Names() []string {
	names := make([]string, 0, len(e.streams))
	for n := range e.streams {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// RecordDecisions keeps every decision. Call it before the first draw.
// Decisions are always counted.
func (e *Entropy) RecordDecisions(on bool) { e.recording = on }

// Drive makes decisions come from log instead of the seed. A site with no
// entry takes its default: no fault, the shortest delay, the first choice.
// Every draw is still made, so streams stay aligned. Call it before the
// first draw.
func (e *Entropy) Drive(log []Decision) {
	e.driven = make(map[DecisionKey]uint64, len(log))
	for _, d := range log {
		e.driven[d.Key()] = d.Value
	}
}

func (e *Entropy) Driven() bool { return e.driven != nil }

func (e *Entropy) Decisions() []Decision { return e.decisions }

func (e *Entropy) DecisionCount() uint64 { return e.count }

func (e *Entropy) decide(s *Stream, site string, n, v uint64) {
	e.count++
	if e.recording {
		e.decisions = append(e.decisions, Decision{Seq: e.count, Stream: s.name, Site: site, N: n, Value: v})
	}
}

// Stream is a splitmix64 generator. It is a math/rand/v2 Source, so
// env.NewRand turns it into the random a machine draws from.
type Stream struct {
	e     *Entropy
	name  string
	state uint64
	calls map[string]uint64
}

// call numbers this call at site, when decisions are recorded or driven.
func (s *Stream) call(site string) uint64 {
	if !s.e.recording && s.e.driven == nil {
		return 0
	}
	if s.calls == nil {
		s.calls = map[string]uint64{}
	}
	n := s.calls[site]
	s.calls[site] = n + 1
	return n
}

func (s *Stream) driven(site string, n uint64) (uint64, bool) {
	v, ok := s.e.driven[DecisionKey{s.name, site, n}]
	return v, ok
}

const golden = 0x9e3779b97f4a7c15

func mix(z uint64) uint64 {
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (s *Stream) Name() string { return s.name }

func (s *Stream) Uint64() uint64 {
	s.state += golden
	return mix(s.state)
}

// Child is the stream named name under this one.
func (s *Stream) Child(name string) *Stream { return s.e.Stream(s.name + "/" + name) }

// uint64n is uniform in [0, n), without modulo bias (Lemire).
func (s *Stream) uint64n(n uint64) uint64 {
	hi, lo := bits.Mul64(s.Uint64(), n)
	if lo < n {
		for floor := -n % n; lo < floor; {
			hi, lo = bits.Mul64(s.Uint64(), n)
		}
	}
	return hi
}

// IntN is uniform in [0, n). It panics if n <= 0.
func (s *Stream) IntN(n int) int {
	if n <= 0 {
		panic("sim: IntN of a non-positive bound")
	}
	return int(s.uint64n(uint64(n)))
}

// Between is uniform in [lo, hi].
func (s *Stream) Between(lo, hi time.Duration) time.Duration {
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(s.uint64n(uint64(hi-lo)+1))
}

// Prob is a probability in parts per million. Integer draws keep runs
// identical across architectures.
type Prob uint32

const Certain Prob = 1_000_000

func Percent(p int) Prob { return Prob(min(max(p, 0), 100) * 10_000) }

// Hit draws once and reports whether p came up.
func (s *Stream) Hit(p Prob) bool { return s.uint64n(uint64(Certain)) < uint64(p) }

// Decide is Hit at a named site, recorded as a decision when it fires.
func (s *Stream) Decide(site string, p Prob) bool {
	hit, n := s.Hit(p), s.call(site)
	if s.e.driven != nil {
		_, hit = s.driven(site, n)
	}
	if hit {
		s.e.struck[site]++
		s.e.decide(s, site, n, 1)
	}
	return hit
}

// Choose is Between at a named site, always recorded.
func (s *Stream) Choose(site string, lo, hi time.Duration) time.Duration {
	d, n := s.Between(lo, hi), s.call(site)
	if s.e.driven != nil {
		d = lo
		if v, ok := s.driven(site, n); ok && v <= uint64(hi) {
			d = max(time.Duration(v), lo)
		}
	}
	s.e.decide(s, site, n, uint64(d))
	return d
}

// Pick is IntN at a named site, always recorded.
func (s *Stream) Pick(site string, bound int) int {
	v, n := s.IntN(bound), s.call(site)
	if s.e.driven != nil {
		v = 0
		if d, ok := s.driven(site, n); ok && d < uint64(bound) {
			v = int(d)
		}
	}
	s.e.decide(s, site, n, uint64(v))
	return v
}
