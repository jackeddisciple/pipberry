package sim

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// Spec is a scenario as written in scenarios/scNN.yaml. A bound written as
// [lo, hi] is drawn per seed; a single value is fixed. Each section draws
// from its own stream, so a new section never shifts the draws of another.
type Spec struct {
	ID         string            `yaml:"id"`
	Name       string            `yaml:"name"`
	About      string            `yaml:"about"`
	Invariants []string          `yaml:"invariants,omitempty,flow"`
	Strict     bool              `yaml:"strict,omitempty"`
	Cluster    ClusterSpec       `yaml:"cluster,omitempty"`
	Workload   WorkloadSpec      `yaml:"workload,omitempty"`
	Active     DurRange          `yaml:"active,omitempty"`
	Store      StoreSpec         `yaml:"store,omitempty"`
	Buggify    map[string]Toggle `yaml:"buggify,omitempty"`
	Chaos      ChaosSpec         `yaml:"chaos,omitempty"`
	Operator   OperatorSpec      `yaml:"operator,omitempty"`
	Network    *NetworkSpec      `yaml:"network,omitempty,flow"`
	Writer     WriterSpec        `yaml:"writer,omitempty,flow"`
	Liveness   *LivenessSpec     `yaml:"liveness,omitempty,flow"`
	// Plant turns on a planted bug, for scenarios that prove a check works.
	Plant string `yaml:"plant,omitempty"`
}

// LivenessSpec has agents watch each other and move groups by themselves.
type LivenessSpec struct {
	Heartbeat DurRange `yaml:"heartbeat"`
	Listing   DurRange `yaml:"listing"`
	Lease     DurRange `yaml:"lease"`
	MinDwell  DurRange `yaml:"min_dwell,omitempty"`
	On        *Pct     `yaml:"on,omitempty"`
}

// OperatorSpec is the operator's work: rolling restarts with handoffs,
// agents joining and leaving, GC passes and trims.
type OperatorSpec struct {
	Rolling DurRange  `yaml:"rolling,omitempty"`
	Joins   IntRange  `yaml:"joins,omitempty"`
	Leaves  IntRange  `yaml:"leaves,omitempty"`
	GC      *GCSpec   `yaml:"gc,omitempty,flow"`
	Trim    *TrimSpec `yaml:"trim,omitempty,flow"`
}

type TrimSpec struct {
	Every DurRange `yaml:"every"`
	Keep  IntRange `yaml:"keep,omitempty"`
	On    *Pct     `yaml:"on,omitempty"`
}

type GCSpec struct {
	Every DurRange `yaml:"every"`
	Grace DurRange `yaml:"grace,omitempty"`
}

type ClusterSpec struct {
	Agents IntRange    `yaml:"agents"`
	Topics []TopicSpec `yaml:"topics,omitempty,flow"`
	// CGSize, if set, takes the place of what the topics and the admin say.
	// A topic keeps its number of groups, as far as maxPartitions allows.
	CGSize int `yaml:"cg_size,omitempty"`
	// Retention has owners trim these topics, and the admin's by their own
	// revisions.
	Retention *RetentionSpec `yaml:"retention,omitempty,flow"`
	// Prune makes it a cluster whose logs the GC may prune.
	Prune *PruneSpec `yaml:"prune,omitempty,flow"`
}

type PruneSpec struct {
	Stride IntRange `yaml:"stride"`
	On     *Pct     `yaml:"on,omitempty"`
}

// RetentionSpec is how often owners check, and what they keep: AgeOn and
// BytesOn are the chances that a seed has each rule.
type RetentionSpec struct {
	Every   DurRange `yaml:"every"`
	Age     DurRange `yaml:"age,omitempty"`
	AgeOn   *Pct     `yaml:"age_on,omitempty"`
	Bytes   IntRange `yaml:"bytes,omitempty"`
	BytesOn *Pct     `yaml:"bytes_on,omitempty"`
	On      *Pct     `yaml:"on,omitempty"`
}

type TopicSpec struct {
	Name       string   `yaml:"name"`
	Partitions IntRange `yaml:"partitions,omitempty"`
	CGSize     IntRange `yaml:"cg_size,omitempty"`
}

type WorkloadSpec struct {
	Producers  IntRange `yaml:"producers,omitempty"`
	Consumers  IntRange `yaml:"consumers,omitempty"`
	Batches    Bounds   `yaml:"batches,omitempty"`
	Records    Bounds   `yaml:"records,omitempty"`
	ValueBytes Bounds   `yaml:"value_bytes,omitempty"`
	// Think is the most a producer waits between batches; RateChange is the
	// chance per batch that it switches between steady, burst and slow.
	Think      DurRange `yaml:"think,omitempty"`
	RateChange PctRange `yaml:"rate_change,omitempty"`
	// Groups are consumer groups, each with Members sharing one partition
	// and committing offsets; MemberCrash is the chance per poll a member
	// crashes and resumes from the committed offset.
	Groups      IntRange   `yaml:"groups,omitempty"`
	Members     Bounds     `yaml:"members,omitempty"`
	MemberCrash PctRange   `yaml:"member_crash,omitempty"`
	Admin       *AdminSpec `yaml:"admin,omitempty,flow"`
}

// AdminSpec creates, grows and alters topics during the active phase.
type AdminSpec struct {
	Every      DurRange `yaml:"every"`
	Topics     IntRange `yaml:"topics,omitempty"`
	Partitions Bounds   `yaml:"partitions,omitempty"`
	Grow       Bounds   `yaml:"grow,omitempty"`
	CGSize     IntRange `yaml:"cg_size,omitempty"`
	Batches    Bounds   `yaml:"batches,omitempty"`
	// Retention bounds the ages the admin sets, 1h to 7d if not given.
	Retention DurRange `yaml:"retention,omitempty"`
}

type StoreSpec struct {
	Profile string `yaml:"profile,omitempty"`
	// AllowUnsafe is needed for a profile that breaks C1 or C2: without it
	// every agent refuses to start.
	AllowUnsafe   bool          `yaml:"allow_unsafe,omitempty"`
	MaxLag        DurRange      `yaml:"max_lag,omitempty"`
	MaxApplyDelay DurRange      `yaml:"max_apply_delay,omitempty"`
	Faults        []RuleSpec    `yaml:"faults,omitempty,flow"`
	Windows       []WindowSpec  `yaml:"windows,omitempty,flow"`
	Throttle      *RateSpec     `yaml:"throttle,omitempty,flow"`
	Budget        *BudgetSpec   `yaml:"budget,omitempty,flow"`
	Measured      *MeasuredSpec `yaml:"measured,omitempty"`
}

// WindowSpec places Count windows of a kind, each lasting For, at random
// in the active phase, or all At one time.
type WindowSpec struct {
	Kind   string   `yaml:"kind"`
	Count  IntRange `yaml:"count"`
	For    DurRange `yaml:"for"`
	Factor IntRange `yaml:"factor,omitempty"`
	Rate   IntRange `yaml:"rate,omitempty"`
	At     *Instant `yaml:"at,omitempty"`
	On     *Pct     `yaml:"on,omitempty"`
}

// RateSpec throttles each prefix to Rate requests a second all run long.
type RateSpec struct {
	Rate IntRange `yaml:"rate,omitempty"`
	On   *Pct     `yaml:"on,omitempty"`
}

// BudgetSpec caps each agent incarnation's requests, so the guard refuses
// some mid run. When the world goes quiet the operator lifts the cap and
// restarts the agents it stopped.
type BudgetSpec struct {
	ClassA  IntRange `yaml:"class_a,omitempty"`
	ClassB  IntRange `yaml:"class_b,omitempty"`
	Reserve IntRange `yaml:"reserve,omitempty"`
	// Settle is the chance that agents stop accepting appends in time to
	// settle those they have, as the server always does.
	Settle *Pct `yaml:"settle,omitempty"`
	On     *Pct `yaml:"on,omitempty"`
}

// NetworkSpec is how every link misbehaves.
type NetworkSpec struct {
	Drop    PctRange `yaml:"drop,omitempty"`
	Dup     PctRange `yaml:"dup,omitempty"`
	Reorder PctRange `yaml:"reorder,omitempty"`
	On      *Pct     `yaml:"on,omitempty"`
}

// WriterSpec overrides the writer's housekeeping knobs. Zero keeps the
// simulation's default.
type WriterSpec struct {
	CheckpointEvery    IntRange `yaml:"checkpoint_every,omitempty"`
	CheckpointInterval DurRange `yaml:"checkpoint_interval,omitempty"`
	HintEvery          IntRange `yaml:"hint_every,omitempty"`
	IdleProbe          DurRange `yaml:"idle_probe,omitempty"`
	MaxBatchDelay      DurRange `yaml:"max_batch_delay,omitempty"`
	// Inline has writers keep small batches in the commit record.
	Inline *InlineSpec `yaml:"inline,omitempty"`
	// Shared has the groups of an agent share segments.
	Shared *SharedSpec `yaml:"shared,omitempty"`
}

type InlineSpec struct {
	Bytes IntRange `yaml:"bytes"`
	On    *Pct     `yaml:"on,omitempty"`
}

type SharedSpec struct {
	Linger DurRange `yaml:"linger"`
	On     *Pct     `yaml:"on,omitempty"`
}

var windowKinds = map[string]WindowKind{
	OutageFail.String(): OutageFail, OutageHang.String(): OutageHang, QuorumLoss.String(): QuorumLoss,
	Spike.String(): Spike, Burst.String(): Burst,
}

// RuleSpec is a store rule that is on for a seed with chance On, at a rate
// drawn from P.
type RuleSpec struct {
	Kind  string   `yaml:"kind"`
	Op    string   `yaml:"op,omitempty"`
	Match string   `yaml:"match,omitempty"`
	P     PctRange `yaml:"p,omitempty"`
	On    *Pct     `yaml:"on,omitempty"`
}

type ChaosSpec struct {
	Disrupt    *DisruptSpec `yaml:"disrupt,omitempty,flow"`
	SplitBrain *SplitSpec   `yaml:"split_brain,omitempty,flow"`
	Pause      *PauseSpec   `yaml:"pause,omitempty,flow"`
	Clocks     *ClockSpec   `yaml:"clocks,omitempty,flow"`
	Slow       *SlowSpec    `yaml:"slow,omitempty,flow"`
	Deaths     *DeathSpec   `yaml:"deaths,omitempty,flow"`
}

// DeathSpec has Count agents die for good, though never the last one, in the
// seeds that have liveness on.
type DeathSpec struct {
	Count IntRange `yaml:"count"`
	On    *Pct     `yaml:"on,omitempty"`
}

// SplitSpec cuts the cluster in two every so often, each cut lasting Last.
type SplitSpec struct {
	Every DurRange `yaml:"every"`
	Last  DurRange `yaml:"last,omitempty"`
	On    *Pct     `yaml:"on,omitempty"`
}

// PauseSpec freezes an owner mid commit for For, and with chance Takeover
// has another agent take the group meanwhile.
type PauseSpec struct {
	Every    DurRange `yaml:"every"`
	For      DurRange `yaml:"for"`
	Takeover Pct      `yaml:"takeover,omitempty"`
	On       *Pct     `yaml:"on,omitempty"`
}

// ClockSpec skews, drifts (in parts per million) and jumps agents' clocks.
type ClockSpec struct {
	Skew      DurRange `yaml:"skew,omitempty"`
	Drift     IntRange `yaml:"drift_ppm,omitempty"`
	JumpEvery DurRange `yaml:"jump_every,omitempty"`
	Jump      DurRange `yaml:"jump,omitempty"`
	On        *Pct     `yaml:"on,omitempty"`
}

// SlowSpec slows a random agent by Factor for For, every so often.
type SlowSpec struct {
	Every  DurRange `yaml:"every"`
	For    DurRange `yaml:"for"`
	Factor IntRange `yaml:"factor,omitempty"`
	On     *Pct     `yaml:"on,omitempty"`
}

// DisruptSpec churns ownership: every so often it crashes a group's owner,
// asks another agent to take the group over, or the owner to hand it off.
// The weights are percents and add up to 100.
type DisruptSpec struct {
	Every    DurRange `yaml:"every"`
	Down     DurRange `yaml:"down,omitempty"`
	Crash    int      `yaml:"crash,omitempty"`
	Takeover int      `yaml:"takeover,omitempty"`
	Handoff  int      `yaml:"handoff,omitempty"`
	// Stay is the chance a crashed agent stays down until the quiet.
	Stay Pct  `yaml:"stay,omitempty"`
	On   *Pct `yaml:"on,omitempty"`
}

// Toggle is a buggify site or a store rule: on for a seed with chance On
// (100% when left out), then firing at a rate drawn from P.
type Toggle struct {
	On *Pct
	P  PctRange
}

// IntRange is n or [lo, hi].
type IntRange [2]int

// DurRange is a duration such as 50ms, or [lo, hi].
type DurRange [2]time.Duration

// Instant is a fixed time in the run, such as 1.5s.
type Instant time.Duration

// Pct is a percentage with up to four decimals, held in parts per million.
type Pct Prob

// PctRange is a percentage or [lo, hi].
type PctRange [2]Prob

// Bounds are the two ends a client draws between. {min: 5, max: [5, 25]}
// draws the ends per seed; [lo, hi] fixes them.
type Bounds struct {
	Min, Max IntRange
}

func scalars(n *yaml.Node) ([]string, error) {
	switch {
	case n.Kind == yaml.ScalarNode:
		return []string{n.Value}, nil
	case n.Kind == yaml.SequenceNode && len(n.Content) == 2 && n.Content[0].Kind == yaml.ScalarNode && n.Content[1].Kind == yaml.ScalarNode:
		return []string{n.Content[0].Value, n.Content[1].Value}, nil
	}
	return nil, fmt.Errorf("line %d: want a value or [lo, hi]", n.Line)
}

func parsePair[T any](n *yaml.Node, parse func(string) (T, error)) ([2]T, error) {
	var out [2]T
	vals, err := scalars(n)
	if err != nil {
		return out, err
	}
	for i, v := range vals {
		if out[i], err = parse(v); err != nil {
			return out, fmt.Errorf("line %d: %w", n.Line, err)
		}
	}
	if len(vals) == 1 {
		out[1] = out[0]
	}
	return out, nil
}

func (r *IntRange) UnmarshalYAML(n *yaml.Node) error {
	v, err := parsePair(n, strconv.Atoi)
	*r = v
	return err
}

func (r *DurRange) UnmarshalYAML(n *yaml.Node) error {
	v, err := parsePair(n, time.ParseDuration)
	*r = v
	return err
}

var pctRE = regexp.MustCompile(`^([0-9]{1,3})(?:\.([0-9]{1,4}))?%?$`)

// parsePct reads a decimal percentage without floating point, so every
// platform gets the same parts per million.
func parsePct(s string) (Prob, error) {
	m := pctRE.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return 0, fmt.Errorf("%q is not a percentage", s)
	}
	whole, _ := strconv.Atoi(m[1])
	frac := 0
	if m[2] != "" {
		frac, _ = strconv.Atoi((m[2] + "000")[:4])
	}
	p := whole*10_000 + frac
	if p > int(Certain) {
		return 0, fmt.Errorf("%q is over 100%%", s)
	}
	return Prob(p), nil
}

func (p *Pct) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: want a percentage", n.Line)
	}
	v, err := parsePct(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	*p = Pct(v)
	return nil
}

func (r *PctRange) UnmarshalYAML(n *yaml.Node) error {
	v, err := parsePair(n, parsePct)
	*r = v
	return err
}

func (t *Toggle) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.MappingNode {
		return t.P.UnmarshalYAML(n)
	}
	var v struct {
		On *Pct     `yaml:"on"`
		P  PctRange `yaml:"p"`
	}
	if err := decodeStrict(n, &v); err != nil {
		return err
	}
	t.On, t.P = v.On, v.P
	return nil
}

func (b *Bounds) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.MappingNode {
		r, err := parsePair(n, strconv.Atoi)
		b.Min, b.Max = IntRange{r[0], r[0]}, IntRange{r[1], r[1]}
		return err
	}
	var v struct {
		Min IntRange `yaml:"min"`
		Max IntRange `yaml:"max"`
	}
	if err := decodeStrict(n, &v); err != nil {
		return err
	}
	b.Min, b.Max = v.Min, v.Max
	return nil
}

func decodeStrict(n *yaml.Node, v any) error {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	if err := enc.Encode(n); err != nil {
		return err
	}
	dec := yaml.NewDecoder(&buf)
	dec.KnownFields(true)
	return dec.Decode(v)
}

// ParseSpec reads and checks one scenario file. Unknown keys are errors.
func ParseSpec(raw []byte) (*Spec, error) {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var sp Spec
	if err := dec.Decode(&sp); err != nil {
		return nil, fmt.Errorf("scenario: %w", err)
	}
	if err := sp.Validate(); err != nil {
		return nil, fmt.Errorf("scenario %s: %w", sp.ID, err)
	}
	return &sp, nil
}

// What a topic of a scenario may have.
const (
	maxPartitions = 64
	maxGroupSize  = 16
)

var (
	idRE        = regexp.MustCompile(`^SC-[0-9]{2}$`)
	nameRE      = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*$`)
	invariantRE = regexp.MustCompile(`^INV-[0-9]{2}$`)
)

var faultKinds = func() map[string]FaultKind {
	m := map[string]FaultKind{}
	for k := LostReply; k <= Corrupt; k++ {
		m[k.String()] = k
	}
	return m
}()

func parseOp(s string) (store.Op, bool) {
	if s == "" {
		return 0, true
	}
	for _, op := range []store.Op{store.OpPut, store.OpGet, store.OpList} {
		if op.String() == s {
			return op, true
		}
	}
	return 0, false
}

// Validate checks everything a run could trip over later.
func (sp *Spec) Validate() error {
	var errs []error
	bad := func(f string, args ...any) { errs = append(errs, fmt.Errorf(f, args...)) }
	ints := func(what string, r IntRange, lo, hi int) {
		if r[0] > r[1] || r[0] < lo || r[1] > hi {
			bad("%s %v must lie within %d..%d, low end first", what, r, lo, hi)
		}
	}
	durs := func(what string, r DurRange, hi time.Duration) {
		if r[0] > r[1] || r[0] < 0 || r[1] > hi {
			bad("%s %v must lie within 0..%v, low end first", what, r, hi)
		}
	}
	pcts := func(what string, r PctRange) {
		if r[0] > r[1] {
			bad("%s: low end first", what)
		}
	}
	bounds := func(what string, b Bounds, lo, hi int) {
		ints(what+" min", b.Min, lo, hi)
		ints(what+" max", b.Max, lo, hi)
	}
	if !idRE.MatchString(sp.ID) {
		bad("id %q is not SC-NN", sp.ID)
	}
	if !nameRE.MatchString(sp.Name) {
		bad("name %q is not lower case words joined by single hyphens", sp.Name)
	}
	if strings.TrimSpace(sp.About) == "" {
		bad("about is empty")
	}
	if len(sp.Invariants) == 0 {
		bad("no invariants")
	}
	for _, inv := range sp.Invariants {
		if !invariantRE.MatchString(inv) {
			bad("invariant %q is not INV-NN", inv)
		}
	}
	c := sp.Cluster
	ints("agents", c.Agents, 1, 8)
	if c.CGSize < 0 || c.CGSize > maxGroupSize {
		bad("cg_size %d must lie within 0..%d", c.CGSize, maxGroupSize)
	}
	if len(c.Topics) == 0 {
		bad("no topics")
	}
	seen := map[string]bool{}
	for _, t := range c.Topics {
		if err := format.ValidateTopic(t.Name); err != nil {
			bad("topic: %v", err)
		}
		if seen[t.Name] {
			bad("topic %s twice", t.Name)
		}
		seen[t.Name] = true
		ints("partitions of "+t.Name, t.Partitions, 1, maxPartitions)
		ints("cg_size of "+t.Name, t.CGSize, 1, maxGroupSize)
	}
	if r := c.Retention; r != nil {
		durs("retention every", r.Every, time.Minute)
		durs("retention age", r.Age, time.Hour)
		ints("retention bytes", r.Bytes, 0, 1<<30)
		if r.Every[0] <= 0 {
			bad("retention every must be positive")
		}
	}
	w := sp.Workload
	ints("producers", w.Producers, 0, 64)
	ints("consumers", w.Consumers, 0, 64)
	bounds("batches", w.Batches, 0, 1000)
	bounds("records", w.Records, 1, 1000)
	bounds("value_bytes", w.ValueBytes, 0, 1<<20)
	durs("think", w.Think, time.Minute)
	pcts("rate_change", w.RateChange)
	ints("groups", w.Groups, 0, 16)
	if w.Groups[1] > 0 {
		bounds("members", w.Members, 1, 8)
	}
	pcts("member_crash", w.MemberCrash)
	if a := w.Admin; a != nil {
		durs("admin every", a.Every, time.Minute)
		if a.Every[0] <= 0 {
			bad("admin every must be positive")
		}
		ints("admin topics", a.Topics, 0, 16)
		bounds("admin partitions", a.Partitions, 1, 16)
		bounds("admin grow", a.Grow, 1, 16)
		ints("admin cg_size", a.CGSize, 0, maxGroupSize)
		bounds("admin batches", a.Batches, 1, 1000)
		durs("admin retention", a.Retention, 7*24*time.Hour)
	}
	durs("active", sp.Active, 10*time.Minute)
	if p, err := memory.ParseProfile(cmpOr(sp.Store.Profile, memory.S3Strong.String())); err != nil {
		bad("store profile: %v", err)
	} else if p.Broken() && !sp.Store.AllowUnsafe {
		bad("store profile %s breaks C1 or C2, so agents refuse it: set allow_unsafe to run on it anyway", p)
	}
	durs("max_lag", sp.Store.MaxLag, time.Minute)
	durs("max_apply_delay", sp.Store.MaxApplyDelay, DefaultMaxApplyDelay)
	for i, r := range sp.Store.Faults {
		kind, ok := faultKinds[r.Kind]
		if !ok {
			bad("fault %d: unknown kind %q", i, r.Kind)
		}
		op, ok := parseOp(r.Op)
		if !ok {
			bad("fault %d: unknown op %q", i, r.Op)
		}
		if ok && op != 0 && kind != 0 && !kind.fitsOp(op) {
			bad("fault %d: %s cannot happen to a %s", i, r.Kind, r.Op)
		}
		pcts(fmt.Sprintf("fault %d p", i), r.P)
	}
	for i, ws := range sp.Store.Windows {
		kind, ok := windowKinds[ws.Kind]
		if !ok {
			bad("window %d: unknown kind %q", i, ws.Kind)
		}
		ints(fmt.Sprintf("window %d count", i), ws.Count, 1, 20)
		durs(fmt.Sprintf("window %d for", i), ws.For, 10*time.Minute)
		if ws.At != nil {
			durs(fmt.Sprintf("window %d at", i), DurRange{time.Duration(*ws.At), time.Duration(*ws.At)}, 10*time.Minute)
		}
		if kind == Spike {
			ints(fmt.Sprintf("window %d factor", i), ws.Factor, 2, 1000)
		}
		if kind == Burst {
			ints(fmt.Sprintf("window %d rate", i), ws.Rate, 1, 100_000)
		}
	}
	if t := sp.Store.Throttle; t != nil {
		ints("throttle rate", t.Rate, 1, 100_000)
	}
	if b := sp.Store.Budget; b != nil {
		ints("budget class_a", b.ClassA, 1, 1<<30)
		ints("budget class_b", b.ClassB, 1, 1<<30)
		ints("budget reserve", b.Reserve, 0, 1<<20)
	}
	if m := sp.Store.Measured; m != nil {
		if err := m.validate(); err != nil {
			errs = append(errs, err)
		}
		if sp.Strict && m.ThrottlePerS > 0 {
			errs = append(errs, errors.New("a strict scenario allows no throttling, and measured has throttle_per_s"))
		}
	}
	if n := sp.Network; n != nil {
		pcts("network drop", n.Drop)
		pcts("network dup", n.Dup)
		pcts("network reorder", n.Reorder)
	}
	wr := sp.Writer
	ints("writer checkpoint_every", wr.CheckpointEvery, 0, 100_000)
	ints("writer hint_every", wr.HintEvery, 0, 100_000)
	durs("writer checkpoint_interval", wr.CheckpointInterval, time.Hour)
	durs("writer idle_probe", wr.IdleProbe, time.Minute)
	durs("writer max_batch_delay", wr.MaxBatchDelay, time.Second)
	if wr.Inline != nil {
		ints("writer inline bytes", wr.Inline.Bytes, 1, format.MaxInline)
	}
	if wr.Shared != nil {
		durs("writer shared linger", wr.Shared.Linger, time.Second)
	}
	if c := sp.Chaos.SplitBrain; c != nil {
		durs("split_brain every", c.Every, time.Minute)
		durs("split_brain last", c.Last, 5*time.Minute)
		if c.Every[0] <= 0 {
			bad("split_brain every must be positive")
		}
	}
	if c := sp.Chaos.Pause; c != nil {
		durs("pause every", c.Every, time.Minute)
		durs("pause for", c.For, 5*time.Minute)
		if c.Every[0] <= 0 {
			bad("pause every must be positive")
		}
	}
	if c := sp.Chaos.Clocks; c != nil {
		if c.Skew[0] > c.Skew[1] || c.Skew[0] < -time.Hour || c.Skew[1] > time.Hour {
			bad("clocks skew %v must lie within -1h..1h, low end first", c.Skew)
		}
		ints("clocks drift_ppm", c.Drift, -MaxDrift, MaxDrift)
		durs("clocks jump_every", c.JumpEvery, time.Minute)
		if c.Jump[0] > c.Jump[1] || c.Jump[0] < -time.Hour || c.Jump[1] > time.Hour {
			bad("clocks jump %v must lie within -1h..1h, low end first", c.Jump)
		}
	}
	if c := sp.Chaos.Slow; c != nil {
		durs("slow every", c.Every, time.Minute)
		durs("slow for", c.For, 5*time.Minute)
		ints("slow factor", c.Factor, 1, 1000)
		if c.Every[0] <= 0 {
			bad("slow every must be positive")
		}
	}
	if c := sp.Chaos.Deaths; c != nil {
		ints("deaths count", c.Count, 0, 7)
		if sp.Liveness == nil {
			bad("deaths need liveness: nobody else replaces the dead")
		}
	}
	if l := sp.Liveness; l != nil {
		durs("liveness heartbeat", l.Heartbeat, time.Minute)
		durs("liveness listing", l.Listing, time.Minute)
		durs("liveness lease", l.Lease, 5*time.Minute)
		durs("liveness min_dwell", l.MinDwell, time.Hour)
		if l.Heartbeat[0] <= 0 || l.Listing[0] <= 0 {
			bad("liveness heartbeat and listing must be positive")
		}
		if l.Lease[0] < 2*l.Heartbeat[1] {
			bad("liveness lease %v must be at least twice the heartbeat %v", l.Lease, l.Heartbeat)
		}
	}
	for _, site := range core.SortedKeys(sp.Buggify) {
		if !slices.Contains(env.Sites(), site) {
			bad("unknown buggify site %q", site)
		}
		pcts("buggify "+site, sp.Buggify[site].P)
	}
	if d := sp.Chaos.Disrupt; d != nil {
		durs("disrupt every", d.Every, time.Minute)
		durs("disrupt down", d.Down, 10*time.Minute)
		if d.Every[0] <= 0 {
			bad("disrupt every must be positive")
		}
		if d.Crash < 0 || d.Takeover < 0 || d.Handoff < 0 || d.Crash+d.Takeover+d.Handoff != 100 {
			bad("disrupt weights %d, %d, %d must be percents adding up to 100", d.Crash, d.Takeover, d.Handoff)
		}
	}
	if p := sp.Cluster.Prune; p != nil {
		ints("prune stride", p.Stride, 2, 1024)
	}
	o := sp.Operator
	durs("operator rolling", o.Rolling, time.Minute)
	ints("operator joins", o.Joins, 0, 7)
	ints("operator leaves", o.Leaves, 0, 7)
	if g := o.GC; g != nil {
		durs("gc every", g.Every, time.Minute)
		durs("gc grace", g.Grace, time.Hour)
		if g.Every[0] <= 0 {
			bad("gc every must be positive")
		}
	}
	if t := o.Trim; t != nil {
		durs("trim every", t.Every, time.Minute)
		ints("trim keep", t.Keep, 0, 10_000)
		if t.Every[0] <= 0 {
			bad("trim every must be positive")
		}
	}
	if err := CheckPlant(sp.Plant); err != nil {
		bad("%v", err)
	}
	if sp.Strict && (len(sp.Store.Faults) > 0 || len(sp.Store.Windows) > 0 || sp.Store.Throttle != nil || sp.Store.Budget != nil || sp.Network != nil ||
		len(sp.Buggify) > 0 || sp.Chaos != (ChaosSpec{}) || sp.Plant != "") {
		bad("a strict scenario has no faults")
	}
	return errors.Join(errs...)
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// fitsOp reports whether k can happen to an operation of kind op at all.
func (k FaultKind) fitsOp(op store.Op) bool {
	switch k {
	case ConflictBefore, ConflictAfter, DelayedApply:
		return op == store.OpPut
	case Corrupt:
		return op == store.OpGet
	default:
		return true
	}
}

// Build draws a run's config from seed.
func (sp *Spec) Build(seed uint64) Config {
	sp = sp.Fix(seed)
	cfg := Config{Seed: seed, Strict: sp.Strict, Writer: SimWriter(), Agents: agentNames(sp.Cluster.Agents[0]), Active: sp.Active[0], Plant: sp.Plant}
	for _, t := range sp.Cluster.Topics {
		cfg.Topics = append(cfg.Topics, Topic{Name: t.Name, Partitions: uint32(t.Partitions[0]), CGSize: uint32(t.CGSize[0])})
	}
	if r := sp.Cluster.Retention; r != nil {
		cfg.Retention = RetentionConfig{Every: r.Every[0], Age: r.Age[0], Bytes: int64(r.Bytes[0])}
	}
	if p := sp.Cluster.Prune; p != nil {
		cfg.Stride = format.Stride(p.Stride[0])
	}
	w := sp.Workload
	cfg.Producers, cfg.Consumers, cfg.Groups = w.Producers[0], w.Consumers[0], w.Groups[0]
	cfg.Batches, cfg.Records, cfg.ValueBytes, cfg.Members = w.Batches.ends(), w.Records.ends(), w.ValueBytes.ends(), w.Members.ends()
	cfg.Think, cfg.RateChange, cfg.MemberCrash = w.Think[0], w.RateChange[0], w.MemberCrash[0]
	if a := w.Admin; a != nil {
		cfg.Admin = AdminConfig{Every: a.Every, Topics: a.Topics[0], Partitions: a.Partitions.ends(), Grow: a.Grow.ends(), CGSize: a.CGSize[0], Batches: a.Batches.ends(), Retention: a.Retention}
	}
	st := sp.Store
	cfg.Store.Profile, _ = memory.ParseProfile(cmpOr(st.Profile, memory.S3Strong.String()))
	cfg.Store.MaxLag, cfg.AllowUnsafe = st.MaxLag[0], st.AllowUnsafe
	f := &cfg.Store.Faults
	f.MaxApplyDelay = st.MaxApplyDelay[0]
	for _, r := range st.Faults {
		op, _ := parseOp(r.Op)
		f.Rules = append(f.Rules, StoreRule{Kind: faultKinds[r.Kind], P: r.P[0], Op: op, Match: r.Match})
	}
	for _, ws := range st.Windows {
		from := time.Duration(*ws.At)
		f.Windows = append(f.Windows, Window{Kind: windowKinds[ws.Kind], From: from, Until: from + ws.For[0], Factor: ws.Factor[0], Rate: ws.Rate[0]})
	}
	if t := st.Throttle; t != nil {
		f.ThrottleRate = t.Rate[0]
	}
	if b := st.Budget; b != nil {
		cfg.Budget = store.Budget{ClassA: uint64(b.ClassA[0]), ClassB: uint64(b.ClassB[0]), Reserve: uint64(b.Reserve[0])}
		cfg.Overcommit = b.Settle != nil && *b.Settle == 0
	}
	if st.Measured != nil {
		st.Measured.apply(&cfg.Store)
	}
	if len(sp.Buggify) > 0 {
		cfg.Buggify = Buggify{}
	}
	for _, site := range core.SortedKeys(sp.Buggify) {
		cfg.Buggify[site] = sp.Buggify[site].P[0]
	}
	o := sp.Operator
	cfg.Operator = OperatorConfig{Rolling: o.Rolling, Joins: o.Joins[0], Leaves: o.Leaves[0]}
	if g := o.GC; g != nil {
		cfg.Operator.GC = GCConfig{Every: g.Every, Grace: g.Grace[0]}
	}
	if t := o.Trim; t != nil {
		cfg.Operator.Trim = TrimConfig{Every: t.Every, Keep: t.Keep[0]}
	}
	if d := sp.Chaos.Disrupt; d != nil {
		cfg.Disrupt = Disruption{Crash: d.Crash, Takeover: d.Takeover, Handoff: d.Handoff, Every: d.Every, Down: d.Down, Stay: Prob(d.Stay)}
	}
	if c := sp.Chaos.SplitBrain; c != nil {
		cfg.Split = SplitBrain{Every: c.Every, Last: c.Last}
	}
	if c := sp.Chaos.Pause; c != nil {
		cfg.Pause = PauseOwner{Every: c.Every, For: c.For, Takeover: Prob(c.Takeover)}
	}
	if c := sp.Chaos.Clocks; c != nil {
		cfg.Clocks = ClockChaos{Skew: c.Skew, Drift: c.Drift, JumpEvery: c.JumpEvery, Jump: c.Jump}
	}
	if c := sp.Chaos.Slow; c != nil {
		cfg.Slow = SlowNodes{Every: c.Every, For: c.For, Factor: c.Factor}
	}
	if c := sp.Chaos.Deaths; c != nil {
		cfg.Deaths = Deaths(c.Count[0])
	}
	if l := sp.Liveness; l != nil {
		cfg.Liveness = liveness.Config{Heartbeat: l.Heartbeat[0], Listing: l.Listing[0], Lease: l.Lease[0], MinDwell: l.MinDwell[0]}
	}
	if n := sp.Network; n != nil {
		cfg.Links = DefaultLinkConfig()
		cfg.Links.Drop, cfg.Links.Dup, cfg.Links.Reorder = n.Drop[0], n.Dup[0], n.Reorder[0]
	}
	wr := sp.Writer
	if n := wr.CheckpointEvery[0]; n > 0 {
		cfg.Writer.CheckpointEvery = uint64(n)
	}
	if d := wr.CheckpointInterval[0]; d > 0 {
		cfg.Writer.CheckpointInterval = d
	}
	if n := wr.HintEvery[0]; n > 0 {
		cfg.Writer.HintEvery = uint64(n)
	}
	if d := wr.IdleProbe[0]; d > 0 {
		cfg.Writer.IdleProbe = d
	}
	if d := wr.MaxBatchDelay[0]; d > 0 {
		cfg.Writer.MaxBatchDelay = d
	}
	if wr.Inline != nil {
		cfg.Writer.InlineBytes = wr.Inline.Bytes[0]
	}
	if wr.Shared != nil {
		cfg.Writer.Shared, cfg.Linger = true, wr.Shared.Linger[0]
	}
	return cfg
}

// Digest is the SHA-256 of a scenario file, which a bundle records.
func Digest(raw []byte) string {
	h := sha256.Sum256(raw)
	return hex.EncodeToString(h[:])
}
