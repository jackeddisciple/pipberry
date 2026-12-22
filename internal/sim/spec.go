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
	Invariants []string          `yaml:"invariants"`
	Strict     bool              `yaml:"strict"`
	Cluster    ClusterSpec       `yaml:"cluster"`
	Workload   WorkloadSpec      `yaml:"workload"`
	Active     DurRange          `yaml:"active"`
	Store      StoreSpec         `yaml:"store"`
	Buggify    map[string]Toggle `yaml:"buggify"`
	Chaos      ChaosSpec         `yaml:"chaos"`
	Operator   OperatorSpec      `yaml:"operator"`
	Network    *NetworkSpec      `yaml:"network"`
	Writer     WriterSpec        `yaml:"writer"`
	// Plant turns on a planted bug, for scenarios that prove a check works.
	Plant string `yaml:"plant"`
}

// OperatorSpec is the operator's work: rolling restarts with handoffs,
// agents joining and leaving, and GC passes.
type OperatorSpec struct {
	Rolling DurRange `yaml:"rolling"`
	Joins   IntRange `yaml:"joins"`
	Leaves  IntRange `yaml:"leaves"`
	GC      *GCSpec  `yaml:"gc"`
}

type GCSpec struct {
	Every DurRange `yaml:"every"`
	Grace DurRange `yaml:"grace"`
}

type ClusterSpec struct {
	Agents IntRange    `yaml:"agents"`
	Topics []TopicSpec `yaml:"topics"`
}

type TopicSpec struct {
	Name       string   `yaml:"name"`
	Partitions IntRange `yaml:"partitions"`
	CGSize     IntRange `yaml:"cg_size"`
}

type WorkloadSpec struct {
	Producers  IntRange `yaml:"producers"`
	Consumers  IntRange `yaml:"consumers"`
	Batches    Bounds   `yaml:"batches"`
	Records    Bounds   `yaml:"records"`
	ValueBytes Bounds   `yaml:"value_bytes"`
	// Think is the most a producer waits between batches; RateChange is the
	// chance per batch that it switches between steady, burst and slow.
	Think      DurRange `yaml:"think"`
	RateChange PctRange `yaml:"rate_change"`
	// Groups are consumer groups, each with Members sharing one partition
	// and committing offsets; MemberCrash is the chance per poll a member
	// crashes and resumes from the committed offset.
	Groups      IntRange   `yaml:"groups"`
	Members     Bounds     `yaml:"members"`
	MemberCrash PctRange   `yaml:"member_crash"`
	Admin       *AdminSpec `yaml:"admin"`
}

// AdminSpec creates, grows and alters topics during the active phase.
type AdminSpec struct {
	Every      DurRange `yaml:"every"`
	Topics     IntRange `yaml:"topics"`
	Partitions Bounds   `yaml:"partitions"`
	Grow       Bounds   `yaml:"grow"`
	Batches    Bounds   `yaml:"batches"`
}

type StoreSpec struct {
	Profile string `yaml:"profile"`
	// AllowUnsafe is needed for a profile that breaks C1 or C2: without it
	// every agent refuses to start.
	AllowUnsafe   bool         `yaml:"allow_unsafe"`
	MaxLag        DurRange     `yaml:"max_lag"`
	MaxApplyDelay DurRange     `yaml:"max_apply_delay"`
	Faults        []RuleSpec   `yaml:"faults"`
	Windows       []WindowSpec `yaml:"windows"`
	Throttle      *RateSpec    `yaml:"throttle"`
	Budget        *BudgetSpec  `yaml:"budget"`
}

// WindowSpec places Count windows of a kind, each lasting For, at random
// in the active phase.
type WindowSpec struct {
	Kind   string   `yaml:"kind"`
	Count  IntRange `yaml:"count"`
	For    DurRange `yaml:"for"`
	Factor IntRange `yaml:"factor"`
	Rate   IntRange `yaml:"rate"`
	On     *Pct     `yaml:"on"`
}

// RateSpec throttles each prefix to Rate requests a second all run long.
type RateSpec struct {
	Rate IntRange `yaml:"rate"`
	On   *Pct     `yaml:"on"`
}

// BudgetSpec caps each agent incarnation's requests, so the guard refuses
// some mid run. When the world goes quiet the operator lifts the cap and
// restarts the agents it stopped.
type BudgetSpec struct {
	ClassA  IntRange `yaml:"class_a"`
	ClassB  IntRange `yaml:"class_b"`
	Reserve IntRange `yaml:"reserve"`
	On      *Pct     `yaml:"on"`
}

// NetworkSpec is how every link misbehaves.
type NetworkSpec struct {
	Drop    PctRange `yaml:"drop"`
	Dup     PctRange `yaml:"dup"`
	Reorder PctRange `yaml:"reorder"`
	On      *Pct     `yaml:"on"`
}

// WriterSpec overrides the writer's housekeeping knobs. Zero keeps the
// simulation's default.
type WriterSpec struct {
	CheckpointEvery    IntRange `yaml:"checkpoint_every"`
	CheckpointInterval DurRange `yaml:"checkpoint_interval"`
	HintEvery          IntRange `yaml:"hint_every"`
	IdleProbe          DurRange `yaml:"idle_probe"`
	MaxBatchDelay      DurRange `yaml:"max_batch_delay"`
}

var windowKinds = map[string]WindowKind{
	OutageFail.String(): OutageFail, OutageHang.String(): OutageHang, QuorumLoss.String(): QuorumLoss,
	Spike.String(): Spike, Burst.String(): Burst,
}

// RuleSpec is a store rule that is on for a seed with chance On, at a rate
// drawn from P.
type RuleSpec struct {
	Kind  string   `yaml:"kind"`
	Op    string   `yaml:"op"`
	Match string   `yaml:"match"`
	P     PctRange `yaml:"p"`
	On    *Pct     `yaml:"on"`
}

type ChaosSpec struct {
	Disrupt    *DisruptSpec `yaml:"disrupt"`
	SplitBrain *SplitSpec   `yaml:"split_brain"`
	Pause      *PauseSpec   `yaml:"pause"`
	Clocks     *ClockSpec   `yaml:"clocks"`
	Slow       *SlowSpec    `yaml:"slow"`
}

// SplitSpec cuts the cluster in two every so often, each cut lasting Last.
type SplitSpec struct {
	Every DurRange `yaml:"every"`
	Last  DurRange `yaml:"last"`
	On    *Pct     `yaml:"on"`
}

// PauseSpec freezes an owner mid commit for For, and with chance Takeover
// has another agent take the group meanwhile.
type PauseSpec struct {
	Every    DurRange `yaml:"every"`
	For      DurRange `yaml:"for"`
	Takeover Pct      `yaml:"takeover"`
	On       *Pct     `yaml:"on"`
}

// ClockSpec skews, drifts (in parts per million) and jumps agents' clocks.
type ClockSpec struct {
	Skew      DurRange `yaml:"skew"`
	Drift     IntRange `yaml:"drift_ppm"`
	JumpEvery DurRange `yaml:"jump_every"`
	Jump      DurRange `yaml:"jump"`
	On        *Pct     `yaml:"on"`
}

// SlowSpec slows a random agent by Factor for For, every so often.
type SlowSpec struct {
	Every  DurRange `yaml:"every"`
	For    DurRange `yaml:"for"`
	Factor IntRange `yaml:"factor"`
	On     *Pct     `yaml:"on"`
}

// DisruptSpec churns ownership: every so often it crashes a group's owner,
// asks another agent to take the group over, or the owner to hand it off.
// The weights are percents and add up to 100.
type DisruptSpec struct {
	Every    DurRange `yaml:"every"`
	Down     DurRange `yaml:"down"`
	Crash    int      `yaml:"crash"`
	Takeover int      `yaml:"takeover"`
	Handoff  int      `yaml:"handoff"`
	// Stay is the chance a crashed agent stays down until the quiet.
	Stay Pct  `yaml:"stay"`
	On   *Pct `yaml:"on"`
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

// Pct is a percentage with up to four decimals, held in parts per million.
type Pct Prob

// PctRange is a percentage or [lo, hi].
type PctRange [2]Prob

// Bounds are the two ends a client draws between. {min: 5, max: [5, 25]}
// draws the ends per seed; [lo, hi] fixes them.
type Bounds struct {
	Min, Max IntRange
	set      bool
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
	b.set = true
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

func (r IntRange) Draw(s *Stream) int { return between(s, r[0], r[1]) }

func (r DurRange) Draw(s *Stream) time.Duration { return s.Between(r[0], r[1]) }

func (r PctRange) Draw(s *Stream) Prob {
	return Prob(s.Between(time.Duration(r[0]), time.Duration(r[1])))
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

func (b Bounds) Draw(s *Stream) [2]int {
	lo, hi := b.Min.Draw(s), b.Max.Draw(s)
	return [2]int{min(lo, hi), hi}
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
		ints("partitions of "+t.Name, t.Partitions, 1, 64)
		ints("cg_size of "+t.Name, t.CGSize, 1, 16)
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
		bounds("admin batches", a.Batches, 1, 1000)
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
	e := NewEntropy(seed)
	s := e.Stream("scenario/params")
	cfg := Config{Seed: seed, Strict: sp.Strict, Writer: SimWriter()}
	cfg.Agents = agentNames(sp.Cluster.Agents.Draw(s))
	for _, t := range sp.Cluster.Topics {
		cfg.Topics = append(cfg.Topics, Topic{Name: t.Name, Partitions: uint32(t.Partitions.Draw(s)), CGSize: uint32(t.CGSize.Draw(s))})
	}
	w := sp.Workload
	cfg.Producers, cfg.Consumers = w.Producers.Draw(s), w.Consumers.Draw(s)
	cfg.Batches, cfg.Records, cfg.ValueBytes = w.Batches.Draw(s), w.Records.Draw(s), w.ValueBytes.Draw(s)
	cfg.Think = w.Think.Draw(s)
	cfg.Active = sp.Active.Draw(s)
	cs := e.Stream("scenario/clients")
	cfg.RateChange = w.RateChange.Draw(cs)
	cfg.Groups, cfg.Members, cfg.MemberCrash = w.Groups.Draw(cs), w.Members.Draw(cs), w.MemberCrash.Draw(cs)
	if a := w.Admin; a != nil {
		as := e.Stream("scenario/admin")
		cfg.Admin = AdminConfig{Every: a.Every, Topics: a.Topics.Draw(as), Partitions: a.Partitions.Draw(as), Grow: a.Grow.Draw(as), Batches: a.Batches.Draw(as)}
		if cfg.Admin.Topics == 0 {
			cfg.Admin = AdminConfig{}
		}
	}

	fs := e.Stream("scenario/faults")
	profile, _ := memory.ParseProfile(cmpOr(sp.Store.Profile, memory.S3Strong.String()))
	cfg.Store.Profile, cfg.Store.MaxLag = profile, sp.Store.MaxLag.Draw(fs)
	cfg.AllowUnsafe = sp.Store.AllowUnsafe
	cfg.Store.Faults.MaxApplyDelay = sp.Store.MaxApplyDelay.Draw(fs)
	for _, r := range sp.Store.Faults {
		if on(fs, r.On) {
			op, _ := parseOp(r.Op)
			cfg.Store.Faults.Rules = append(cfg.Store.Faults.Rules, StoreRule{Kind: faultKinds[r.Kind], P: r.P.Draw(fs), Op: op, Match: r.Match})
		}
	}

	bs := e.Stream("scenario/buggify")
	if len(sp.Buggify) > 0 {
		cfg.Buggify = Buggify{}
	}
	for _, site := range core.SortedKeys(sp.Buggify) {
		t := sp.Buggify[site]
		if on(bs, t.On) {
			cfg.Buggify[site] = t.P.Draw(bs)
		}
	}
	ops := e.Stream("scenario/operator")
	o := sp.Operator
	cfg.Operator = OperatorConfig{Rolling: o.Rolling, Joins: o.Joins.Draw(ops), Leaves: o.Leaves.Draw(ops)}
	if g := o.GC; g != nil {
		cfg.Operator.GC = GCConfig{Every: g.Every, Grace: g.Grace.Draw(ops)}
	}
	cfg.Plant = sp.Plant
	sp.buildStore(fs, &cfg)
	ch := e.Stream("scenario/chaos")
	if d := sp.Chaos.Disrupt; d != nil && on(ch, d.On) {
		cfg.Disrupt = Disruption{Crash: d.Crash, Takeover: d.Takeover, Handoff: d.Handoff, Every: d.Every, Down: d.Down, Stay: Prob(d.Stay)}
	}
	if c := sp.Chaos.SplitBrain; c != nil && on(ch, c.On) {
		cfg.Split = SplitBrain{Every: c.Every, Last: c.Last}
	}
	if c := sp.Chaos.Pause; c != nil && on(ch, c.On) {
		cfg.Pause = PauseOwner{Every: c.Every, For: c.For, Takeover: Prob(c.Takeover)}
	}
	if c := sp.Chaos.Clocks; c != nil && on(ch, c.On) {
		cfg.Clocks = ClockChaos{Skew: c.Skew, Drift: c.Drift, JumpEvery: c.JumpEvery, Jump: c.Jump}
	}
	if c := sp.Chaos.Slow; c != nil && on(ch, c.On) {
		cfg.Slow = SlowNodes{Every: c.Every, For: c.For, Factor: c.Factor}
	}
	if n := sp.Network; n != nil {
		ns := e.Stream("scenario/network")
		if on(ns, n.On) {
			cfg.Links = DefaultLinkConfig()
			cfg.Links.Drop, cfg.Links.Dup, cfg.Links.Reorder = n.Drop.Draw(ns), n.Dup.Draw(ns), n.Reorder.Draw(ns)
		}
	}
	ws, wr := e.Stream("scenario/writer"), sp.Writer
	if n := wr.CheckpointEvery.Draw(ws); n > 0 {
		cfg.Writer.CheckpointEvery = uint64(n)
	}
	if d := wr.CheckpointInterval.Draw(ws); d > 0 {
		cfg.Writer.CheckpointInterval = d
	}
	if n := wr.HintEvery.Draw(ws); n > 0 {
		cfg.Writer.HintEvery = uint64(n)
	}
	if d := wr.IdleProbe.Draw(ws); d > 0 {
		cfg.Writer.IdleProbe = d
	}
	if d := wr.MaxBatchDelay.Draw(ws); d > 0 {
		cfg.Writer.MaxBatchDelay = d
	}
	return cfg
}

// buildStore places windows and draws the throttle and budget, after the
// rules in the faults stream.
func (sp *Spec) buildStore(fs *Stream, cfg *Config) {
	active := cfg.Active
	if active <= 0 {
		active = 10 * time.Second
	}
	f := &cfg.Store.Faults
	for _, ws := range sp.Store.Windows {
		if !on(fs, ws.On) {
			continue
		}
		for range ws.Count.Draw(fs) {
			last := ws.For.Draw(fs)
			from := fs.Between(0, max(active-last, 0))
			f.Windows = append(f.Windows, Window{Kind: windowKinds[ws.Kind], From: from, Until: from + last, Factor: ws.Factor.Draw(fs), Rate: ws.Rate.Draw(fs)})
		}
	}
	if t := sp.Store.Throttle; t != nil && on(fs, t.On) {
		f.ThrottleRate = t.Rate.Draw(fs)
	}
	if b := sp.Store.Budget; b != nil && on(fs, b.On) {
		cfg.Budget = store.Budget{ClassA: uint64(b.ClassA.Draw(fs)), ClassB: uint64(b.ClassB.Draw(fs)), Reserve: uint64(b.Reserve.Draw(fs))}
	}
}

// Digest is the SHA-256 of a scenario file, which a bundle records.
func Digest(raw []byte) string {
	h := sha256.Sum256(raw)
	return hex.EncodeToString(h[:])
}
