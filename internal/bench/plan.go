package bench

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/bench/cost"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// Plan is a benchmark: points that differ in what it varies, each measured
// several times on a fresh log.
type Plan struct {
	// Name is that of its file.
	Name string
	ID   string
	Look
	Runs int
	// Pause goes before each run, for a store that is still busy with the one
	// before.
	Pause, Warmup, Measure time.Duration
	// Axes are what the points differ in.
	Axes   []string
	Points []Point
}

// Look is how a report presents a plan.
type Look struct {
	Title string `yaml:"title" json:"title"`
	// About says what the numbers mean.
	About string `yaml:"about" json:"about,omitempty"`
	// Show names the columns of the table.
	Show   []string `yaml:"show" json:"show"`
	Charts []Chart  `yaml:"charts" json:"charts,omitempty"`
}

// Work is what a point has done, and times.
type Work string

const (
	// Append has appends arrive at a rate.
	Append Work = "append"
	// Fetch has fetches arrive at a rate, from a log that was filled before.
	Fetch Work = "fetch"
	// Read has readers go through such a log once, as fast as they can.
	Read Work = "read"
	// Recover starts an agent on a log with a history, over and over.
	Recover Work = "recover"
)

// Point is a workload and the agents that carry it.
type Point struct {
	// Name is what sets the point apart from the others of its plan, and
	// Values the same for each axis.
	Name       string   `yaml:"-" json:"name"`
	Values     []string `yaml:"-" json:"values,omitempty"`
	Do         Work     `yaml:"do" json:"do"`
	Agents     int      `yaml:"agents" json:"agents"`
	Partitions int      `yaml:"partitions" json:"partitions"`
	CGSize     int      `yaml:"cg_size" json:"cg_size"`
	// Rate is appends or fetches a second. MiB sets it by the data that
	// appends carry instead.
	Rate float64 `yaml:"rate" json:"rate,omitempty"`
	MiB  float64 `yaml:"mib_per_second" json:"mib_per_second,omitempty"`
	// An append is one request with so many records of so many bytes.
	Records int         `yaml:"records" json:"records"`
	Bytes   config.Size `yaml:"bytes" json:"bytes"`
	// Consumers is how many follow each partition while appends arrive.
	Consumers int `yaml:"consumers" json:"consumers,omitempty"`
	// Fill is how much is appended before anything else happens.
	Fill config.Size `yaml:"fill" json:"fill,omitempty"`
	// A fetch asks for at most FetchBytes, or one block if that is more. It
	// starts anywhere, or AtEnd with the last append, and in fresh mode it
	// looks for a newer one first.
	FetchBytes config.Size `yaml:"fetch_bytes" json:"fetch_bytes,omitempty"`
	AtEnd      bool        `yaml:"at_end" json:"at_end,omitempty"`
	Fresh      bool        `yaml:"fresh" json:"fresh,omitempty"`
	Readers    int         `yaml:"readers" json:"readers,omitempty"`
	// Commits is how long the log is that an agent recovers.
	Commits int `yaml:"commits" json:"commits,omitempty"`
	// CrashEvery is how often an agent is killed, and BackAfter when it
	// starts again.
	CrashEvery config.Duration `yaml:"crash_every" json:"crash_every,omitempty"`
	BackAfter  config.Duration `yaml:"back_after" json:"back_after,omitempty"`
	// LoseReplies is the share of requests to the store that it serves and
	// nobody hears of.
	LoseReplies float64 `yaml:"lose_replies" json:"lose_replies,omitempty"`
	// Set changes settings of the agents, by their name in pipberry.yaml,
	// such as write.max_batch_delay.
	Set map[string]string `yaml:"-" json:"set,omitempty"`
}

type planFile struct {
	ID      string `yaml:"id"`
	Look    `yaml:",inline"`
	Runs    int             `yaml:"runs"`
	Pause   config.Duration `yaml:"pause"`
	Warmup  config.Duration `yaml:"warmup"`
	Measure config.Duration `yaml:"measure"`
	Base    yaml.Node       `yaml:"base"`
	// Vary has a list of values for each key, or under a name of its own
	// what to call several settings at once and what they are. Every
	// combination is a point.
	Vary yaml.Node `yaml:"vary"`
}

// Cut is what to do differently than planned. Zero values change nothing.
type Cut struct {
	// Only keeps the points with this in their name.
	Only            string
	Runs            int
	Warmup, Measure time.Duration
}

func ReadPlan(path string, c Cut) (*Plan, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	p, err := ParsePlan(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	p.Name = strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	p.Runs, p.Warmup, p.Measure = cmp.Or(c.Runs, p.Runs), cmp.Or(c.Warmup, p.Warmup), cmp.Or(c.Measure, p.Measure)
	p.Points = slices.DeleteFunc(p.Points, func(at Point) bool { return !strings.Contains(at.Name, c.Only) })
	if len(p.Points) == 0 {
		return nil, fmt.Errorf("%s has no point with %q in its name", path, c.Only)
	}
	return p, nil
}

func ParsePlan(raw []byte) (*Plan, error) {
	f := planFile{Runs: 3, Warmup: config.Duration(5 * time.Second), Measure: config.Duration(15 * time.Second), Look: Look{Show: []string{"mib", "p50", "p99", "counted", "off"}}}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, err
	}
	if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		return nil, errors.New("one YAML document expected")
	}
	switch {
	case f.ID == "" || strings.ContainsAny(f.ID, "/\\ ") || f.Title == "":
		return nil, errors.New("a plan needs an id without spaces or slashes, and a title")
	case f.Runs < 1 || f.Pause < 0 || f.Warmup < 0 || f.Measure <= 0:
		return nil, errors.New("a plan needs at least one run and time to measure")
	}
	if _, err := shown(f.Show, nil); err != nil {
		return nil, fmt.Errorf("show: %w", err)
	}
	base := Point{Do: Append, Agents: 1, Partitions: 1, CGSize: 1, Rate: 100, Records: 1, Bytes: 1024, FetchBytes: 1 << 20, Readers: 1, BackAfter: config.Duration(time.Second)}
	if err := base.apply(pairs(&f.Base)); err != nil {
		return nil, fmt.Errorf("base: %w", err)
	}
	f.About = strings.TrimSpace(f.About)
	p := &Plan{ID: f.ID, Look: f.Look, Runs: f.Runs, Pause: f.Pause.D(), Warmup: f.Warmup.D(), Measure: f.Measure.D(), Points: []Point{base}}
	for _, axis := range pairs(&f.Vary) {
		steps := axis.steps()
		if len(steps) == 0 {
			return nil, fmt.Errorf("vary: %s needs a list of values, or names with settings", axis.key)
		}
		p.Axes = append(p.Axes, axis.short())
		var next []Point
		for _, at := range p.Points {
			for _, s := range steps {
				point := at
				point.Set = maps.Clone(at.Set)
				if err := point.apply(s.set); err != nil {
					return nil, fmt.Errorf("vary: %w", err)
				}
				point.Values = append(slices.Clip(at.Values), s.value)
				point.Name = strings.TrimPrefix(at.Name+", "+s.name, ", ")
				next = append(next, point)
			}
		}
		p.Points = next
	}
	for i := range p.Points {
		if err := p.Points[i].settle(); err != nil {
			return nil, fmt.Errorf("%s: %w", cmp.Or(p.Points[i].Name, "base"), err)
		}
	}
	for _, c := range p.Charts {
		if err := c.check(p.Axes, p.Points); err != nil {
			return nil, fmt.Errorf("charts: %w", err)
		}
	}
	return p, nil
}

type pair struct {
	key   string
	value *yaml.Node
}

func pairs(n *yaml.Node) []pair {
	var out []pair
	for i := 0; i+1 < len(n.Content); i += 2 {
		out = append(out, pair{n.Content[i].Value, n.Content[i+1]})
	}
	return out
}

func (axis pair) short() string { return axis.key[strings.LastIndexByte(axis.key, '.')+1:] }

type step struct {
	name, value string
	set         []pair
}

func (axis pair) steps() []step {
	var out []step
	if axis.value.Kind == yaml.SequenceNode {
		for _, v := range axis.value.Content {
			out = append(out, step{axis.short() + "=" + v.Value, v.Value, []pair{{axis.key, v}}})
		}
	}
	if axis.value.Kind == yaml.MappingNode {
		for _, v := range pairs(axis.value) {
			out = append(out, step{v.key, v.key, pairs(v.value)})
		}
	}
	return out
}

// apply sets fields of the point, or for a key with a dot, a setting of its
// agents.
func (p *Point) apply(set []pair) error {
	for _, kv := range set {
		if strings.Contains(kv.key, ".") {
			if kv.value.Kind != yaml.ScalarNode {
				return fmt.Errorf("%s needs a plain value", kv.key)
			}
			if p.Set == nil {
				p.Set = map[string]string{}
			}
			p.Set[kv.key] = kv.value.Value
			continue
		}
		raw, err := yaml.Marshal(map[string]*yaml.Node{kv.key: kv.value})
		if err != nil {
			return err
		}
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true)
		if err := dec.Decode(p); err != nil {
			return fmt.Errorf("%s: %w", kv.key, err)
		}
	}
	return nil
}

func (p *Point) settle() error {
	if p.MiB > 0 {
		p.Rate = p.MiB * (1 << 20) / float64(p.Records) / float64(p.Bytes)
	}
	switch {
	case p.Agents < 1 || p.Partitions < 1 || p.CGSize < 1:
		return errors.New("agents, partitions and cg_size are at least 1")
	case !(p.Rate > 0) || p.Records < 1 || p.Bytes < 1:
		return errors.New("rate, records and bytes are above 0")
	case float64(p.Records)*(float64(p.Bytes)+64) > pipberry.MaxRecordBytes:
		return fmt.Errorf("an append of %d records of %v is too large for one request", p.Records, p.Bytes)
	case p.CrashEvery < 0 || p.BackAfter < 0 || p.CrashEvery > 0 && p.CrashEvery <= p.BackAfter:
		return errors.New("crash_every is longer than back_after, or 0 for never")
	case p.Fill < 0 || p.FetchBytes < 1:
		return errors.New("fill is not below 0, and fetch_bytes is above it")
	case p.Consumers < 0 || p.Consumers > 0 && p.Do != Append:
		return errors.New("consumers follow appends, and there are none or more of them")
	case !(p.LoseReplies >= 0 && p.LoseReplies < 1):
		return errors.New("lose_replies is a share from 0 to below 1")
	}
	switch p.Do {
	case Append:
	case Fetch, Read:
		if p.Fill == 0 || p.Readers < 1 || p.Readers > p.Partitions {
			return fmt.Errorf("to %s takes a log to fill, and readers have at least a partition each", p.Do)
		}
	case Recover:
		if p.Commits < 1 || p.Agents*p.Partitions != 1 {
			return errors.New("to recover takes a log of commits, with one agent and one partition")
		}
	default:
		return fmt.Errorf("do is %s, %s, %s or %s, not %q", Append, Fetch, Read, Recover, p.Do)
	}
	return p.check()
}

// fills is how many appends it takes to fill a partition.
func (p *Point) fills() int {
	each := float64(p.Records) * float64(p.Bytes) * float64(p.Partitions)
	return int(math.Ceil(float64(p.Fill) / each))
}

// OnlyLocal says why a point must not run on a store that sends a bill.
func (p *Point) OnlyLocal() string {
	switch {
	case p.Do == Recover:
		return "it writes a history one object at a time"
	case p.CrashEvery > 0:
		return "it kills agents, and what they did not book is lost"
	case p.LoseReplies > 0:
		return "it puts a proxy in front of the store"
	}
	return ""
}

// lossy says whether some point loses replies. Then all go through the same
// proxy, so that it is not taken for the loss.
func (p *Plan) lossy() bool {
	return slices.ContainsFunc(p.Points, func(at Point) bool { return at.LoseReplies > 0 })
}

const (
	mostBehind      = 20_000
	mostBytesBehind = 128 << 20
)

func (p *Point) arrivals(seed uint64) Load {
	return Load{Partitions: p.Partitions, Rate: p.Rate, Seed: seed, Behind: min(mostBehind, max(1, mostBytesBehind/(p.Records*int(p.Bytes))))}
}

// Overrides are the settings of the point the way the environment of an
// agent would have them.
func (p *Point) Overrides() []string {
	var env []string
	for _, k := range slices.Sorted(maps.Keys(p.Set)) {
		env = append(env, envName(k)+"="+p.Set[k])
	}
	return env
}

func envName(setting string) string {
	return config.EnvPrefix + strings.ToUpper(strings.ReplaceAll(setting, ".", "_"))
}

// check tries the settings on an agent that has no others.
func (p *Point) check() error {
	known := config.EnvKeys()
	var names []string
	for k := range p.Set {
		if !slices.Contains(known, envName(k)) {
			return fmt.Errorf("no setting is called %s", k)
		}
		names = append(names, envName(k), k)
	}
	cfg, err := config.Load("", p.Overrides())
	if err != nil {
		return errors.New(strings.NewReplacer(names...).Replace(err.Error()))
	}
	if most := cfg.Write.MaxBatchBytes; p.Records*(writer.RecordSize(&format.Record{})+int(p.Bytes)) > int(most) {
		return fmt.Errorf("an append of %d records of %v is larger than write.max_batch_bytes, %v", p.Records, p.Bytes, most)
	}
	return nil
}

func (p *Point) Groups() int { return (p.Partitions + p.CGSize - 1) / p.CGSize }

// Data is how many bytes of records arrive a second.
func (p *Point) Data() float64 { return p.Rate * float64(p.Records) * float64(p.Bytes) }

// Load is the point as the cost model sees it, on agents with this config.
// Fetches are taken to find nothing in a cache.
func (p *Point) Load(cfg config.Config) (cost.Load, error) {
	l := Upkeep(cfg)
	l.Agents = p.Agents
	if p.Do != Append {
		l.Idle, l.Readers = p.Groups(), 1
		if p.Do == Fetch {
			l.Fetches = p.Rate * (1 + math.Ceil(float64(p.FetchBytes)/float64(p.Records)/float64(p.Bytes)))
		}
		if p.Do == Read {
			// Nobody looks at the head of a log that is not being read.
			looks := cost.Load{Idle: min(p.Readers, p.Groups()), Readers: 1, Refresh: l.Refresh, Pruned: l.Pruned}
			l.Readers, l.Fetches = 0, looks.Rates().Get
		}
		return l, l.Validate()
	}
	l.Groups, l.Partitions, l.Appends, l.BytesPerSecond = p.Groups(), p.Partitions, p.Rate, p.Data()
	if p.Consumers > 0 {
		// They ask the owner, as those do who append.
		l.Readers, l.FetchBytes = 1, int64(p.FetchBytes)
	}
	if l.Ticks = cfg.Write.SharedSegments; l.Ticks {
		l.Layout = cost.Shared
	}
	if l.BytesPerSecond <= l.Commits()*float64(cfg.Write.InlineThreshold) {
		l.Layout = cost.Inline
	}
	return l, l.Validate()
}

// Needs is what a run of the point sends, give or take: its load, the log
// before that, what it takes to start and stop, and to list what is deleted.
func (p *Plan) Needs(at *Point, l cost.Load) store.Usage {
	const setup = 15 * time.Second
	u, fill := l.Over(p.Warmup+p.Measure+setup), uint64(at.fills()*at.Partitions)
	u.Put += 2*fill + uint64(10*at.Agents+5*at.Groups())
	u.List += u.Put/1000 + 5
	u.Get += uint64(10*at.Agents + 10*at.Groups())
	if at.Do == Read {
		u.Get += fill
	}
	return u
}

// Upkeep is what an agent with this config sends of its own accord, and how
// it flushes.
func Upkeep(cfg config.Config) cost.Load {
	return cost.Load{
		Agents: 1, Flush: cfg.Write.MaxBatchDelay.D(), BatchBytes: int64(cfg.Write.MaxBatchBytes), Layout: cost.Separate,
		Heartbeat: cfg.Liveness.HeartbeatInterval.D(), Listing: cfg.Liveness.ListingInterval.D(), IdleProbe: server.DefaultIdleProbe,
		HintEvery: server.DefaultHintEvery, HintInterval: server.DefaultHintInterval,
		CheckpointEvery: uint64(cfg.Checkpoint.EveryGenerations), CheckpointInterval: cfg.Checkpoint.MaxInterval.D(), CheckpointBlocks: server.DefaultCheckpointBlocks,
		FetchBytes: reader.DefaultMaxFetchBytes, Refresh: cfg.Read.HeadRefresh.D(), Pruned: cfg.GC.PruneChain,
	}
}
