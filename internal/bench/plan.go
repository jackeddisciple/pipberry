package bench

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/bench/cost"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/server"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// Plan is a benchmark: points that differ in what it varies, each measured
// several times on a fresh log.
type Plan struct {
	ID    string
	Title string
	// About says what the numbers mean, for the report.
	About           string
	Runs            int
	Warmup, Measure time.Duration
	// Show names the columns of its table.
	Show   []string
	Points []Point
}

// Point is a workload and the agents that carry it.
type Point struct {
	// Name is what sets the point apart from the others of its plan.
	Name       string `yaml:"-" json:"name"`
	Agents     int    `yaml:"agents" json:"agents"`
	Partitions int    `yaml:"partitions" json:"partitions"`
	CGSize     int    `yaml:"cg_size" json:"cg_size"`
	// Rate is appends a second. MiB sets it by the data they carry instead.
	Rate float64 `yaml:"rate" json:"rate"`
	MiB  float64 `yaml:"mib_per_second" json:"mib_per_second,omitempty"`
	// An append is one request with so many records of so many bytes.
	Records int         `yaml:"records" json:"records"`
	Bytes   config.Size `yaml:"bytes" json:"bytes"`
	// Set changes settings of the agents, by their name in pipberry.yaml,
	// such as write.max_batch_delay.
	Set map[string]string `yaml:"-" json:"set,omitempty"`
}

type planFile struct {
	ID      string          `yaml:"id"`
	Title   string          `yaml:"title"`
	About   string          `yaml:"about"`
	Runs    int             `yaml:"runs"`
	Warmup  config.Duration `yaml:"warmup"`
	Measure config.Duration `yaml:"measure"`
	Show    []string        `yaml:"show"`
	Base    yaml.Node       `yaml:"base"`
	// Vary has a list of values for each key: every combination is a point.
	Vary yaml.Node `yaml:"vary"`
}

func ReadPlan(path string) (*Plan, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	p, err := ParsePlan(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return p, nil
}

func ParsePlan(raw []byte) (*Plan, error) {
	f := planFile{Runs: 3, Warmup: config.Duration(10 * time.Second), Measure: config.Duration(30 * time.Second), Show: []string{"mib", "p50", "p99", "counted", "off"}}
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
	case f.Runs < 1 || f.Warmup < 0 || f.Measure <= 0:
		return nil, errors.New("a plan needs at least one run and time to measure")
	}
	if _, err := shown(f.Show, nil); err != nil {
		return nil, fmt.Errorf("show: %w", err)
	}
	base := Point{Agents: 1, Partitions: 1, CGSize: 1, Rate: 100, Records: 1, Bytes: 1024}
	if err := base.apply(pairs(&f.Base)); err != nil {
		return nil, fmt.Errorf("base: %w", err)
	}
	p := &Plan{ID: f.ID, Title: f.Title, About: strings.TrimSpace(f.About), Runs: f.Runs, Warmup: f.Warmup.D(), Measure: f.Measure.D(), Show: f.Show, Points: []Point{base}}
	for _, axis := range pairs(&f.Vary) {
		var next []Point
		if axis.value.Kind != yaml.SequenceNode || len(axis.value.Content) == 0 {
			return nil, fmt.Errorf("vary: %s needs a list of values", axis.key)
		}
		for _, at := range p.Points {
			for _, v := range axis.value.Content {
				point := at
				point.Set = maps.Clone(at.Set)
				if err := point.apply([]pair{{axis.key, v}}); err != nil {
					return nil, fmt.Errorf("vary: %w", err)
				}
				short := axis.key[strings.LastIndexByte(axis.key, '.')+1:]
				point.Name = strings.TrimSpace(at.Name + " " + short + "=" + v.Value)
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
	}
	return p.check()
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
	if _, err := config.Load("", p.Overrides()); err != nil {
		return errors.New(strings.NewReplacer(names...).Replace(err.Error()))
	}
	return nil
}

func (p *Point) Groups() int { return (p.Partitions + p.CGSize - 1) / p.CGSize }

// Data is how many bytes of records arrive a second.
func (p *Point) Data() float64 { return p.Rate * float64(p.Records) * float64(p.Bytes) }

// Load is the point as the cost model sees it, on agents with this config.
func (p *Point) Load(cfg config.Config) (cost.Load, error) {
	l := Upkeep(cfg)
	l.Agents, l.Groups, l.Appends, l.BytesPerSecond = p.Agents, p.Groups(), p.Rate, p.Data()
	if l.Ticks = cfg.Write.SharedSegments; l.Ticks {
		l.Layout = cost.Shared
	}
	if l.BytesPerSecond <= l.Commits()*float64(cfg.Write.InlineThreshold) {
		l.Layout = cost.Inline
	}
	return l, l.Validate()
}

// Upkeep is what an agent with this config sends of its own accord, and how
// it flushes.
func Upkeep(cfg config.Config) cost.Load {
	return cost.Load{
		Agents: 1, Flush: cfg.Write.MaxBatchDelay.D(), BatchBytes: int64(cfg.Write.MaxBatchBytes), Layout: cost.Separate,
		Heartbeat: cfg.Liveness.HeartbeatInterval.D(), Listing: cfg.Liveness.ListingInterval.D(), IdleProbe: server.DefaultIdleProbe,
		HintEvery: server.DefaultHintEvery, HintInterval: server.DefaultHintInterval,
		CheckpointEvery: uint64(cfg.Checkpoint.EveryGenerations), CheckpointInterval: cfg.Checkpoint.MaxInterval.D(),
		Refresh: cfg.Read.HeadRefresh.D(), Pruned: cfg.GC.PruneChain,
	}
}
