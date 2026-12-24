package sim

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

const minimal = `
id: SC-90
name: minimal
about: a test scenario
invariants: [INV-01]
cluster:
  agents: [1, 3]
  topics:
    - {name: orders, partitions: [1, 4], cg_size: 1}
workload:
  producers: [2, 4]
  consumers: 1
  batches: {min: 2, max: [3, 9]}
  records: [1, 3]
  value_bytes: 16
  think: [0s, 20ms]
active: [5s, 8s]
`

func mustSpec(t *testing.T, src string) *Spec {
	t.Helper()
	sp, err := ParseSpec([]byte(src))
	if err != nil {
		t.Fatal(err)
	}
	return sp
}

func TestSpecReadsRangesAndFixedValues(t *testing.T) {
	sp := mustSpec(t, minimal+`
store:
  faults:
    - {kind: lost_reply, op: put, match: /log/, p: [0.5, 2.25], on: 70}
buggify:
  writer.tiny_batches: 10
  ckpt.now: {on: 50, p: [1, 25]}
chaos:
  disrupt: {every: [1s, 2s], down: 100ms, crash: 60, takeover: 30, handoff: 10, stay: 12.5}
`)
	if sp.Cluster.Agents != (IntRange{1, 3}) || sp.Cluster.Topics[0].CGSize != (IntRange{1, 1}) || sp.Workload.Consumers != (IntRange{1, 1}) {
		t.Fatalf("ranges: %+v", sp.Cluster)
	}
	if b := sp.Workload.Batches; b.Min != (IntRange{2, 2}) || b.Max != (IntRange{3, 9}) {
		t.Fatalf("batches %+v", b)
	}
	if b := sp.Workload.Records; b.Min != (IntRange{1, 1}) || b.Max != (IntRange{3, 3}) {
		t.Fatalf("records %+v", b)
	}
	if sp.Workload.Think != (DurRange{0, 20 * time.Millisecond}) || sp.Active != (DurRange{5 * time.Second, 8 * time.Second}) {
		t.Fatalf("durations %v %v", sp.Workload.Think, sp.Active)
	}
	r := sp.Store.Faults[0]
	if r.P != (PctRange{5_000, 22_500}) || *r.On != Pct(Percent(70)) {
		t.Fatalf("rule %+v", r)
	}
	if b := sp.Buggify[env.SiteTinyBatches]; b.On != nil || b.P != (PctRange{Percent(10), Percent(10)}) {
		t.Fatalf("buggify %+v", b)
	}
	if d := sp.Chaos.Disrupt; d.Down != (DurRange{100 * time.Millisecond, 100 * time.Millisecond}) || d.Stay != Pct(125_000) {
		t.Fatalf("disrupt %+v", d)
	}
}

func TestPercentagesParseWithoutFloatingPoint(t *testing.T) {
	for in, want := range map[string]Prob{"0": 0, "100": Certain, "0.0001": 1, "12.5": 125_000, "7%": 70_000, "33.3333": 333_333} {
		if got, err := parsePct(in); err != nil || got != want {
			t.Errorf("%q: %d %v", in, got, err)
		}
	}
	for _, in := range []string{"100.0001", "1e3", "-1", "0.00001", "", "abc", "1000"} {
		if _, err := parsePct(in); err == nil {
			t.Errorf("%q parsed", in)
		}
	}
}

func TestSpecRejectsWhatARunWouldTripOver(t *testing.T) {
	for name, tt := range map[string]struct{ src, want string }{
		"unknown key":       {minimal + "flavor: blue\n", "field flavor not found"},
		"unknown nested":    {minimal + "buggify:\n  ckpt.now: {on: 50, p: 5, rate: 3}\n", "field rate not found"},
		"three bounds":      {strings.Replace(minimal, "agents: [1, 3]", "agents: [1, 2, 3]", 1), "want a value or [lo, hi]"},
		"bad id":            {strings.Replace(minimal, "SC-90", "SC-9", 1), `id "SC-9"`},
		"bad name":          {strings.Replace(minimal, "name: minimal", "name: Minimal Run", 1), "lower case words"},
		"no invariants":     {strings.Replace(minimal, "invariants: [INV-01]", "invariants: []", 1), "no invariants"},
		"bad invariant":     {strings.Replace(minimal, "[INV-01]", "[INV-1]", 1), `"INV-1"`},
		"backwards range":   {strings.Replace(minimal, "agents: [1, 3]", "agents: [3, 1]", 1), "agents [3 1]"},
		"too many agents":   {strings.Replace(minimal, "agents: [1, 3]", "agents: 9", 1), "agents [9 9]"},
		"huge groups":       {strings.Replace(minimal, "agents: [1, 3]", "agents: [1, 3]\n  cg_size: 17", 1), "cg_size 17 must lie within"},
		"bad topic":         {strings.Replace(minimal, "name: orders", "name: 'bad topic'", 1), "topic:"},
		"unknown fault":     {minimal + "store:\n  faults:\n    - {kind: gremlins, p: 5}\n", `unknown kind "gremlins"`},
		"unknown op":        {minimal + "store:\n  faults:\n    - {kind: hang, op: poke, p: 5}\n", `unknown op "poke"`},
		"conflict on gets":  {minimal + "store:\n  faults:\n    - {kind: conflict_after, op: get, p: 5}\n", "cannot happen to a get"},
		"unknown site":      {minimal + "buggify:\n  writer.explode: 5\n", `unknown buggify site "writer.explode"`},
		"weights":           {minimal + "chaos:\n  disrupt: {every: 1s, down: 1s, crash: 50, takeover: 20}\n", "adding up to 100"},
		"zero gap":          {minimal + "chaos:\n  disrupt: {every: 0s, down: 1s, crash: 100}\n", "every must be positive"},
		"strict with fault": {minimal + "strict: true\nbuggify:\n  ckpt.now: 5\n", "strict scenario has no faults"},
		"bad profile":       {minimal + "store:\n  profile: eventual\n", "store profile"},
		"unsafe profile":    {minimal + "store:\n  profile: stale-get\n", "allow_unsafe"},
		"bad duration":      {strings.Replace(minimal, "think: [0s, 20ms]", "think: [0s, soon]", 1), "soon"},
		"unknown window":    {minimal + "store:\n  windows:\n    - {kind: flood, count: 1, for: 1s}\n", `unknown kind "flood"`},
		"spike of one":      {minimal + "store:\n  windows:\n    - {kind: spike, count: 1, for: 1s, factor: 1}\n", "factor"},
		"burst no rate":     {minimal + "store:\n  windows:\n    - {kind: burst, count: 1, for: 1s}\n", "rate"},
		"empty budget":      {minimal + "store:\n  budget: {class_a: 0, class_b: 5}\n", "budget class_a"},
		"huge drift":        {minimal + "chaos:\n  clocks: {drift_ppm: [0, 900000]}\n", "drift_ppm"},
		"skew past an hour": {minimal + "chaos:\n  clocks: {skew: [-2h, 0s]}\n", "clocks skew"},
		"split never":       {minimal + "chaos:\n  split_brain: {every: 0s, last: 1s}\n", "split_brain every"},
		"strict with split": {minimal + "strict: true\nchaos:\n  split_brain: {every: 1s, last: 1s}\n", "strict scenario has no faults"},
		"strict with net":   {minimal + "strict: true\nnetwork: {drop: 5}\n", "strict scenario has no faults"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseSpec([]byte(tt.src))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
		})
	}
}

func plain(c Config) Config {
	c.Chaos = nil
	return c
}

// A seed names one config, and each section draws from its own stream, so
// turning on a fault leaves the cluster and workload as they were.
func TestBuildIsAFunctionOfTheSeedAndSectionsDoNotShiftEachOther(t *testing.T) {
	sp := mustSpec(t, minimal)
	withFaults := mustSpec(t, minimal+"store:\n  faults:\n    - {kind: hang, op: put, p: [1, 9]}\nbuggify:\n  ckpt.now: [1, 5]\n")
	distinct := map[string]bool{}
	for seed := range uint64(200) {
		a, b := sp.Build(seed), sp.Build(seed)
		if !reflect.DeepEqual(plain(a), plain(b)) {
			t.Fatalf("seed %d: two builds differ", seed)
		}
		c := plain(withFaults.Build(seed))
		c.Store, c.Buggify = a.Store, a.Buggify
		if !reflect.DeepEqual(plain(a), c) {
			t.Fatalf("seed %d: faults moved the workload", seed)
		}
		if len(a.Agents) < 1 || len(a.Agents) > 3 || a.Topics[0].Partitions < 1 || a.Topics[0].Partitions > 4 || a.Batches[0] != 2 || a.Batches[1] < 3 || a.Batches[1] > 9 {
			t.Fatalf("seed %d: out of range %+v", seed, a)
		}
		distinct[strings.Join(a.Agents, ",")+string(rune(a.Producers))] = true
	}
	if len(distinct) < 4 {
		t.Fatalf("only %d distinct draws in 200 seeds", len(distinct))
	}
}

func TestBuildTurnsRulesOnPerSeed(t *testing.T) {
	sp := mustSpec(t, minimal+"store:\n  faults:\n    - {kind: lost_reply, op: put, match: /log/, p: [2, 4], on: 50}\n")
	ons := 0
	for seed := range uint64(400) {
		rules := sp.Build(seed).Store.Faults.Rules
		if len(rules) == 0 {
			continue
		}
		ons++
		if r := rules[0]; r.Kind != LostReply || r.Op != store.OpPut || r.Match != "/log/" || r.P < Percent(2) || r.P > Percent(4) {
			t.Fatalf("seed %d: %+v", seed, r)
		}
	}
	if ons < 150 || ons > 250 {
		t.Fatalf("a rule on half the time was on for %d of 400 seeds", ons)
	}
}

func TestCatalogFilesAreNamedAfterTheirIDs(t *testing.T) {
	src := func(id, name string) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte(strings.NewReplacer("SC-90", id, "name: minimal", "name: "+name).Replace(minimal))}
	}
	if _, err := loadCatalog(fstest.MapFS{"sc91.yaml": src("SC-90", "a")}); err == nil || !strings.Contains(err.Error(), "belongs in sc90.yaml") {
		t.Fatalf("misnamed: %v", err)
	}
	if _, err := loadCatalog(fstest.MapFS{"sc90.yaml": src("SC-90", "a"), "sc91.yaml": src("SC-91", "a")}); err == nil || !strings.Contains(err.Error(), "share the name") {
		t.Fatalf("shared name: %v", err)
	}
	if _, err := loadCatalog(fstest.MapFS{}); err == nil {
		t.Fatal("an empty catalog loaded")
	}
	got, err := loadCatalog(fstest.MapFS{"sc91.yaml": src("SC-91", "b"), "sc90.yaml": src("SC-90", "a")})
	if err != nil || len(got) != 2 || got[0].ID != "SC-90" || got[1].File != "scenarios/sc91.yaml" {
		t.Fatalf("%v %v", got, err)
	}
}

func TestEveryCatalogScenarioComesFromItsFile(t *testing.T) {
	for _, sc := range Scenarios() {
		if sc.Spec == nil || len(sc.Source) == 0 || !strings.HasPrefix(sc.File, "scenarios/sc") {
			t.Fatalf("%s: %+v", sc.ID, sc)
		}
		again, err := LoadScenario(sc.File, sc.Source)
		if err != nil || !reflect.DeepEqual(plain(again.Build(7)), plain(sc.Build(7))) {
			t.Fatalf("%s does not rebuild from its source: %v", sc.ID, err)
		}
		if len(Digest(sc.Source)) != 64 {
			t.Fatal("digest")
		}
	}
}

func TestSpecDrawsWindowsBudgetsChaosAndWriterKnobs(t *testing.T) {
	sp := mustSpec(t, minimal+`store:
  windows:
    - {kind: spike, count: [1, 3], for: [1s, 2s], factor: [5, 9]}
    - {kind: outage_hang, count: 1, for: 5s}
  budget: {class_a: [10, 20], class_b: 30, reserve: 2}
network: {drop: [1, 2], dup: 3}
writer: {checkpoint_every: [2, 4], idle_probe: 300ms}
chaos:
  split_brain: {every: 2s, last: [1s, 3s]}
  pause: {every: [3s, 5s], for: [5s, 60s], takeover: 70}
  clocks: {skew: [-10m, 10m], drift_ppm: [-100000, 100000], jump_every: 2s, jump: [-1m, 1m]}
  slow: {every: 1s, for: 1s, factor: [2, 5]}
`)
	for seed := range uint64(50) {
		c := sp.Build(seed)
		spikes, hangs := 0, 0
		for _, w := range c.Store.Faults.Windows {
			if w.From < 0 || w.Until > c.Active || w.Until <= w.From {
				t.Fatalf("seed %d: window %+v outside %v", seed, w, c.Active)
			}
			switch w.Kind {
			case Spike:
				spikes++
				if w.Factor < 5 || w.Factor > 9 {
					t.Fatalf("seed %d: factor %d", seed, w.Factor)
				}
			case OutageHang:
				hangs++
			case OutageFail, QuorumLoss, Burst:
			}
		}
		if spikes < 1 || spikes > 3 || hangs != 1 {
			t.Fatalf("seed %d: %d spikes, %d hangs", seed, spikes, hangs)
		}
		if c.Budget.ClassA < 10 || c.Budget.ClassA > 20 || c.Budget.ClassB != 30 || c.Budget.Reserve != 2 {
			t.Fatalf("seed %d: budget %+v", seed, c.Budget)
		}
		if c.Overcommit {
			t.Fatalf("seed %d: agents overcommit unasked", seed)
		}
		if c.Links.Drop < Percent(1) || c.Links.Drop > Percent(2) || c.Links.Dup != Percent(3) || c.Links.Delay == (Latency{}) {
			t.Fatalf("seed %d: links %+v", seed, c.Links)
		}
		if c.Writer.CheckpointEvery < 2 || c.Writer.CheckpointEvery > 4 || c.Writer.IdleProbe != 300*time.Millisecond {
			t.Fatalf("seed %d: writer %+v", seed, c.Writer)
		}
		if !c.Split.On() || !c.Pause.On() || !c.Clocks.On() || !c.Slow.On() || c.Pause.Takeover != Percent(70) {
			t.Fatalf("seed %d: chaos %+v %+v %+v %+v", seed, c.Split, c.Pause, c.Clocks, c.Slow)
		}
	}
}

func TestSpecAllowsAnUnsafeStoreOnlyWhenAsked(t *testing.T) {
	sp, err := ParseSpec([]byte(minimal + "store:\n  profile: stale-get\n  allow_unsafe: true\n"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := sp.Build(1)
	if !cfg.AllowUnsafe || cfg.Store.Profile != memory.StaleGet || !slices.Contains(cfg.Features(), "store.allow_unsafe") {
		t.Fatalf("%+v", cfg)
	}
}
