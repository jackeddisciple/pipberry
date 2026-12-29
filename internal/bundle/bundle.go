// Package bundle reads and writes failure bundles: everything needed to
// replay a simulated run on another machine. A bundle is a directory:
//
//	bundle.json           the manifest
//	scenario.yaml         the scenario file the run was built from
//	decisions.jsonl.zst   the decision log, one decision a line
//	trace.jsonl.zst       the trace; its SHA-256 is the run's trace hash
package bundle

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/jackeddisciple/pipberry/internal/check"
	"github.com/jackeddisciple/pipberry/internal/check/linear"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

const (
	Version       = 1
	ManifestFile  = "bundle.json"
	ScenarioFile  = "scenario.yaml"
	DecisionsFile = "decisions.jsonl.zst"
	TraceFile     = "trace.jsonl.zst"

	// ReplaySeed reruns the seed and needs the same build; ReplayDecisions
	// drives the run from the decision log.
	ReplaySeed      = "seed"
	ReplayDecisions = "decisions"

	// ExpectViolation bundles must still fail with their invariant, as a
	// planted bug does; ExpectClean bundles record a fixed bug and must pass.
	ExpectViolation = "violation"
	ExpectClean     = "clean"
)

type Manifest struct {
	Bundle        int        `json:"bundle"`
	ID            string     `json:"id"`
	Build         Build      `json:"build"`
	Scenario      Scenario   `json:"scenario"`
	Profile       string     `json:"profile"`
	Seed          string     `json:"seed"`
	Plant         string     `json:"plant,omitempty"`
	Replay        string     `json:"replay"`
	Expect        string     `json:"expect"`
	Decisions     string     `json:"decisions"`
	DecisionCount int        `json:"decision_count"`
	Violation     *Violation `json:"violation"`
	Events        uint64     `json:"events"`
	VirtualMs     int64      `json:"virtual_ms"`
	Trace         string     `json:"trace"`
	TraceSHA256   string     `json:"trace_sha256"`
	Minimized     *Minimized `json:"minimized"`
	Note          string     `json:"note,omitempty"`
}

type Build struct {
	Commit string `json:"commit"`
	Go     string `json:"go"`
	Sim    string `json:"sim"`
	Dirty  bool   `json:"dirty"`
}

type Scenario struct {
	ID     string         `json:"id"`
	Name   string         `json:"name"`
	File   string         `json:"file"`
	SHA256 string         `json:"sha256"`
	Params map[string]any `json:"params"`
}

type Violation struct {
	Invariant string `json:"invariant"`
	AtEvent   uint64 `json:"at_event"`
	VirtualMs int64  `json:"virtual_ms"`
	Detail    string `json:"detail"`
}

// Minimized is on a bundle whose run was reduced: Events is where the
// replay is cut short, Faults how many were left, FromEvents how long the
// run was at first.
type Minimized struct {
	Events     uint64 `json:"events"`
	Faults     uint64 `json:"faults"`
	FromEvents uint64 `json:"from_events"`
}

// Bundle is a manifest with its files, decoded.
type Bundle struct {
	Manifest  Manifest
	Scenario  []byte
	Decisions []sim.Decision
	Trace     []byte
}

// CurrentBuild identifies the running binary. Without VCS stamps, as under
// go test, the commit is "unknown".
func CurrentBuild(simVersion string) Build {
	b := Build{Commit: "unknown", Go: runtime.Version(), Sim: simVersion}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				b.Commit = s.Value
			case "vcs.modified":
				b.Dirty = s.Value == "true"
			}
		}
	}
	return b
}

func FormatSeed(seed uint64) string { return "0x" + strconv.FormatUint(seed, 16) }

func ParseSeed(s string) (uint64, error) {
	if !strings.HasPrefix(s, "0x") || len(s) < 3 || len(s) > 18 || strings.ToLower(s) != s {
		return 0, fmt.Errorf("seed %q: want 0x and lower case hex", s)
	}
	return strconv.ParseUint(s[2:], 16, 64)
}

// Capture reruns seed of sc with the trace and decision log kept, and
// bundles the run. plant, if set, overrides the scenario's.
func Capture(sc sim.Scenario, seed uint64, plant string, build Build) (*Bundle, *sim.Result) {
	cfg := sc.Build(seed)
	if plant != "" {
		cfg.Plant = plant
	}
	b, res, _ := capture(sc, cfg, "", build)
	return b, res
}

// CaptureMinimized bundles the run of sc that decisions drive, cut short
// after m.Events. It must break inv.
func CaptureMinimized(sc sim.Scenario, seed uint64, plant string, decisions []sim.Decision, inv string, m Minimized, build Build) (*Bundle, error) {
	cfg := sc.Build(seed)
	cfg.Plant, cfg.Driven, cfg.Decisions, cfg.StopAfter = plant, true, decisions, m.Events
	b, res, ok := capture(sc, cfg, inv, build)
	if !ok {
		return nil, fmt.Errorf("bundle: the minimized run does not break %s: %v", inv, res.Violations)
	}
	b.Decisions = decisions
	b.Manifest.DecisionCount, b.Manifest.Replay, b.Manifest.Minimized = len(decisions), ReplayDecisions, &m
	return b, nil
}

// capture runs cfg and bundles it with its first violation, or the first
// of inv if that is set. It reports whether there was one.
func capture(sc sim.Scenario, cfg sim.Config, inv string, build Build) (*Bundle, *sim.Result, bool) {
	params := roundTrip(sc.Build(cfg.Seed).Params())
	cfg.Keep, cfg.Record = true, true
	w := sim.NewWorld(cfg)
	res, _ := check.Run(w)
	sum := sha256.Sum256(sc.Source)
	m := Manifest{
		Bundle: Version, Build: build, Profile: cfg.Store.Profile.String(),
		Scenario: Scenario{ID: sc.ID, Name: sc.Name, File: ScenarioFile, SHA256: hex.EncodeToString(sum[:]), Params: params},
		Seed:     FormatSeed(cfg.Seed), Plant: cfg.Plant, Replay: ReplaySeed, Expect: ExpectClean,
		Decisions: DecisionsFile, DecisionCount: len(w.Entropy().Decisions()),
		Events: res.Events, VirtualMs: res.Virtual.Milliseconds(), Trace: TraceFile, TraceSHA256: res.TraceHash,
	}
	i := slices.IndexFunc(res.Violations, func(v sim.Violation) bool { return inv == "" || v.Invariant == inv })
	if i >= 0 {
		v := res.Violations[i]
		m.Expect = ExpectViolation
		m.Violation = &Violation{Invariant: v.Invariant, AtEvent: v.Event, VirtualMs: v.At.Milliseconds(), Detail: v.Detail}
	}
	m.ID = bundleID(m.Scenario.SHA256, m.Seed, m.Plant)
	return &Bundle{Manifest: m, Scenario: sc.Source, Decisions: w.Entropy().Decisions(), Trace: w.Trace().JSONL()}, res, i >= 0
}

func bundleID(scenarioSum, seed, plant string) string {
	sum := sha256.Sum256([]byte(scenarioSum + "\n" + seed + "\n" + plant))
	return hex.EncodeToString(sum[:6])
}

// roundTrip gives params the shape they have once read back from JSON.
func roundTrip(p map[string]any) map[string]any {
	raw, err := json.Marshal(p)
	if err != nil {
		panic(err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		panic(err)
	}
	return out
}

// Dir is the directory name a bundle is written under.
func (b *Bundle) Dir() string {
	return fmt.Sprintf("%s-%s-%s", strings.ToLower(strings.ReplaceAll(b.Manifest.Scenario.ID, "-", "")), b.Manifest.Seed, b.Manifest.ID)
}

// Write creates dir and the bundle's files in it. It refuses a dir that
// already holds a manifest.
func Write(dir string, b *Bundle) error {
	if err := b.Manifest.Validate(); err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(dir, ManifestFile)); err == nil {
		return fmt.Errorf("bundle: %s already holds a bundle", dir)
	}
	manifest, err := json.MarshalIndent(b.Manifest, "", "  ")
	if err != nil {
		return err
	}
	decisions, err := encodeDecisions(b.Decisions)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	// The manifest goes last, so a bundle with one is complete.
	for _, f := range []struct {
		name string
		body []byte
	}{
		{ScenarioFile, b.Scenario},
		{DecisionsFile, compress(decisions)},
		{TraceFile, compress(b.Trace)},
		{ManifestFile, append(manifest, '\n')},
	} {
		if err := os.WriteFile(filepath.Join(dir, f.name), f.body, 0o644); err != nil {
			return err
		}
	}
	return nil
}

// Save writes b under root and says where. A bundle of the same run there,
// from an earlier build say, is replaced.
func Save(root string, b *Bundle) (string, error) {
	dir := filepath.Join(root, b.Dir())
	return dir, Replace(dir, b)
}

// Replace is Write for a dir that may hold a bundle already.
func Replace(dir string, b *Bundle) error {
	if err := os.Remove(filepath.Join(dir, ManifestFile)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return Write(dir, b)
}

// Read loads and checks a bundle: the manifest against the schema, the
// scenario against its hash, every decision, and the trace against the
// trace hash.
func Read(dir string) (*Bundle, error) {
	raw, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	if err != nil {
		return nil, err
	}
	m, err := ParseManifest(raw)
	if err != nil {
		return nil, err
	}
	if m.ID != bundleID(m.Scenario.SHA256, m.Seed, m.Plant) {
		return nil, fmt.Errorf("bundle %s: id does not match its scenario, seed and plant", m.ID)
	}
	b := &Bundle{Manifest: *m}
	if b.Scenario, err = os.ReadFile(filepath.Join(dir, m.Scenario.File)); err != nil {
		return nil, err
	}
	if sum := sha256.Sum256(b.Scenario); hex.EncodeToString(sum[:]) != m.Scenario.SHA256 {
		return nil, fmt.Errorf("bundle %s: %s does not match its sha256", m.ID, m.Scenario.File)
	}
	decisions, err := readCompressed(filepath.Join(dir, m.Decisions))
	if err != nil {
		return nil, err
	}
	if b.Decisions, err = decodeDecisions(decisions); err != nil {
		return nil, fmt.Errorf("bundle %s: %w", m.ID, err)
	}
	if len(b.Decisions) != m.DecisionCount {
		return nil, fmt.Errorf("bundle %s: %d decisions, the manifest says %d", m.ID, len(b.Decisions), m.DecisionCount)
	}
	if b.Trace, err = readCompressed(filepath.Join(dir, m.Trace)); err != nil {
		return nil, err
	}
	if sum := sha256.Sum256(b.Trace); hex.EncodeToString(sum[:]) != m.TraceSHA256 {
		return nil, fmt.Errorf("bundle %s: the trace does not match trace_sha256", m.ID)
	}
	return b, nil
}

// ParseManifest decodes a manifest strictly and validates it.
func ParseManifest(raw []byte) (*Manifest, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("bundle: %s: %w", ManifestFile, err)
	}
	if dec.More() {
		return nil, fmt.Errorf("bundle: %s: trailing data", ManifestFile)
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return &m, nil
}

var (
	hexID     = regexp.MustCompile(`^[0-9a-f]{12}$`)
	sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)
	scenID    = regexp.MustCompile(`^SC-\d{2}$`)
	invariant = regexp.MustCompile(`^(INV-\d{2}|[A-Z]+)$`)
)

// Validate checks a manifest against the bundle schema.
func (m *Manifest) Validate() error {
	var errs []error
	bad := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if m.Bundle != Version {
		bad("bundle version %d, want %d", m.Bundle, Version)
	}
	if !hexID.MatchString(m.ID) {
		bad("id %q: want 12 hex digits", m.ID)
	}
	if m.Build.Commit == "" || m.Build.Go == "" || m.Build.Sim == "" {
		bad("build needs commit, go and sim")
	}
	s := m.Scenario
	if !scenID.MatchString(s.ID) || s.Name == "" || s.File != ScenarioFile || !sha256Hex.MatchString(s.SHA256) || s.Params == nil {
		bad("scenario needs an SC-NN id, a name, file %s, its sha256 and params", ScenarioFile)
	}
	if m.Profile == "" {
		bad("no store profile")
	}
	if _, err := ParseSeed(m.Seed); err != nil {
		bad("%v", err)
	}
	if m.Plant != "" && !slices.ContainsFunc(sim.AllPlants(), func(p sim.Plant) bool { return p.Name == m.Plant }) {
		bad("unknown plant %q", m.Plant)
	}
	if m.Replay != ReplaySeed && m.Replay != ReplayDecisions {
		bad("replay %q: want seed or decisions", m.Replay)
	}
	if m.Minimized != nil && m.Replay != ReplayDecisions {
		bad("a minimized bundle replays from its decisions")
	}
	if m.Minimized != nil && (m.Minimized.Events != m.Events || m.Minimized.FromEvents < m.Events) {
		bad("a minimized bundle was cut after %d events, from %d, but ran %d", m.Minimized.Events, m.Minimized.FromEvents, m.Events)
	}
	switch {
	case m.Expect == ExpectViolation && m.Violation == nil:
		bad("expects a violation but records none")
	case m.Expect == ExpectViolation, m.Expect == ExpectClean:
	default:
		bad("expect %q: want violation or clean", m.Expect)
	}
	if v := m.Violation; v != nil && (!invariant.MatchString(v.Invariant) || v.Detail == "" || v.AtEvent > m.Events || v.VirtualMs > m.VirtualMs) {
		bad("violation needs an invariant and detail, within the run's events and time")
	}
	if m.Decisions != DecisionsFile || m.Trace != TraceFile {
		bad("files must be %s and %s", DecisionsFile, TraceFile)
	}
	if m.DecisionCount < 0 || m.Events == 0 || m.VirtualMs < 0 || m.VirtualMs > sim.MaxVirtual.Milliseconds() {
		bad("counts out of range")
	}
	if !sha256Hex.MatchString(m.TraceSHA256) {
		bad("trace_sha256 %q: want 64 hex digits", m.TraceSHA256)
	}
	if len(errs) > 0 {
		return fmt.Errorf("bundle %s: %w", m.ID, errors.Join(errs...))
	}
	return nil
}

func encodeDecisions(ds []sim.Decision) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, d := range ds {
		if err := enc.Encode(d); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func decodeDecisions(raw []byte) ([]sim.Decision, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var out []sim.Decision
	seen := map[sim.DecisionKey]bool{}
	for {
		var d sim.Decision
		err := dec.Decode(&d)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decision %d: %w", len(out)+1, err)
		}
		if d.Stream == "" || d.Site == "" || d.Seq == 0 || len(out) > 0 && d.Seq <= out[len(out)-1].Seq || seen[d.Key()] {
			return nil, fmt.Errorf("decision %d: %+v is out of order, repeated or incomplete", len(out)+1, d)
		}
		seen[d.Key()] = true
		out = append(out, d)
	}
}

var (
	encoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	decoder, _ = zstd.NewReader(nil, zstd.WithDecoderMaxMemory(1<<30))
)

func compress(b []byte) []byte { return encoder.EncodeAll(b, nil) }

func readCompressed(path string) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out, err := decoder.DecodeAll(raw, nil)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return out, nil
}

// Load gives the scenario a bundle was built from, as recorded.
func (b *Bundle) Load() (sim.Scenario, uint64, error) {
	sc, err := sim.LoadScenario(b.Manifest.Scenario.File, b.Scenario)
	if err != nil {
		return sim.Scenario{}, 0, err
	}
	seed, err := ParseSeed(b.Manifest.Seed)
	return sc, seed, err
}

// Config is the run a bundle replays, by seed or by decisions. mode ""
// takes the manifest's.
func (b *Bundle) Config(mode string) (sim.Config, error) {
	m := b.Manifest
	if mode == "" {
		mode = m.Replay
	}
	if m.Minimized != nil && mode == ReplaySeed {
		return sim.Config{}, fmt.Errorf("bundle %s is minimized: it replays from its decisions", m.ID)
	}
	sc, seed, err := b.Load()
	if err != nil {
		return sim.Config{}, err
	}
	if err := sim.CheckPlant(m.Plant); err != nil {
		return sim.Config{}, fmt.Errorf("bundle %s: %w", m.ID, err)
	}
	cfg := sc.Build(seed)
	if got, want := roundTrip(cfg.Params()), m.Scenario.Params; !equalJSON(got, want) {
		return sim.Config{}, fmt.Errorf("bundle %s: this build draws %v from the scenario, the bundle recorded %v", m.ID, got, want)
	}
	cfg.Plant = m.Plant
	if m.Minimized != nil {
		cfg.StopAfter = m.Minimized.Events
	}
	switch mode {
	case ReplaySeed:
	case ReplayDecisions:
		cfg.Driven, cfg.Decisions = true, b.Decisions
	default:
		return sim.Config{}, fmt.Errorf("replay mode %q: want seed or decisions", mode)
	}
	return cfg, nil
}

// ReadTrace reads a bundle's trace, or a trace file by itself, compressed
// or not.
func ReadTrace(path string) ([]byte, error) {
	info, err := os.Stat(path)
	switch {
	case err != nil:
		return nil, err
	case info.IsDir():
		b, err := Read(path)
		if err != nil {
			return nil, err
		}
		return b.Trace, nil
	case strings.HasSuffix(path, ".zst"):
		return readCompressed(path)
	}
	return os.ReadFile(path)
}

// Outcome is what one replay found.
type Outcome struct {
	Mode      string
	Result    *sim.Result
	History   linear.Summary
	SameBuild bool
	// HashMatch is whether the replay's trace hash is the bundle's.
	HashMatch bool
	Took      time.Duration
}

// Replay reruns the bundle by seed or by decisions. A seed replay needs the
// same build unless allowMismatch. mode "" takes the manifest's.
func Replay(b *Bundle, mode string, build Build, allowMismatch bool) (*Outcome, error) {
	m := b.Manifest
	if mode == "" {
		mode = m.Replay
	}
	same := m.Build == build
	if !same && !allowMismatch {
		return nil, fmt.Errorf("bundle %s was recorded by build %s (go %s, sim %s, dirty %v), this is %s (go %s, sim %s, dirty %v); pass --allow-build-mismatch to replay anyway",
			m.ID, m.Build.Commit, m.Build.Go, m.Build.Sim, m.Build.Dirty, build.Commit, build.Go, build.Sim, build.Dirty)
	}
	cfg, err := b.Config(mode)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	res, rep := check.Run(sim.NewWorld(cfg))
	return &Outcome{Mode: mode, Result: res, History: rep.Summary(), SameBuild: same, HashMatch: res.TraceHash == m.TraceSHA256, Took: time.Since(start)}, nil
}

// Rerun is b as this build runs it, to be looked at. Without its planted bug
// it goes on for twice as long as b, to show what happens instead.
func Rerun(b *Bundle, unplanted bool, build Build) (*Bundle, error) {
	run := *b
	if unplanted {
		run.Manifest.Plant = ""
	}
	cfg, err := run.Config("")
	if err != nil {
		return nil, err
	}
	if unplanted {
		cfg.StopAfter *= 2
	}
	sc, _, err := run.Load()
	if err != nil {
		return nil, err
	}
	out, _, _ := capture(sc, cfg, "", build)
	return out, nil
}

func equalJSON(a, b map[string]any) bool {
	x, err1 := json.Marshal(a)
	y, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(x, y)
}

// Fixed is a bundle of a bug since fixed: its trace is from before the fix.
func (m Manifest) Fixed() bool { return m.Expect == ExpectClean && m.Violation != nil }

// Check says whether a replay held up: the expected outcome, and on the
// same build, the same trace. A full decision log replays the seed, so it
// must match too.
func (o *Outcome) Check(m Manifest) error {
	r := o.Result
	switch m.Expect {
	case ExpectViolation:
		if !hasInvariant(r, m.Violation.Invariant) {
			return fmt.Errorf("bundle %s: expected %s, the replay found %v", m.ID, m.Violation.Invariant, r.Violations)
		}
	case ExpectClean:
		if !r.OK() {
			return fmt.Errorf("bundle %s: expected a clean run, the replay found %v", m.ID, r.Violations)
		}
		if o.History.Inconclusive > 0 {
			return fmt.Errorf("bundle %s: expected a clean run, but its history check was inconclusive", m.ID)
		}
	}
	if o.SameBuild && !m.Fixed() && !o.HashMatch {
		return fmt.Errorf("bundle %s: same build, different trace: nondeterminism leaked (%s replay hashed %s, recorded %s)", m.ID, o.Mode, r.TraceHash, m.TraceSHA256)
	}
	return nil
}

func hasInvariant(r *sim.Result, inv string) bool {
	for _, v := range r.Violations {
		if v.Invariant == inv {
			return true
		}
	}
	return false
}

// Corpus lists the bundle directories under root, sorted.
func Corpus(root string) ([]string, error) {
	var dirs []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && d.Name() == ManifestFile {
			dirs = append(dirs, filepath.Dir(path))
		}
		return nil
	})
	slices.Sort(dirs)
	return dirs, err
}

// ReplayCorpus replays one corpus bundle by its decisions, and by its seed
// too when the build matches, and checks each replay.
func ReplayCorpus(dir string, build Build) ([]*Outcome, error) {
	b, err := Read(dir)
	if err != nil {
		return nil, err
	}
	modes := []string{ReplayDecisions}
	if b.Manifest.Build == build && b.Manifest.Minimized == nil {
		modes = append(modes, ReplaySeed)
	}
	var out []*Outcome
	for _, mode := range modes {
		o, err := Replay(b, mode, build, true)
		if err != nil {
			return out, err
		}
		out = append(out, o)
		if err := o.Check(b.Manifest); err != nil {
			return out, fmt.Errorf("%s by %s: %w", dir, mode, err)
		}
	}
	return out, nil
}
