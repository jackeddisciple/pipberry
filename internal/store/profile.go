package store

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"go.yaml.in/yaml/v3"
)

// ErrUnsupported means a provider failed C1 or C2, so authoritative mode is
// refused unless the operator explicitly accepts the risk.
var ErrUnsupported = errors.New("store: provider is unsupported for authoritative mode")

// Profile is a provider's capability profile. Documented claims come from
// provider docs; Observed results are written by the provider lab only.
type Profile struct {
	Provider      string     `yaml:"provider"`
	Endpoint      string     `yaml:"endpoint,omitempty"`
	BucketClass   string     `yaml:"bucket_class,omitempty"`
	SuiteRevision string     `yaml:"suite_revision,omitempty"`
	Measured      string     `yaml:"measured"`
	Documented    Documented `yaml:"documented"`
	Enforced      Enforced   `yaml:"enforced,omitempty"`
	FreeTier      *FreeTier  `yaml:"free_tier,omitempty"`
	Prices        *Prices    `yaml:"prices,omitempty"`
	Observed      Observed   `yaml:"observed"`
	Verdict       Verdicts   `yaml:"verdict"`
}

type Documented struct {
	Source               string `yaml:"source,omitempty"`
	CreateIfAbsent       Claim  `yaml:"create_if_absent"`        // C1
	StrongReadAfterWrite Claim  `yaml:"strong_read_after_write"` // C2
	StrongList           Claim  `yaml:"strong_list"`             // C4
	IfMatch              Claim  `yaml:"if_match"`                // C5
	ChecksumSHA256       Claim  `yaml:"checksum_sha256"`         // C6
	RangedGet            Claim  `yaml:"ranged_get"`              // C7
}

// Enforced is which limits of a role the store holds its credentials to, if
// they are made as docs/operations/security.md says. Where the answer is no,
// Pipberry's own code is all there is.
type Enforced struct {
	Source                 string `yaml:"source,omitempty"`
	AgentNeverDeletes      Claim  `yaml:"agent_never_deletes"`
	AgentOnlyCreates       Claim  `yaml:"agent_only_creates"`
	CollectorNeverWrites   Claim  `yaml:"collector_never_writes"`
	CollectorSparesTheRest Claim  `yaml:"collector_spares_the_rest"`
	VerifierOnlyReads      Claim  `yaml:"verifier_only_reads"`
	NobodyLeavesThePrefix  Claim  `yaml:"nobody_leaves_the_prefix"`
	NobodyListsBeyondIt    Claim  `yaml:"nobody_lists_beyond_it"`
}

// FreeTier limits are read by the request budget guard.
type FreeTier struct {
	ClassAPerMonth uint64 `yaml:"class_a_per_month"`
	ClassBPerMonth uint64 `yaml:"class_b_per_month"`
	StorageGBMonth uint64 `yaml:"storage_gb_month"`
	Source         string `yaml:"source"`
}

// Prices are list prices past the free tier.
type Prices struct {
	ClassAPerMillionUSD float64 `yaml:"class_a_per_million_usd"`
	ClassBPerMillionUSD float64 `yaml:"class_b_per_million_usd"`
	StorageGBMonthUSD   float64 `yaml:"storage_gb_month_usd"`
	Source              string  `yaml:"source"`
}

// PerMillion is the price of a million requests of a class.
func (p *Prices) PerMillion(c Class) float64 {
	switch c {
	case ClassA:
		return p.ClassAPerMillionUSD
	case ClassB:
		return p.ClassBPerMillionUSD
	default:
		return 0
	}
}

type Observed struct {
	CreateIfAbsent      RaceTrials         `yaml:"create_if_absent"`
	ReadAfterCreate     ReadTrials         `yaml:"read_after_create"`
	AmbiguousResolution ResolutionTrials   `yaml:"ambiguous_resolution"`
	LatencyMS           map[string]Latency `yaml:"latency_ms,omitempty"`
	ClientLocation      string             `yaml:"client_location,omitempty"`
}

type RaceTrials struct {
	Trials          uint64 `yaml:"trials"`
	Writers         uint64 `yaml:"writers"`
	MultipleWinners uint64 `yaml:"multiple_winners"`
}

type ReadTrials struct {
	Trials     uint64 `yaml:"trials"`
	StaleReads uint64 `yaml:"stale_reads"`
}

type ResolutionTrials struct {
	Trials             uint64 `yaml:"trials"`
	ResolvedByReadback uint64 `yaml:"resolved_by_readback"`
}

type Latency struct {
	P50 Measure `yaml:"p50"`
	P99 Measure `yaml:"p99"`
}

type Verdicts struct {
	AuthoritativeMode Verdict `yaml:"authoritative_mode"`
}

type Verdict string

const (
	Supported    Verdict = "supported"
	Experimental Verdict = "experimental"
	Unsupported  Verdict = "unsupported"
	NotTested    Verdict = "not_tested"
)

func (v Verdict) Valid() bool {
	switch v {
	case Supported, Experimental, Unsupported, NotTested:
		return true
	default:
		return false
	}
}

// Claim is a documented capability: true, false, or TBD until checked.
type Claim uint8

const (
	ClaimTBD Claim = iota
	ClaimYes
	ClaimNo
)

func (c Claim) String() string {
	switch c {
	case ClaimYes:
		return "true"
	case ClaimNo:
		return "false"
	default:
		return "TBD"
	}
}

func (c *Claim) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		switch n.Value {
		case "true":
			*c = ClaimYes
			return nil
		case "false":
			*c = ClaimNo
			return nil
		case "TBD":
			*c = ClaimTBD
			return nil
		}
	}
	return fmt.Errorf("line %d: claim must be true, false or TBD", n.Line)
}

func (c Claim) MarshalYAML() (any, error) {
	if c == ClaimTBD {
		return "TBD", nil
	}
	return c == ClaimYes, nil
}

// Measure is a lab measurement, or TBD until one exists.
type Measure struct {
	Value int64
	Known bool
}

func Known(v int64) Measure { return Measure{Value: v, Known: true} }

func (m *Measure) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		if n.Value == "TBD" {
			*m = Measure{}
			return nil
		}
		if v, err := strconv.ParseInt(n.Value, 10, 64); err == nil && v >= 0 {
			*m = Known(v)
			return nil
		}
	}
	return fmt.Errorf("line %d: measure must be a non-negative integer or TBD", n.Line)
}

func (m Measure) MarshalYAML() (any, error) {
	if !m.Known {
		return "TBD", nil
	}
	return m.Value, nil
}

// ParseProfile decodes one strict YAML document and validates it.
func ParseProfile(b []byte) (*Profile, error) {
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	var p Profile
	if err := dec.Decode(&p); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("store: empty profile")
		}
		return nil, fmt.Errorf("store: profile: %w", err)
	}
	if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		return nil, errors.New("store: profile must be a single YAML document")
	}
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return &p, nil
}

func LoadProfile(path string) (*Profile, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	p, err := ParseProfile(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return p, nil
}

func (p *Profile) Validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("store: profile %q: "+format, append([]any{p.Provider}, args...)...)
	}
	if !validProviderName(p.Provider) {
		return bad("provider must be lowercase letters, digits and dashes")
	}
	if p.Measured != "TBD" {
		if _, err := time.Parse(time.DateOnly, p.Measured); err != nil {
			return bad("measured must be YYYY-MM-DD or TBD, got %q", p.Measured)
		}
	}
	if !p.Verdict.AuthoritativeMode.Valid() {
		return bad("verdict.authoritative_mode %q is not supported, experimental, unsupported or not_tested", p.Verdict.AuthoritativeMode)
	}
	if p.FreeTier != nil && p.FreeTier.Source == "" {
		return bad("free_tier needs a source and the date it was checked")
	}
	if q := p.Prices; q != nil && (q.Source == "" || !(q.ClassAPerMillionUSD >= 0) || !(q.ClassBPerMillionUSD >= 0) || !(q.StorageGBMonthUSD >= 0)) {
		return bad("prices need a source and the date it was checked, and cannot be negative")
	}
	if e := p.Enforced; e.Source == "" && e != (Enforced{}) {
		return bad("enforced needs a source and the date it was checked")
	}
	o := p.Observed
	switch {
	case o.CreateIfAbsent.MultipleWinners > o.CreateIfAbsent.Trials:
		return bad("more multiple-winner trials than trials")
	case o.CreateIfAbsent.Trials > 0 && o.CreateIfAbsent.Writers < 2:
		return bad("a create race needs at least two writers")
	case o.ReadAfterCreate.StaleReads > o.ReadAfterCreate.Trials:
		return bad("more stale reads than trials")
	case o.AmbiguousResolution.ResolvedByReadback > o.AmbiguousResolution.Trials:
		return bad("more resolutions than trials")
	}
	if p.observedAnything() && p.Measured == "TBD" {
		return bad("observed results need a measured date")
	}
	verdict := p.Verdict.AuthoritativeMode
	if p.violatesContract() && verdict != Unsupported {
		return bad("fails C1 or C2 but its verdict is %s", verdict)
	}
	if verdict == Supported && (o.CreateIfAbsent.Trials == 0 || o.ReadAfterCreate.Trials == 0) {
		return bad("supported needs lab evidence for C1 and C2")
	}
	return nil
}

// CostUSD is what requests cost past the free tier, as if nothing else had
// used any of it this month. It is not known without prices.
func (p *Profile) CostUSD(classA, classB uint64) (usd float64, known bool) {
	if p.Prices == nil {
		return 0, false
	}
	if f := p.FreeTier; f != nil {
		classA -= min(classA, f.ClassAPerMonth)
		classB -= min(classB, f.ClassBPerMonth)
	}
	return (float64(classA)*p.Prices.ClassAPerMillionUSD + float64(classB)*p.Prices.ClassBPerMillionUSD) / 1e6, true
}

// StorageUSD is what keeping gb for a month costs past the free tier.
func (p *Profile) StorageUSD(gb float64) float64 {
	if p.Prices == nil {
		return 0
	}
	if f := p.FreeTier; f != nil {
		gb -= min(gb, float64(f.StorageGBMonth))
	}
	return gb * p.Prices.StorageGBMonthUSD
}

// Admit decides whether Pipberry may run in authoritative mode against this
// provider. An unsupported provider is refused unless allowUnsafe is set,
// and then every write must be labeled unsafe.
func (p *Profile) Admit(allowUnsafe bool) (unsafe bool, err error) {
	if p.Verdict.AuthoritativeMode != Unsupported {
		return false, nil
	}
	if !allowUnsafe {
		return false, fmt.Errorf("%w: %s", ErrUnsupported, p.Provider)
	}
	return true, nil
}

func (p *Profile) violatesContract() bool {
	return p.Observed.CreateIfAbsent.MultipleWinners > 0 || p.Observed.ReadAfterCreate.StaleReads > 0 ||
		p.Documented.CreateIfAbsent == ClaimNo || p.Documented.StrongReadAfterWrite == ClaimNo
}

func (p *Profile) observedAnything() bool {
	o := p.Observed
	return o.CreateIfAbsent.Trials > 0 || o.ReadAfterCreate.Trials > 0 || o.AmbiguousResolution.Trials > 0
}

func validProviderName(s string) bool {
	if s == "" || len(s) > 64 || s[0] == '-' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}
