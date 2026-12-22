package verifier

import "time"

type Mode string

const (
	// Quick reads the cluster and topic records, each group's head and its
	// newest checkpoint.
	Quick Mode = "quick"
	// Standard reads all metadata and no segment.
	Standard Mode = "standard"
	// Deep also reads segments.
	Deep Mode = "deep"
)

// Requests are counted by how object stores bill them.
type Requests struct {
	ClassA uint64 `json:"class_a"`
	ClassB uint64 `json:"class_b"`
}

// Prices are in USD per million requests.
type Prices struct{ ClassA, ClassB float64 }

// List prices, checked 2026-12-09.
var (
	S3Prices = Prices{ClassA: 5, ClassB: 0.40}
	R2Prices = Prices{ClassA: 4.50, ClassB: 0.36}
)

func (p Prices) cost(r Requests) float64 {
	return (float64(r.ClassA)*p.ClassA + float64(r.ClassB)*p.ClassB) / 1e6
}

type Summary struct {
	Groups      uint64 `json:"groups"`
	Records     uint64 `json:"records"`
	Checkpoints uint64 `json:"checkpoints"`
	Topics      uint64 `json:"topics"`
	Consumers   uint64 `json:"consumers"`
	Segments    uint64 `json:"segments"`
	// SegmentsRead is how many of them a deep audit looked into.
	SegmentsRead uint64 `json:"segments_read"`
	Errors       uint64 `json:"errors"`
	Warnings     uint64 `json:"warnings"`
	Info         uint64 `json:"info"`
}

// Report is the result of an audit.
type Report struct {
	Verifier string `json:"verifier"`
	Mode     Mode   `json:"mode"`
	Target   string `json:"target"`
	Endpoint string `json:"endpoint,omitempty"`
	Cluster  string `json:"cluster,omitempty"`
	Started  string `json:"started"`
	TookMs   int64  `json:"took_ms"`
	// Complete is false if anything could not be read or judged. Reason
	// says what.
	Complete bool   `json:"complete"`
	Reason   string `json:"reason,omitempty"`

	// Sample is the share of segments a deep audit read, if not all.
	Sample float64 `json:"sample,omitempty"`

	ObjectsRead      uint64   `json:"objects_read"`
	BytesRead        uint64   `json:"bytes_read"`
	Requests         Requests `json:"requests"`
	EstimatedCostUSD float64  `json:"estimated_cost_usd"`
	// S3CostUSD is what the same requests cost at S3 list prices.
	S3CostUSD float64   `json:"s3_cost_usd"`
	Summary   Summary   `json:"summary"`
	Findings  []Finding `json:"findings"`

	// unjudged counts the errors that say an object is too new to judge.
	unjudged uint64
}

// Exit is the exit code for the report. Damage that was found outranks an
// audit that could not finish.
func (r *Report) Exit(strict bool) ExitCode {
	switch {
	case r.Summary.Errors > r.unjudged:
		return ExitErrors
	case !r.Complete:
		return ExitIncomplete
	case strict && r.Summary.Warnings > 0:
		return ExitWarnings
	}
	return ExitOK
}

type Options struct {
	Mode Mode
	// Parallel is how many reads are in flight at once.
	Parallel int
	// MaxSkew is how far commit times may run backwards.
	MaxSkew time.Duration
	// Sample is the share of segments that Deep reads, 0 for all of them.
	// SampleSeed picks which.
	Sample     float64
	SampleSeed uint64
	// Grace is the age below which garbage collection leaves a segment
	// alone, and Now is what ages are measured against.
	Grace time.Duration
	Now   time.Time
	// State is what earlier audits checked. This one adds to it.
	State *State
	// Prices are what the target charges for requests.
	Prices Prices
	// Version and Target are copied to the report.
	Version, Target string

	// whole is the largest segment read in one piece.
	whole int64
}

const (
	DefaultParallel = 64
	DefaultMaxSkew  = time.Minute
	DefaultGrace    = 24 * time.Hour

	defaultWhole = 8 << 20
)

func (o Options) withDefaults() Options {
	if o.Mode == "" {
		o.Mode = Standard
	}
	if o.Parallel <= 0 {
		o.Parallel = DefaultParallel
	}
	if o.MaxSkew <= 0 {
		o.MaxSkew = DefaultMaxSkew
	}
	if o.Grace <= 0 {
		o.Grace = DefaultGrace
	}
	if o.Now.IsZero() {
		o.Now = time.Now()
	}
	if o.whole <= 0 {
		o.whole = defaultWhole
	}
	return o
}
