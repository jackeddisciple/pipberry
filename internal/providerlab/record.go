package providerlab

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/store"
)

//go:embed *.go
var sources embed.FS

// reporting is the code that reads results and does not make them.
var reporting = []string{"record.go", "report.go", "evidence.go", "doc.go"}

// Revision names this version of the suites: results of two revisions are
// not the same experiment.
func Revision() string {
	h := sha256.New()
	names, _ := fs.Glob(sources, "*.go")
	for _, n := range names {
		if strings.HasSuffix(n, "_test.go") || slices.Contains(reporting, n) {
			continue
		}
		b, _ := sources.ReadFile(n)
		fmt.Fprintf(h, "%s %d\n%s", n, len(b), b)
	}
	return hex.EncodeToString(h.Sum(nil))[:7]
}

const RecordSchema = 1

// Record is one run of the lab, kept as raw evidence.
type Record struct {
	Schema        int         `json:"schema"`
	Run           string      `json:"run"`
	Provider      string      `json:"provider"`
	Variant       string      `json:"variant,omitempty"`
	Endpoint      string      `json:"endpoint,omitempty"`
	Simulated     bool        `json:"simulated,omitempty"`
	Note          string      `json:"note,omitempty"`
	Engine        string      `json:"engine_version"`
	SuiteRevision string      `json:"suite_revision"`
	Started       time.Time   `json:"started"`
	TookMs        int64       `json:"took_ms"`
	Params        Params      `json:"params"`
	Projected     store.Usage `json:"projected_requests"`
	Used          store.Usage `json:"used_requests"`
	Interrupted   bool        `json:"interrupted,omitempty"`
	Results       []Result    `json:"results"`
}

// Outcome sums a run up: any failure fails it, and a suite without an
// answer leaves it without one.
func (r *Record) Outcome() Status {
	out := Pass
	for _, s := range r.Results {
		switch s.Status {
		case Fail:
			return Fail
		case Inconclusive:
			out = Inconclusive
		case Pass, Recorded, Skipped:
		}
	}
	if r.Interrupted {
		return Inconclusive
	}
	return out
}

// Overspent lists the suites that sent more than was projected and than they
// counted as sent again. Retries are no excuse for the suites as a whole.
func (r *Record) Overspent() []string {
	over := func(used, projected store.Usage, again uint64) bool {
		return used.ByClass(store.ClassA) > projected.ByClass(store.ClassA)+again || used.ByClass(store.ClassB) > projected.ByClass(store.ClassB)+again
	}
	var out []string
	var used, projected store.Usage
	for _, s := range r.Results {
		used, projected = used.Add(s.Used), projected.Add(s.Projected)
		if over(s.Used, s.Projected, s.Counts["ambiguous"]+s.Counts["transient"]+s.Counts["throttled"]+s.Counts["conflict"]) {
			out = append(out, s.Suite)
		}
	}
	if over(used, projected, 0) {
		out = append(out, "all suites")
	}
	return out
}

func (r *Record) Result(suite string) (Result, bool) {
	i := slices.IndexFunc(r.Results, func(s Result) bool { return s.Suite == suite })
	if i < 0 {
		return Result{}, false
	}
	return r.Results[i], true
}

// Redact removes the account and the bucket from everything a run says:
// raw results are published.
func (r *Record) Redact(endpoint, bucket string) {
	var swaps []string
	if u, err := url.Parse(endpoint); err == nil {
		if account, rest, ok := strings.Cut(u.Hostname(), "."); ok && strings.HasSuffix(rest, "r2.cloudflarestorage.com") {
			swaps = append(swaps, account, "<account>")
		}
	}
	if bucket != "" {
		// A bucket called "s3" would take half the message with it.
		for _, around := range []string{"/%s/", "%s.", "%q"} {
			swaps = append(swaps, fmt.Sprintf(around, bucket), fmt.Sprintf(around, "<bucket>"))
		}
	}
	hide := strings.NewReplacer(swaps...)
	r.Endpoint, r.Note = hide.Replace(r.Endpoint), hide.Replace(r.Note)
	for i := range r.Results {
		s := &r.Results[i]
		for j := range s.Messages {
			s.Messages[j] = hide.Replace(s.Messages[j])
		}
		for k, v := range s.Facts {
			s.Facts[k] = hide.Replace(v)
		}
	}
}

// Write never replaces a file: raw results are not edited.
func (r *Record) Write(path string) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(append(b, '\n'))
	return errors.Join(err, f.Close())
}

func ReadRecord(path string) (*Record, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var r Record
	if err := dec.Decode(&r); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if r.Schema != RecordSchema {
		return nil, fmt.Errorf("%s: schema %d, and this version reads %d", path, r.Schema, RecordSchema)
	}
	return &r, nil
}

// Caps for a run on a provider that may bill, if nobody gives others.
const (
	DefaultClassA = 100_000
	DefaultClassB = 1_000_000
)

// Agree decides whether a run may start. Where someone bills for it the caps
// are what it needs with room for retries, for listing what to clean up, and
// little else, and it is refused rather than cut short.
func Agree(ask budget.Ask, local bool) (budget.Plan, error) {
	if !local {
		a, b := ask.Projected.ClassA, ask.Projected.ClassB
		ask.Caps = budget.Spent{ClassA: min(limitOr(ask.Caps.ClassA, DefaultClassA), a+a/4+200), ClassB: min(limitOr(ask.Caps.ClassB, DefaultClassB), b+b/4+1000)}
		ask.Exact = true
		plan, err := ask.Agree()
		plan.Caps.Reserve = 0
		return plan, err
	}
	plan := budget.Plan{Caps: store.Budget{ClassA: ask.Caps.ClassA, ClassB: ask.Caps.ClassB}}
	if ask.Caps.ClassA != 0 && ask.Projected.ClassA > ask.Caps.ClassA || ask.Caps.ClassB != 0 && ask.Projected.ClassB > ask.Caps.ClassB {
		return plan, budget.PastCaps(ask.Projected, ask.Caps)
	}
	return plan, nil
}

func limitOr(n, def uint64) uint64 {
	if n == 0 {
		return def
	}
	return n
}
