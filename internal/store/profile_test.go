package store

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.yaml.in/yaml/v3"
)

const r2Example = `
provider: cloudflare-r2
endpoint: https://account.r2.cloudflarestorage.com
bucket_class: standard
suite_revision: 9b2d41c
measured: 2026-12-08
documented:
  source: "developers.cloudflare.com/r2, checked 2026-12-09"
  create_if_absent: true
  if_match: true
  strong_read_after_write: TBD
  strong_list: TBD
  checksum_sha256: TBD
  ranged_get: true
free_tier:
  class_a_per_month: 1000000
  class_b_per_month: 10000000
  storage_gb_month: 10
  source: "developers.cloudflare.com/r2/pricing, checked 2026-12-09"
observed:
  create_if_absent: {trials: 1000, writers: 8, multiple_winners: 0}
  read_after_create: {trials: 1000, stale_reads: 0}
  ambiguous_resolution: {trials: 200, resolved_by_readback: 200}
  latency_ms: {put_small: {p50: 41, p99: TBD}, get_small: {p50: TBD, p99: TBD}}
  client_location: "developer network"
verdict:
  authoritative_mode: supported
`

func TestParseProfile(t *testing.T) {
	p, err := ParseProfile([]byte(r2Example))
	if err != nil {
		t.Fatal(err)
	}
	if p.Provider != "cloudflare-r2" || p.Verdict.AuthoritativeMode != Supported || p.Measured != "2026-12-08" {
		t.Fatalf("profile %+v", p)
	}
	d := p.Documented
	if d.CreateIfAbsent != ClaimYes || d.IfMatch != ClaimYes || d.StrongReadAfterWrite != ClaimTBD || d.RangedGet != ClaimYes {
		t.Fatalf("documented %+v", d)
	}
	if p.FreeTier == nil || p.FreeTier.ClassAPerMonth != 1_000_000 || p.FreeTier.ClassBPerMonth != 10_000_000 || p.FreeTier.StorageGBMonth != 10 {
		t.Fatalf("free tier %+v", p.FreeTier)
	}
	o := p.Observed
	if o.CreateIfAbsent != (RaceTrials{Trials: 1000, Writers: 8}) || o.ReadAfterCreate.Trials != 1000 || o.AmbiguousResolution.ResolvedByReadback != 200 {
		t.Fatalf("observed %+v", o)
	}
	if put := o.LatencyMS["put_small"]; put.P50 != Known(41) || put.P99.Known {
		t.Fatalf("latency %+v", o.LatencyMS)
	}
	if unsafe, err := p.Admit(false); err != nil || unsafe {
		t.Fatalf("admit supported: unsafe=%v err=%v", unsafe, err)
	}
}

func TestProfileRoundTripsThroughYAML(t *testing.T) {
	p, err := ParseProfile([]byte(r2Example))
	if err != nil {
		t.Fatal(err)
	}
	out, err := yaml.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	q, err := ParseProfile(out)
	if err != nil {
		t.Fatalf("re-parse: %v\n%s", err, out)
	}
	if diff := cmp.Diff(p, q); diff != "" {
		t.Fatalf("round trip changed the profile:\n%s", diff)
	}
}

func TestParseProfileRejects(t *testing.T) {
	edit := func(old, repl string) string {
		if !strings.Contains(r2Example, old) {
			t.Fatalf("example has no %q", old)
		}
		return strings.Replace(r2Example, old, repl, 1)
	}
	cases := map[string]string{
		"unknown field":            edit("bucket_class: standard", "bucket_class: standard\nflavor: blue"),
		"claim not true/false/TBD": edit("if_match: true", "if_match: yes"),
		"claim as a list":          edit("if_match: true", "if_match: [true]"),
		"measure not a number":     edit("p50: 41", "p50: fast"),
		"bad verdict":              edit("authoritative_mode: supported", "authoritative_mode: great"),
		"missing verdict":          edit("verdict:\n  authoritative_mode: supported", ""),
		"bad provider":             edit("provider: cloudflare-r2", "provider: Cloudflare R2"),
		"bad date":                 edit("measured: 2026-12-08", "measured: yesterday"),
		"free tier without source": edit(`  source: "developers.cloudflare.com/r2/pricing, checked 2026-12-09"`, ""),
		"more winners than trials": edit("multiple_winners: 0", "multiple_winners: 1001"),
		"race with one writer":     edit("writers: 8", "writers: 1"),
		"stale reads over trials":  edit("stale_reads: 0", "stale_reads: 1001"),
		"resolved over trials":     edit("resolved_by_readback: 200", "resolved_by_readback: 201"),
		"c1 violated yet ok":       edit("multiple_winners: 0", "multiple_winners: 3"),
		"c2 violated yet ok":       edit("stale_reads: 0", "stale_reads: 1"),
		"c1 documented false":      edit("create_if_absent: true", "create_if_absent: false"),
		"supported without lab":    edit("read_after_create: {trials: 1000, stale_reads: 0}", "read_after_create: {trials: 0, stale_reads: 0}"),
		"observed without date":    edit("measured: 2026-12-08", "measured: TBD"),
		"two documents":            r2Example + "\n---\nprovider: x\n",
		"empty":                    "",
	}
	for name, doc := range cases {
		if _, err := ParseProfile([]byte(doc)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestViolatingProviderIsUnsupportedAndRefused(t *testing.T) {
	doc := strings.Replace(r2Example, "multiple_winners: 0", "multiple_winners: 2", 1)
	doc = strings.Replace(doc, "authoritative_mode: supported", "authoritative_mode: unsupported", 1)
	p, err := ParseProfile([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Admit(false); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("admit without the unsafe flag: %v", err)
	}
	if unsafe, err := p.Admit(true); err != nil || !unsafe {
		t.Fatalf("admit with the unsafe flag: unsafe=%v err=%v", unsafe, err)
	}
}

func TestUntestedProfileIsAdmitted(t *testing.T) {
	p, err := ParseProfile([]byte("provider: memory\nmeasured: TBD\nverdict:\n  authoritative_mode: not_tested\n"))
	if err != nil {
		t.Fatal(err)
	}
	if unsafe, err := p.Admit(false); err != nil || unsafe {
		t.Fatalf("unsafe=%v err=%v", unsafe, err)
	}
}

// Committed profiles must always parse, and stay "not_tested" until there
// are raw results of the provider lab to show for more.
func TestCommittedProfilesParse(t *testing.T) {
	paths, err := filepath.Glob("../../profiles/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) < 3 {
		t.Fatalf("expected the minio, cloudflare-r2 and aws-s3 profiles, found %v", paths)
	}
	for _, path := range paths {
		p, err := LoadProfile(path)
		if err != nil {
			t.Errorf("%s: %v", path, err)
			continue
		}
		if want := strings.TrimSuffix(filepath.Base(path), ".yaml"); p.Provider != want {
			t.Errorf("%s: provider %q does not match the file name", path, p.Provider)
		}
		runs, err := filepath.Glob("../../docs/evidence/providers/" + p.Provider + "-*.json")
		if err != nil {
			t.Fatal(err)
		}
		if len(runs) == 0 && (p.Verdict.AuthoritativeMode != NotTested || p.Observed.CreateIfAbsent.Trials != 0) {
			t.Errorf("%s: observed results must come from the lab", path)
		}
		if p.Verdict.AuthoritativeMode == Supported && len(runs) < 2 {
			t.Errorf("%s: supported on %d runs", path, len(runs))
		}
	}
	if _, err := LoadProfile("../../profiles/missing.yaml"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing profile: %v", err)
	}
}

func TestWhatAStoreEnforcesNeedsASource(t *testing.T) {
	p, err := ParseProfile([]byte(r2Example + `enforced: {agent_never_deletes: true, agent_only_creates: false, source: "checked"}` + "\n"))
	if err != nil || p.Enforced.AgentNeverDeletes != ClaimYes || p.Enforced.AgentOnlyCreates != ClaimNo || p.Enforced.VerifierOnlyReads != ClaimTBD {
		t.Fatalf("%+v %v", p, err)
	}
	for _, bad := range []string{`{agent_never_deletes: true}`, `{agent_sometimes_deletes: true, source: x}`} {
		if _, err := ParseProfile([]byte(r2Example + "enforced: " + bad + "\n")); err == nil {
			t.Errorf("%s was taken", bad)
		}
	}
}

func TestCostStartsWhereTheFreeTierEnds(t *testing.T) {
	p, err := ParseProfile([]byte(r2Example + `prices: {class_a_per_million_usd: 4.50, class_b_per_million_usd: 0.36, source: "checked"}` + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		a, b uint64
		want float64
	}{{0, 0, 0}, {1_000_000, 10_000_000, 0}, {2_000_000, 10_000_000, 4.5}, {500, 11_000_000, 0.36}} {
		if usd, known := p.CostUSD(c.a, c.b); !known || usd != c.want {
			t.Errorf("%d class A and %d class B: $%v %v, want $%v", c.a, c.b, usd, known, c.want)
		}
	}
	p.FreeTier = nil
	if usd, _ := p.CostUSD(1_000_000, 1_000_000); usd != 4.86 {
		t.Errorf("without a free tier: $%v", usd)
	}
	p.Prices = nil
	if _, known := p.CostUSD(1, 1); known {
		t.Error("a price out of nowhere")
	}
	for _, bad := range []string{`{class_a_per_million_usd: 1, class_b_per_million_usd: 1}`, `{class_a_per_million_usd: -1, class_b_per_million_usd: 1, source: x}`, `{class_a_per_million_usd: .nan, class_b_per_million_usd: 1, source: x}`} {
		if _, err := ParseProfile([]byte(r2Example + "prices: " + bad + "\n")); err == nil || !strings.Contains(err.Error(), "prices need") {
			t.Errorf("%s: %v", bad, err)
		}
	}
}
