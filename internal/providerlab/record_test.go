package providerlab

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/profiles"
)

func usd(v float64) *float64 { return &v }

func TestNothingIsSentThatMightCostMoreThanAllowed(t *testing.T) {
	r2, err := profiles.Load("cloudflare-r2")
	if err != nil {
		t.Fatal(err)
	}
	aws, err := profiles.Load("aws-s3")
	if err != nil {
		t.Fatal(err)
	}
	unpriced := &store.Profile{Provider: "somebody"}
	run := store.Usage{Put: 20_000, Get: 10_000}
	for _, c := range []struct {
		name    string
		profile *store.Profile
		local   bool
		send    store.Usage
		caps    store.Budget
		allowed *float64
		refused string
		want    store.Budget
	}{
		{name: "local", local: true, send: run},
		{name: "local with a cap", local: true, send: run, caps: store.Budget{ClassA: 30_000}, want: store.Budget{ClassA: 30_000}},
		{name: "local past its cap", local: true, send: run, caps: store.Budget{ClassA: 19_999}, refused: "more than its caps"},
		{name: "nobody asked", profile: r2, send: run, refused: "pass --allow-spend"},
		{name: "inside the free tier", profile: r2, send: run, allowed: usd(0), want: store.Budget{ClassA: 25_200, ClassB: 13_500}},
		{name: "past the default cap", profile: r2, send: store.Usage{Put: 100_001}, allowed: usd(100), refused: "more than its caps"},
		{name: "past the free tier", profile: r2, send: store.Usage{Put: 2_000_000}, caps: store.Budget{ClassA: 3_000_000}, allowed: usd(1), refused: "may cost up to $6.76"},
		{name: "paid and not enough", profile: aws, send: run, allowed: usd(0.13), refused: "--allow-spend is $0.13"},
		{name: "paid and enough", profile: aws, send: run, allowed: usd(0.14), want: store.Budget{ClassA: 25_200, ClassB: 13_500}},
		{name: "no price", profile: unpriced, send: run, allowed: usd(100), refused: "no prices"},
	} {
		plan, err := Agree(c.profile, c.local, c.send, c.caps, c.allowed)
		switch {
		case c.refused != "":
			if !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), c.refused) {
				t.Errorf("%s: %v, want a refusal with %q", c.name, err, c.refused)
			}
		case err != nil || plan.Caps != c.want:
			t.Errorf("%s: %+v %v, want caps %+v", c.name, plan, err, c.want)
		}
	}
}

func TestDollarsNeverRoundDown(t *testing.T) {
	for v, want := range map[float64]string{0: "0", 0.001: "0.01", 0.14: "0.14", 0.141: "0.15", 2: "2", 1.5: "1.50"} {
		if got := dollars(v); got != want {
			t.Errorf("%v is printed as %s, want %s", v, got, want)
		}
	}
}

func TestRecordsHideTheAccountAndRoundTrip(t *testing.T) {
	r := Record{
		Schema: RecordSchema, Run: "r", Provider: "cloudflare-r2", Endpoint: "https://abc123.r2.cloudflarestorage.com", Engine: "1", SuiteRevision: Revision(),
		Started: time.Now().UTC().Truncate(time.Second), Params: DefaultParams(), Used: store.Usage{Put: 3, Get: 4},
		Results: []Result{{
			Suite: "PL-01", Status: Inconclusive, Messages: []string{`Put "https://mine.abc123.r2.cloudflarestorage.com/lab/x": dial tcp: lookup mine.abc123.r2.cloudflarestorage.com: no such host`},
			Facts: map[string]string{"threshold": "at https://abc123.r2.cloudflarestorage.com/mine/x"}, Latency: map[string]Dist{"put_small": {N: 1}},
		}},
	}
	r.Redact(r.Endpoint, "mine")
	path := filepath.Join(t.TempDir(), "run.json")
	if err := r.Write(path); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"abc123", "mine"} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("%q is in what gets published: %s", secret, raw)
		}
	}
	back, err := ReadRecord(path)
	if err != nil || !reflect.DeepEqual(*back, r) {
		t.Fatalf("%v\n%+v\n%+v", err, back, r)
	}
	if err := r.Write(path); !errors.Is(err, fs.ErrExist) {
		t.Errorf("raw results were replaced: %v", err)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(string(raw), `"schema": 1`, `"schema": 9`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadRecord(path); err == nil || !strings.Contains(err.Error(), "schema 9") {
		t.Errorf("another schema: %v", err)
	}
}

func TestARunIsAsGoodAsItsWorstSuite(t *testing.T) {
	for _, c := range []struct {
		want        Status
		interrupted bool
		got         []Status
	}{
		{Pass, false, []Status{Pass, Skipped, Recorded}},
		{Inconclusive, false, []Status{Pass, Inconclusive}},
		{Inconclusive, true, []Status{Pass}},
		{Fail, false, []Status{Inconclusive, Fail, Pass}},
		{Fail, true, []Status{Fail}},
	} {
		r := Record{Interrupted: c.interrupted}
		for _, s := range c.got {
			r.Results = append(r.Results, Result{Status: s})
		}
		if got := r.Outcome(); got != c.want {
			t.Errorf("%v interrupted %v: %s, want %s", c.got, c.interrupted, got, c.want)
		}
	}
}

func TestTheRevisionIsAboutTheSuites(t *testing.T) {
	if r := Revision(); len(r) != 7 || r != Revision() {
		t.Fatalf("revision %q", r)
	}
	for _, name := range append([]string{"create.go"}, reporting...) {
		if _, err := sources.ReadFile(name); err != nil {
			t.Error(err)
		}
	}
}
