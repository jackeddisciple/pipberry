package server

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/metrics"
)

var (
	selector  = regexp.MustCompile(`\b((?:pipberry|process|go)_[a-z_]+)(?:\{([^}]*)\})?`)
	matcher   = regexp.MustCompile(`([a-z_]+)\s*(?:=~|!~|!=|=)\s*"([^"]*)"`)
	grouping  = regexp.MustCompile(`\b(?:by|on|without|ignoring|group_left|group_right)\s*\(([^)]*)\)`)
	sample    = regexp.MustCompile(`(?m)^([a-z_]+)\{([^}]*)\}`)
	backticks = regexp.MustCompile("`([a-z_]+)`")
)

// vocabulary is every metric that is served, with its labels and what they
// can be.
type vocabulary struct {
	metrics map[string]string
	labels  map[string]map[string]bool
	values  map[string]bool
}

func whatIsServed(t *testing.T) vocabulary {
	t.Helper()
	v := vocabulary{metrics: allMetrics(t), labels: map[string]map[string]bool{}, values: map[string]bool{}}
	rec := httptest.NewRecorder()
	metrics.Handler(metrics.Process, metrics.Runtime).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	maps.Copy(v.metrics, metricTypes(rec.Body.String()))
	raw, err := os.ReadFile("../../docs/operations/metrics.md")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(raw)) {
		names := backticks.FindAllStringSubmatch(line, -1)
		for _, n := range names {
			v.values[n[1]] = true
		}
		if len(names) > 1 && v.metrics[names[0][1]] != "" {
			v.labels[names[0][1]] = map[string]bool{}
			for _, n := range names[1:] {
				v.labels[names[0][1]][n[1]] = true
			}
		}
	}
	for _, s := range sample.FindAllStringSubmatch(goldenMetrics(t), -1) {
		for _, m := range matcher.FindAllStringSubmatch(s[2], -1) {
			v.values[m[2]] = true
			if l := v.labels[v.family(s[1])]; l != nil {
				l[m[1]] = true
			} else {
				v.labels[v.family(s[1])] = map[string]bool{m[1]: true}
			}
		}
	}
	return v
}

func (v vocabulary) family(name string) string {
	for _, part := range []string{"_bucket", "_sum", "_count"} {
		if base, ok := strings.CutSuffix(name, part); ok && v.metrics[base] == "histogram" {
			return base
		}
	}
	return name
}

// check complains about whatever a query asks for that nobody serves.
func (v vocabulary) check(t *testing.T, where, query string) {
	t.Helper()
	of := map[string]bool{"instance": true, "job": true, "le": true, "role": true}
	found := selector.FindAllStringSubmatch(query, -1)
	if len(found) == 0 && !strings.HasPrefix(query, "up{") && !strings.HasPrefix(query, "vector(") {
		t.Errorf("%s asks for no metric: %s", where, query)
	}
	for _, s := range found {
		name := v.family(s[1])
		if v.metrics[name] == "" {
			t.Errorf("%s asks for %s, which nobody serves", where, s[1])
		}
		if v.metrics[name] == "histogram" && name == s[1] {
			t.Errorf("%s asks for %s without _bucket, _sum or _count", where, name)
		}
		for l := range v.labels[name] {
			of[l] = true
		}
		for _, m := range matcher.FindAllStringSubmatch(s[2], -1) {
			if !v.labels[name][m[1]] && !slices.Contains([]string{"instance", "job", "le"}, m[1]) {
				t.Errorf("%s: %s has no label %s", where, name, m[1])
			}
			for value := range strings.SplitSeq(m[2], "|") {
				if m[1] != "le" && !strings.HasPrefix(value, "$") && !v.values[value] {
					t.Errorf("%s: no %s of %s is ever %q", where, m[1], name, value)
				}
			}
		}
	}
	for _, g := range grouping.FindAllStringSubmatch(query, -1) {
		for l := range strings.SplitSeq(g[1], ",") {
			if l = strings.TrimSpace(l); l != "" && !of[l] {
				t.Errorf("%s groups by %s, which none of its metrics have", where, l)
			}
		}
	}
}

func fromYAML(t *testing.T, path string, into any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, into); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

// Every alert asks for what is served, leads to a runbook, and is tested both
// to go off and to stay quiet.
func TestAlerts(t *testing.T) {
	var rules struct {
		Groups []struct {
			Rules []struct {
				Alert, Expr string
				Labels      struct{ Severity string }
				Annotations struct {
					Summary string
					Runbook string `yaml:"runbook_url"`
				}
			}
		}
	}
	fromYAML(t, "../../deploy/prometheus/pipberry.rules.yml", &rules)
	var tests struct {
		Tests []struct {
			Alerts []struct {
				Name string `yaml:"alertname"`
				Exp  []any  `yaml:"exp_alerts"`
			} `yaml:"alert_rule_test"`
		}
	}
	fromYAML(t, "../../deploy/prometheus/pipberry.rules_test.yml", &tests)
	fires, quiet := map[string]bool{}, map[string]bool{}
	for _, c := range tests.Tests {
		for _, a := range c.Alerts {
			if len(a.Exp) > 0 {
				fires[a.Name] = true
			} else {
				quiet[a.Name] = true
			}
		}
	}
	raw, err := os.ReadFile("../../docs/operations/runbooks.md")
	if err != nil {
		t.Fatal(err)
	}
	runbooks := string(raw)
	v := whatIsServed(t)
	alerts := 0
	for _, g := range rules.Groups {
		for _, r := range g.Rules {
			alerts++
			v.check(t, r.Alert, r.Expr)
			if !slices.Contains([]string{"critical", "warning"}, r.Labels.Severity) || r.Annotations.Summary == "" {
				t.Errorf("%s has no severity or summary", r.Alert)
			}
			if !fires[r.Alert] || !quiet[r.Alert] {
				t.Errorf("%s is tested to go off: %v, and to stay quiet: %v", r.Alert, fires[r.Alert], quiet[r.Alert])
			}
			_, anchor, _ := strings.Cut(r.Annotations.Runbook, "/docs/operations/runbooks.md#")
			if title := strings.ReplaceAll(anchor, "-", " "); anchor == "" || !strings.Contains(strings.ToLower(runbooks), "\n## "+title+"\n") || !strings.Contains(runbooks, "`"+r.Alert+"`") {
				t.Errorf("%s has no runbook at %q", r.Alert, r.Annotations.Runbook)
			}
		}
	}
	if alerts == 0 {
		t.Fatal("no alerts")
	}
}
