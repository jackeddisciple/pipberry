//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
)

func getJSON(t *testing.T, at string, query url.Values, into any) {
	t.Helper()
	res, err := http.Get(at + "?" + query.Encode()) //nolint:gosec,noctx // a local address
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatalf("%s answered %d: %.300s", at, res.StatusCode, raw)
	}
}

// make test-observe: what the checked in dashboard, alerts and settings make of
// a real agent, asked of a real Prometheus, Grafana and Jaeger.
func TestIntegrationObserve(t *testing.T) {
	listen := os.Getenv("PIPBERRY_OBSERVE")
	if listen == "" {
		t.Skip("PIPBERRY_OBSERVE is where Prometheus looks for the agent")
	}
	const prometheus, grafana, jaeger = "http://127.0.0.1:19090", "http://127.0.0.1:13000", "http://127.0.0.1:16686"
	began, self := time.Now(), fmt.Sprintf("observed-%d", time.Now().Unix())
	t.Setenv("PIPBERRY_STORAGE_PROVIDER", "memory")
	t.Setenv("PIPBERRY_SERVER_AGENT_ID", self)
	t.Setenv("PIPBERRY_TELEMETRY_OTLP_ENDPOINT", "http://127.0.0.1:4318")
	t.Setenv("PIPBERRY_TELEMETRY_TRACE_RATIO", "1")
	r := start(t, "server", "start", "--listen", listen)
	_, port, _ := strings.Cut(listen, ":")
	r.url = "http://127.0.0.1:" + port
	roundTrip(t, r.client(), "")
	ctx, stop := context.WithTimeout(context.Background(), time.Minute)
	defer stop()
	go func() {
		for seq := uint64(1); ctx.Err() == nil; seq++ {
			_, _ = r.client().Produce(ctx, connect.NewRequest(&pipberryv1.ProduceRequest{Topic: "orders", Partition: 1, ProducerId: []byte{0x01, 0x95, 15: 7}, Sequence: seq, Records: []*pipberryv1.Record{{Value: []byte("hi")}}}))
			_, _ = r.client().Fetch(ctx, connect.NewRequest(&pipberryv1.FetchRequest{Topic: "orders", Partition: 1}))
		}
	}()

	type answer struct {
		Status, Error string
		Data          struct{ Result []any }
	}
	ask := func(expr string, instant bool) answer {
		t.Helper()
		var a answer
		now := time.Now()
		if instant {
			getJSON(t, prometheus+"/api/v1/query", url.Values{"query": {expr}, "time": {fmt.Sprint(now.Unix())}}, &a)
		} else {
			getJSON(t, prometheus+"/api/v1/query_range", url.Values{"query": {expr}, "start": {fmt.Sprint(now.Add(-time.Minute).Unix())}, "end": {fmt.Sprint(now.Unix())}, "step": {"5"}}, &a)
		}
		return a
	}
	// Two scrapes make a rate.
	scraped := fmt.Sprintf(`rate(pipberry_appends_total{result="committed"}[20s]) * on (instance) group_left (agent) pipberry_agent_info{agent=%q} > 0`, self)
	for len(ask(scraped, true).Data.Result) == 0 {
		if ctx.Err() != nil {
			t.Fatal("Prometheus never saw the agent. On Linux it has to listen on more than 127.0.0.1")
		}
		time.Sleep(time.Second)
	}

	var d struct {
		Dashboard struct {
			Title  string
			Panels []struct {
				Title   string
				Targets []struct {
					Expr    string
					Instant bool
				}
			}
		}
	}
	getJSON(t, grafana+"/api/dashboards/uid/pipberry", nil, &d)
	if d.Dashboard.Title != "Pipberry" {
		t.Fatalf("Grafana has %+v", d)
	}
	var health struct{ Status string }
	getJSON(t, grafana+"/api/datasources/uid/prometheus/health", nil, &health)
	if health.Status != "OK" {
		t.Errorf("Grafana cannot ask Prometheus: %+v", health)
	}
	// A bucket in memory has no budget, and nobody collects in it.
	idle := map[string]bool{"Budget used": true, "Alerts in this time range": true, "Store requests that failed": true, "Last collection": true, "Orphan segments": true}
	fill := strings.NewReplacer("$__rate_interval", "20s", "$__range", "5m", "$agent", ".*", "$objective", "1")
	for _, p := range d.Dashboard.Panels {
		found := len(p.Targets) == 0 || idle[p.Title]
		for _, q := range p.Targets {
			a := ask(fill.Replace(q.Expr), q.Instant)
			if a.Status != "success" {
				t.Errorf("%s: %s: %s", p.Title, a.Error, q.Expr)
			}
			found = found || len(a.Data.Result) > 0
		}
		if !found {
			t.Errorf("%s is empty", p.Title)
		}
	}

	var rules struct {
		Data struct {
			Groups []struct {
				Rules []struct{ Name, Health, LastError string }
			}
		}
	}
	getJSON(t, prometheus+"/api/v1/rules", nil, &rules)
	n := 0
	for _, g := range rules.Data.Groups {
		for _, rule := range g.Rules {
			n++
			if rule.Health == "err" || rule.LastError != "" {
				t.Errorf("%s: %s", rule.Name, rule.LastError)
			}
		}
	}
	if n == 0 {
		t.Error("Prometheus has no alerts")
	}

	stop()
	r.stop()
	utc := func(at time.Time) []string { return []string{at.UTC().Format(time.RFC3339)} }
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(time.Second) {
		var traces json.RawMessage
		getJSON(t, jaeger+"/api/v3/traces", url.Values{
			"query.service_name": {"pipberry"}, "query.num_traces": {"20"},
			"query.start_time_min": utc(began.Add(-time.Second)), "query.start_time_max": utc(time.Now().Add(time.Minute)),
		}, &traces)
		if got := string(traces); strings.Contains(got, self) && strings.Contains(got, `"commit create"`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no trace of %s: %.300s", self, traces)
		}
	}
}
