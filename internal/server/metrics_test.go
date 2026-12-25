package server

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/metrics"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/internal/store/s3/s3test"
	"github.com/jackeddisciple/pipberry/profiles"
)

// scrape reads /metrics into its samples by name and labels.
func scrape(t *testing.T, url, token string) map[string]float64 {
	t.Helper()
	req, err := http.NewRequestWithContext(testCtx(t), http.MethodGet, url+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("%d %s %v", res.StatusCode, raw, err)
	}
	out := map[string]float64{}
	for line := range strings.Lines(string(raw)) {
		if strings.HasPrefix(line, "#") {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if out[line[:i]], err = strconv.ParseFloat(strings.TrimSpace(line[i:]), 64); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
	}
	return out
}

// What a scrape says is what arrived at the store, and its price is the one
// on the list.
func TestTheRunningBillIsOfWhatArrived(t *testing.T) {
	srv := s3test.New()
	defer srv.Close()
	m, tally := store.NewMeter(store.Budget{ClassA: 1000}), &store.Tally{}
	bucket, err := s3.New(context.Background(), s3.Config{Endpoint: srv.URL, Bucket: "b", PathStyle: true, AccessKey: "k", SecretKey: "s", Meter: m, Tally: tally})
	if err != nil {
		t.Fatal(err)
	}
	aws, err := profiles.Load("aws-s3")
	if err != nil {
		t.Fatal(err)
	}
	minio, err := profiles.Load("minio")
	if err != nil {
		t.Fatal(err)
	}
	s := serve(t, bucket, HTTPConfig{Metrics: []metrics.Source{Requests(tally, aws, minio), BudgetUse("aws-s3", m, nil)}})
	mustCreate(t, s.agent, "orders", 1)
	for seq := range uint64(5) {
		mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("r", 1)}, core.Committed)
	}
	s.agent.Close()

	got, used := scrape(t, s.url, ""), srv.Usage()
	if n := got[`pipberry_store_requests_total{op="put",outcome="ok",prefix_class="segment",billing_class="class_a"}`]; n != 5 {
		t.Errorf("%v segments for 5 appends: %v", n, got)
	}
	sum := map[string]float64{}
	for name, v := range got {
		if labels, ok := strings.CutPrefix(name, `pipberry_store_requests_total{op="`); ok {
			op, _, _ := strings.Cut(labels, `"`)
			sum[op] += v
		}
	}
	for _, op := range store.Ops() {
		if sum[op.String()] != float64(used.Count(op)) {
			t.Errorf("%s: scraped %v, %d arrived", op, sum[op.String()], used.Count(op))
		}
		want := float64(used.Count(op)) * map[store.Class]float64{store.ClassA: 5e-6, store.ClassB: 0.4e-6}[op.Class()]
		if usd, ok := got[fmt.Sprintf(`pipberry_estimated_cost_usd_total{op="%s",provider="aws-s3"}`, op)]; !ok || math.Abs(usd-want) > 1e-12 {
			t.Errorf("%s costs %v, want %v", op, usd, want)
		}
		if _, ok := got[fmt.Sprintf(`pipberry_estimated_cost_usd_total{op="%s",provider="minio"}`, op)]; ok {
			t.Error("a price for a provider without a list")
		}
	}
	if share := got[`pipberry_budget_used_ratio{provider="aws-s3",billing_class="class_a",window="run"}`]; share != float64(used.ByClass(store.ClassA))/1000 {
		t.Errorf("%v of the budget used after %v", share, used)
	}
	if _, ok := got[`pipberry_budget_used_ratio{provider="aws-s3",billing_class="class_b",window="run"}`]; ok {
		t.Error("a share of a cap that is not there")
	}
}

func TestMetricsNeedATokenIfTheAPIDoes(t *testing.T) {
	s := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: everything(t, "secret"), Metrics: []metrics.Source{Requests(&store.Tally{})}})
	res, err := http.Get(s.url + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status %d without a token", res.StatusCode)
	}
	scrape(t, s.url, "secret")
}
