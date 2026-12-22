package faultproxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// api stands in for Toxiproxy's own API and records what it was asked.
func api(t *testing.T, answer http.HandlerFunc) (*Server, func() []string) {
	calls := make(chan string, 100)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		calls <- strings.TrimSpace(r.Method + " " + r.URL.Path + " " + string(body))
		answer(w, r)
	}))
	t.Cleanup(srv.Close)
	return &Server{api: srv.URL}, func() []string {
		var out []string
		for len(calls) > 0 {
			out = append(out, <-calls)
		}
		return out
	}
}

func TestAFaultReplacesTheOneBefore(t *testing.T) {
	ctx := context.Background()
	s, calls := api(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"listen":"127.0.0.1:4711"}`) })
	p, err := s.Proxy(ctx, "store", "example.com:443")
	if err != nil || p.Addr != "127.0.0.1:4711" {
		t.Fatalf("%+v %v", p, err)
	}
	for _, f := range []Fault{{LoseReplies: true}, {Hold: 1500 * time.Millisecond, Slow: time.Second}, {Silent: true}, {}, {}} {
		if err := p.Set(ctx, f); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{
		`POST /proxies {"enabled":true,"listen":"127.0.0.1:0","name":"store","upstream":"example.com:443"}`,
		`POST /proxies/store/toxics {"name":"limit_data_downstream","type":"limit_data","stream":"downstream","toxicity":1,"attributes":{"bytes":0}}`,
		`DELETE /proxies/store/toxics/limit_data_downstream`,
		`POST /proxies/store/toxics {"name":"latency_upstream","type":"latency","stream":"upstream","toxicity":1,"attributes":{"latency":1500}}`,
		`POST /proxies/store/toxics {"name":"latency_downstream","type":"latency","stream":"downstream","toxicity":1,"attributes":{"latency":1000}}`,
		`DELETE /proxies/store/toxics/latency_upstream`,
		`DELETE /proxies/store/toxics/latency_downstream`,
		`POST /proxies/store/toxics {"name":"timeout_upstream","type":"timeout","stream":"upstream","toxicity":1,"attributes":{"timeout":0}}`,
		`POST /proxies/store/toxics {"name":"timeout_downstream","type":"timeout","stream":"downstream","toxicity":1,"attributes":{"timeout":0}}`,
		`DELETE /proxies/store/toxics/timeout_upstream`,
		`DELETE /proxies/store/toxics/timeout_downstream`,
	}
	if got := calls(); !slices.Equal(got, want) {
		t.Fatalf("asked for\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestErrorsNameWhatWasAsked(t *testing.T) {
	s, _ := api(t, func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "proxy exists", http.StatusConflict) })
	_, err := s.Proxy(context.Background(), "store", "x:1")
	if err == nil || !strings.Contains(err.Error(), "POST /proxies") || !strings.Contains(err.Error(), "proxy exists") {
		t.Fatal(err)
	}
}

func TestUpstreamOf(t *testing.T) {
	for in, want := range map[string]string{
		"http://127.0.0.1:19000":                 "127.0.0.1:19000",
		"https://acc.r2.cloudflarestorage.com":   "acc.r2.cloudflarestorage.com:443",
		"https://acc.r2.cloudflarestorage.com/x": "acc.r2.cloudflarestorage.com:443",
		"http://[::1]:9000":                      "[::1]:9000",
		"http://plain":                           "plain:80",
		"no url":                                 "",
		"":                                       "",
	} {
		if got, err := UpstreamOf(in); got != want || (err == nil) != (want != "") {
			t.Errorf("%q: %q %v", in, got, err)
		}
	}
}

func TestAProgramThatIsNotAProxyIsReported(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, Program)
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho wrong program\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	found, err := Find("")
	if err != nil || found != script {
		t.Fatalf("%q %v", found, err)
	}
	if _, err := Start(context.Background(), found); err == nil || !strings.Contains(err.Error(), "wrong program") {
		t.Fatal(err)
	}
	t.Setenv("PATH", t.TempDir())
	if _, err := Find(""); err == nil || !strings.Contains(err.Error(), "make bin/"+Program) {
		t.Fatal(err)
	}
}
