//go:build integration

package faultproxy

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func toxiproxy(t *testing.T) *Server {
	t.Helper()
	path, err := Find("")
	if err != nil {
		path, err = Find("../../bin/" + Program)
	}
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := Start(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

// Each fault does to a real connection what its name says.
func TestIntegrationToxiproxyFaults(t *testing.T) {
	ctx := context.Background()
	var served atomic.Int64
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		fmt.Fprint(w, served.Add(1))
	}))
	defer origin.Close()
	p, err := toxiproxy(t).Proxy(ctx, "origin", strings.TrimPrefix(origin.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 400 * time.Millisecond, Transport: &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, network, p.Addr)
	}}}
	put := func() error {
		req, _ := http.NewRequest(http.MethodPut, "http://origin/k", strings.NewReader("body"))
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		_, err = io.Copy(io.Discard, res.Body)
		return err
	}
	set := func(f Fault) {
		t.Helper()
		if err := p.Set(ctx, f); err != nil {
			t.Fatal(err)
		}
	}
	wantServed := func(what string, n int64) {
		t.Helper()
		for end := time.Now().Add(3 * time.Second); served.Load() != n; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%s: served %d requests, want %d", what, served.Load(), n)
			}
		}
	}
	if err := put(); err != nil {
		t.Fatal(err)
	}
	set(Fault{LoseReplies: true})
	if err := put(); err == nil {
		t.Fatal("the reply was not lost")
	}
	wantServed("a lost reply", 2)

	set(Fault{})
	if err := put(); err != nil {
		t.Fatalf("after healing: %v", err)
	}
	set(Fault{Hold: 800 * time.Millisecond})
	start := time.Now()
	if err := put(); err == nil {
		t.Fatal("a held request was answered in time")
	}
	if n := served.Load(); n != 3 {
		t.Fatalf("a held request arrived early: %d", n)
	}
	wantServed("a held request", 4)
	if took := time.Since(start); took < 700*time.Millisecond {
		t.Fatalf("held for %v only", took)
	}

	set(Fault{Slow: 150 * time.Millisecond})
	start = time.Now()
	if err := put(); err != nil || time.Since(start) < 140*time.Millisecond {
		t.Fatalf("slow: %v after %v", err, time.Since(start))
	}
	wantServed("a slow reply", 5)
	set(Fault{Silent: true})
	if err := put(); err == nil {
		t.Fatal("a silent network answered")
	}
	set(Fault{})
	if err := put(); err != nil {
		t.Fatalf("after healing: %v", err)
	}
	wantServed("requests into the void", 6)
}
