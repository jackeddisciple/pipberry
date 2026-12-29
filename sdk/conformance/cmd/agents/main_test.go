package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

func post(t *testing.T, url, body string, out any) int {
	t.Helper()
	res, err := http.Post(url, "application/json", bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	if out != nil && res.StatusCode == http.StatusOK {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("%s: %s", url, raw)
		}
	}
	return res.StatusCode
}

func TestPagesMayCallAllOfIt(t *testing.T) {
	h, err := handler()
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/vectors", "/clusters", "/real", "/real/1/stop"} {
		for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodOptions} {
			r := httptest.NewRequest(method, path, http.NoBody)
			r.Header.Set("Origin", "https://shop.example")
			r.Header.Set("Access-Control-Request-Method", http.MethodPost)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if got := w.Header()["Access-Control-Allow-Origin"]; len(got) != 1 || got[0] != "https://shop.example" {
				t.Errorf("%s %s lets in %q", method, path, got)
			}
		}
	}
}

// What is committed on one agent is there on the next, after the first was
// killed and after it came back.
func TestRealAgentsShareABucketAndCanBeKilled(t *testing.T) {
	h, err := handler()
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	var c cluster
	if code := post(t, srv.URL+"/real", `{"agents": 2, "token": "secret", "faults": true}`, &c); code != http.StatusOK || len(c.Agents) != 2 {
		t.Fatalf("%d %+v", code, c)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := pipberry.Dial(ctx, c.Agents[0].URL, pipberry.WithToken("secret"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.CreateTopic(ctx, "orders", pipberry.TopicSpec{Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	p := client.Producer("orders", pipberry.ProducerOptions{})
	send := func(want uint64) {
		t.Helper()
		if off, err := p.Send(ctx, pipberry.Record{Value: []byte("x")}).Wait(ctx); err != nil || off != want {
			t.Fatalf("offset %d, want %d: %v", off, want, err)
		}
	}
	send(0)
	at := srv.URL + "/real/" + c.ID
	if code := post(t, at+"/kill/agent-a", "", nil); code != http.StatusNoContent {
		t.Fatalf("kill: %d", code)
	}
	if _, err := http.Get(c.Agents[0].URL + "/healthz"); err == nil {
		t.Fatal("agent-a still answers")
	}
	send(1)
	var back agentAt
	if code := post(t, at+"/start/agent-a", "", &back); code != http.StatusOK || back.ID != "agent-a" {
		t.Fatalf("start: %d %+v", code, back)
	}
	res, err := http.Get(back.URL + "/healthz")
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("agent-a did not come back: %v", err)
	}
	res.Body.Close()
	send(2)
	for _, c := range []struct {
		path string
		want int
	}{{"/kill/agent-z", http.StatusNotFound}, {"/start/agent-b", http.StatusConflict}, {"/stop", http.StatusNoContent}, {"/stop", http.StatusNotFound}} {
		if code := post(t, at+c.path, "", nil); code != c.want {
			t.Errorf("%s: %d, want %d", c.path, code, c.want)
		}
	}
	if code := post(t, srv.URL+"/real", `{"agents": 0}`, nil); code != http.StatusBadRequest {
		t.Errorf("no agents at all: %d", code)
	}
}

func TestItEndsWithItsInput(t *testing.T) {
	in, typed := io.Pipe()
	out, printed := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- run("127.0.0.1:0", in, printed) }()
	line := make([]byte, 64)
	n, err := out.Read(line)
	if err != nil {
		t.Fatal(err)
	}
	url := string(bytes.TrimSpace(line[:n]))
	res, err := http.Get(url + "/vectors")
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("%q does not answer: %v", url, err)
	}
	res.Body.Close()
	_ = typed.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("still there")
	}
}
