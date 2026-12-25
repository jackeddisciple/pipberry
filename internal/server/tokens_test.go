package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// everything is a token that may do it all, as every token could once.
func everything(t testing.TB, tokens ...string) *Tokens {
	t.Helper()
	out, err := ReadTokens("", tokens, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func newToken(t testing.TB, name string, scopes ...Scope) (token, line string) {
	t.Helper()
	token, g, err := NewToken(name, scopes)
	if err != nil {
		t.Fatal(err)
	}
	return token, g.String()
}

func writeTokens(t testing.TB, file string, lines ...string) {
	t.Helper()
	if err := os.WriteFile(file, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// Every call the API has takes a scope, and gets through with that one alone.
func TestWhatEachTokenIsGoodFor(t *testing.T) {
	file, tokens, lines := filepath.Join(t.TempDir(), "tokens"), map[Scope]string{}, []string{"# apps", ""}
	for _, s := range Scopes {
		token, line := newToken(t, "app-"+string(s), s)
		tokens[s], lines = token, append(lines, line)
	}
	writeTokens(t, file, append(lines, "bare-token")...)
	accepted, err := ReadTokens(file, []string{"from-env"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: accepted})
	look := []Scope{ScopeProduce, ScopeConsume, ScopeAdmin}
	want := map[string][]Scope{
		"Produce": {ScopeProduce}, "Fetch": {ScopeConsume}, "CommitOffset": {ScopeConsume}, "FetchOffset": {ScopeConsume},
		"CreateTopic": {ScopeAdmin}, "AlterTopic": {ScopeAdmin}, "TakeOverPartition": {ScopeAdmin}, "HandOffPartition": {ScopeAdmin},
		"DescribeTopic": look, "ListTopics": look, "DescribePartition": look, "DescribeAgent": look, "DescribeCluster": look,
	}
	methods := pipberryv1.File_pipberry_v1_log_proto.Services().ByName("LogService").Methods()
	if methods.Len() != len(want) {
		t.Fatalf("%d calls, %d checked", methods.Len(), len(want))
	}
	status := func(call, token string) int {
		t.Helper()
		code, _, _ := post(t, sv.url, call, `{}`, http.Header{"Authorization": {"Bearer " + token}})
		return code
	}
	for i := range methods.Len() {
		call := string(methods.Get(i).Name())
		for _, s := range Scopes {
			if refused := status(call, tokens[s]) == http.StatusForbidden; refused == slices.Contains(want[call], s) {
				t.Errorf("%s with a token for %s: refused %v", call, s, refused)
			}
		}
		for _, all := range []string{"bare-token", "from-env"} {
			if code := status(call, all); code == http.StatusForbidden || code == http.StatusUnauthorized {
				t.Errorf("%s with %s: %d", call, all, code)
			}
		}
		if code := status(call, tokens[ScopeAdmin]+"x"); code != http.StatusUnauthorized {
			t.Errorf("%s with a token nobody has: %d", call, code)
		}
	}
	for _, s := range Scopes {
		req, _ := http.NewRequest(http.MethodGet, sv.url+"/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+tokens[s])
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if ok := res.StatusCode == http.StatusOK; ok != (s == ScopeMetrics) || !ok && res.StatusCode != http.StatusForbidden {
			t.Errorf("metrics with a token for %s: %d", s, res.StatusCode)
		}
	}
	got := scrape(t, sv.url, tokens[ScopeMetrics])
	if a, b := got[`pipberry_refused_calls_total{reason="unauthenticated"}`], got[`pipberry_refused_calls_total{reason="permission_denied"}`]; a != 13 || b != 4*3+4*3+5+3 {
		t.Errorf("counted %v without a token and %v with the wrong one", a, b)
	}
}

// Who has no token for a call is turned away before an agent takes in what
// they send, and hears why in their own protocol.
func TestRefusedRequestsAreNotRead(t *testing.T) {
	file := filepath.Join(t.TempDir(), "tokens")
	token, line := newToken(t, "reader", ScopeConsume)
	writeTokens(t, file, line)
	accepted, err := ReadTokens(file, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: accepted})
	ask := func(client *http.Client, kind, auth string) (*http.Response, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		never, w := io.Pipe()
		context.AfterFunc(ctx, func() { _ = w.CloseWithError(ctx.Err()) })
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, sv.url+pipberryv1connect.LogServiceProduceProcedure, never)
		req.ContentLength = 8 << 20
		req.Header.Set("Content-Type", kind)
		req.Header.Set("Authorization", auth)
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		_, err = io.Copy(io.Discard, res.Body)
		return res, err
	}
	var asked sync.WaitGroup
	for _, kind := range []string{"application/json", "application/proto", "application/grpc", "application/grpc-web+proto"} {
		for auth, want := range map[string]string{"": "401 16", "Bearer " + token: "403 7"} {
			for version, client := range []*http.Client{{Transport: &http.Transport{}}, h2c()} {
				asked.Go(func() {
					res, err := ask(client, kind, auth)
					if err != nil {
						t.Errorf("%s, HTTP/%d: %v", kind, version+1, err)
						return
					}
					got, agent := fmt.Sprintf("%d %s", res.StatusCode, want[4:]), res.Header.Get(AgentHeader)+res.Trailer.Get(AgentHeader)
					if strings.Contains(kind, "grpc") {
						got = want[:4] + res.Header.Get("Grpc-Status") + res.Trailer.Get("Grpc-Status")
					}
					if got != want || agent != "agent-a" {
						t.Errorf("%s, HTTP/%d: %s from %q, want %s", kind, version+1, got, agent, want)
					}
				})
			}
		}
	}
	asked.Wait()
}

// What the API does not have is not there, whoever asks.
func TestUnknownCalls(t *testing.T) {
	for _, tokens := range []*Tokens{nil, everything(t, "secret")} {
		sv := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: tokens})
		for _, auth := range []string{"", "Bearer secret"} {
			req, _ := http.NewRequest(http.MethodPost, sv.url+"/pipberry.v1.LogService/DropEverything", strings.NewReader("{}"))
			req.Header = http.Header{"Authorization": {auth}, "Content-Type": {"application/json"}}
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			if res.StatusCode != http.StatusNotFound {
				t.Errorf("with %q: %d", auth, res.StatusCode)
			}
		}
	}
}

// A token is taken back by deleting its line, without a restart. A file that
// makes no sense takes nobody's away.
func TestTokensChangeWhileTheAgentRuns(t *testing.T) {
	file := filepath.Join(t.TempDir(), "tokens")
	first, firstLine := newToken(t, "first", ScopeAdmin)
	second, secondLine := newToken(t, "second", ScopeAdmin)
	writeTokens(t, file, firstLine)
	accepted, err := ReadTokens(file, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	accepted.grants.every = 0
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: accepted})
	check := func(when string, token string, want int) {
		t.Helper()
		if code, _, _ := post(t, sv.url, "ListTopics", `{}`, http.Header{"Authorization": {"Bearer " + token}}); code != want {
			t.Fatalf("%s: %d, want %d", when, code, want)
		}
	}
	check("first", first, 200)
	check("second too early", second, 401)
	writeTokens(t, file, firstLine, secondLine)
	check("both", first, 200)
	check("both", second, 200)
	writeTokens(t, file, secondLine, "third everything")
	check("a broken file", first, 200)
	writeTokens(t, file, secondLine)
	check("first taken back", first, 401)
	check("second stays", second, 200)
}

func TestTokenFilesThatMakeNoSense(t *testing.T) {
	_, line := newToken(t, "app", ScopeProduce)
	hash := line[strings.LastIndex(line, " ")+1:]
	for name, lines := range map[string][]string{
		"no tokens": {"# none"}, "a name alone with a scope": {"app produce"}, "an unknown scope": {"app write " + hash}, "no scope": {"app , " + hash},
		"a token in the open": {"app produce pipberry_secret"}, "half a hash": {"app produce " + hash[:20]}, "a name twice": {line, line}, "a hash alone": {hash},
		"a name that is none": {"a/b produce " + hash},
	} {
		file := filepath.Join(t.TempDir(), "tokens")
		writeTokens(t, file, lines...)
		if _, err := ReadTokens(file, nil, slog.New(slog.DiscardHandler)); err == nil {
			t.Errorf("%s is fine", name)
		} else if strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: the error gives a token away: %v", name, err)
		}
	}
	if none, err := ReadTokens("", nil, slog.New(slog.DiscardHandler)); none != nil || err != nil {
		t.Errorf("no tokens at all: %v %v", none, err)
	}
}

// Who changed what is in the log, by the name of the token and never by the
// token itself.
func TestAdminCallsAreLogged(t *testing.T) {
	var log lockedBuffer
	file := filepath.Join(t.TempDir(), "tokens")
	token, line := newToken(t, "ops", ScopeAdmin)
	writeTokens(t, file, line)
	accepted, err := ReadTokens(file, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	cfg := testAgentConfig(memory.New(memory.Config{}), "agent-a")
	cfg.Logger = NewLogger(&log, LogJSON, slog.LevelInfo)
	a, err := StartAgent(testCtx(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	srv := httptest.NewServer(NewHandler(a, HTTPConfig{Tokens: accepted}))
	defer srv.Close()
	url, auth := srv.URL, http.Header{"Authorization": {"Bearer " + token}}
	post(t, url, "CreateTopic", `{"name": "orders", "partitions": 2}`, auth)
	post(t, url, "CreateTopic", `{"name": "orders", "partitions": 3}`, auth)
	post(t, url, "ListTopics", `{}`, auth)
	post(t, url, "TakeOverPartition", `{"topic": "nope"}`, auth)
	log.mu.Lock()
	got := log.b.String()
	log.mu.Unlock()
	for _, want := range []string{`"msg":"admin call","agent":"agent-a","call":"CreateTopic","by":"ops","code":"ok"`, `"code":"already_exists"`, `"code":"topic_not_found"`, `\"partitions\":2`} {
		if !strings.Contains(strings.ReplaceAll(got, `\": `, `\":`), want) {
			t.Errorf("no %s in\n%s", want, got)
		}
	}
	if strings.Contains(got, token) || strings.Contains(got, "ListTopics") {
		t.Errorf("too much in\n%s", got)
	}
}

// The owner has another file, where the token is good for less. Its refusal
// says that nothing was written, so it is no unknown result.
func TestAnOwnersRefusalIsPassedOn(t *testing.T) {
	s, dir := memory.New(memory.Config{}), t.TempDir()
	token, line := newToken(t, "app", ScopeProduce)
	up := func(name, line string) (*Agent, string) {
		file := filepath.Join(dir, name)
		writeTokens(t, file, line)
		accepted, err := ReadTokens(file, nil, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewUnstartedServer(nil)
		cfg := testAgentConfig(s, name)
		cfg.Liveness = liveConfig(name)
		cfg.Liveness.Endpoint = "http://" + srv.Listener.Addr().String()
		a, err := StartAgent(testCtx(t), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(a.Close)
		srv.Config.Handler = NewHandler(a, HTTPConfig{Tokens: accepted, ForwardToOwner: true})
		srv.Start()
		t.Cleanup(srv.Close)
		return a, srv.URL
	}
	owner, _ := up("agent-b", strings.Replace(line, "produce", "consume", 1))
	mustCreate(t, owner, "orders", 1)
	a, url := up("agent-a", line)
	waitMembers(t, a, "agent-a", "agent-b")
	code, out, _ := post(t, url, "Produce", `{"topic": "orders", "producerId": "AZUAAAAAAAAAAAAAAAAACg==", "records": [{"value": "aGk="}]}`, http.Header{"Authorization": {"Bearer " + token}})
	if code != http.StatusForbidden || !strings.Contains(fmt.Sprint(out["message"]), "owner agent-b") {
		t.Fatalf("%d %v", code, out)
	}
}
