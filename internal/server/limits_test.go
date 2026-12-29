package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// limited is a token with these limits, and a file that lets it in.
func limited(t testing.TB, name string, scopes []Scope, limits ...string) (token, line string) {
	t.Helper()
	token, g, err := NewToken(name, scopes, limits...)
	if err != nil {
		t.Fatal(err)
	}
	return token, g.String()
}

func accept(t testing.TB, lines ...string) *Tokens {
	t.Helper()
	file := filepath.Join(t.TempDir(), "tokens")
	writeTokens(t, file, lines...)
	out, err := ReadTokens(file, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func bearer(token string) http.Header { return http.Header{"Authorization": {"Bearer " + token}} }

var forAPI = []Scope{ScopeProduce, ScopeConsume, ScopeAdmin}

// A token for some topics reaches those and no others with any call there is,
// and does not even hear of the others.
func TestATokenForSomeTopics(t *testing.T) {
	ada, line := limited(t, "ada", forAPI, "topics=ada.*,shared")
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: accept(t, line)})
	reach := []string{"ada.orders", "shared"}
	beyond := []string{"bob.orders", "ada", "shared.more", "adax", ""}
	for _, topic := range []string{"ada.orders", "shared", "bob.orders", "ada", "shared.more"} {
		mustCreate(t, sv.agent, topic, 1)
		mustProduce(t, sv.agent, writer.Produce{Topic: topic, Producer: producerA, Records: recs("x", 1)}, core.Committed)
	}
	// These are about no topic. What they say is looked at below.
	about, refused := []string{"ListTopics", "DescribeAgent", "DescribeCluster"}, 0
	methods := pipberryv1.File_pipberry_v1_log_proto.Services().ByName("LogService").Methods()
	for i := range methods.Len() {
		call, fields := string(methods.Get(i).Name()), methods.Get(i).Input().Fields()
		field := "topic"
		if fields.ByName("topic") == nil {
			field = "name"
		}
		if fields.ByTextName(field) == nil {
			if !slices.Contains(about, call) {
				t.Errorf("%s names no topic, so nothing keeps it to those of a token", call)
			}
			continue
		}
		for _, topic := range beyond {
			code, out, _ := post(t, sv.url, call, fmt.Sprintf(`{%q: %q}`, field, topic), bearer(ada))
			if code != http.StatusForbidden || !strings.Contains(fmt.Sprint(out["message"]), "ada.*,shared") {
				t.Errorf("%s of %q: %d %v", call, topic, code, out)
			}
			refused++
		}
		for _, topic := range reach {
			if code, out, _ := post(t, sv.url, call, fmt.Sprintf(`{%q: %q}`, field, topic), bearer(ada)); code == http.StatusForbidden {
				t.Errorf("%s of %q: %v", call, topic, out)
			}
		}
	}
	_, out, _ := post(t, sv.url, "ListTopics", `{}`, bearer(ada))
	var names []string
	for _, topic := range out["topics"].([]any) {
		names = append(names, topic.(map[string]any)["name"].(string))
	}
	if slices.Sort(names); !slices.Equal(names, reach) {
		t.Errorf("sees the topics %v", names)
	}
	for _, call := range about {
		code, out, _ := post(t, sv.url, call, `{}`, bearer(ada))
		if raw, _ := json.Marshal(out); code != http.StatusOK || strings.Contains(string(raw), "bob") {
			t.Errorf("%s: %d %s", call, code, raw)
		}
	}
	if m, want := metricsOf(sv.agent), fmt.Sprintf(`pipberry_refused_calls_total{reason="permission_denied"} %d`, refused); refused < 40 || !strings.Contains(m, want) {
		t.Errorf("no %s in %s", want, m)
	}
}

func metricsOf(a *Agent) string {
	w := httptest.NewRecorder()
	var open *Tokens
	open.Scrape(nil, a.scraped(nil)...).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return w.Body.String()
}

// Groups owned by an agent are named after topics.
func TestATokenForSomeTopicsSeesOnlyTheirGroups(t *testing.T) {
	token, line := limited(t, "ada", []Scope{ScopeConsume}, "topics=ada.*")
	s := memory.New(memory.Config{})
	srv := httptest.NewUnstartedServer(nil)
	cfg := testAgentConfig(s, "agent-a")
	cfg.Liveness = liveConfig("agent-a")
	cfg.Liveness.Endpoint = "http://" + srv.Listener.Addr().String()
	a, err := StartAgent(testCtx(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	srv.Config.Handler = NewHandler(a, HTTPConfig{Tokens: accept(t, line)})
	srv.Start()
	t.Cleanup(srv.Close)
	for _, topic := range []string{"ada.orders", "bob.orders"} {
		mustCreate(t, a, topic, 1)
		mustProduce(t, a, writer.Produce{Topic: topic, Producer: producerA, Records: recs("x", 1)}, core.Committed)
	}
	eventually(t, "both groups in the heartbeat", func() bool {
		v, err := a.Members(testCtx(t))
		return err == nil && len(v.Agents) == 1 && len(v.Agents[0].Owned) == 2
	})
	_, out, _ := post(t, srv.URL, "DescribeCluster", `{}`, bearer(token))
	raw, _ := json.Marshal(out)
	if want := `"ownedGroups":[{"commitGroup":"ada.orders.g0","epoch":"1"}]`; !strings.Contains(string(raw), want) || !strings.Contains(string(raw), srv.URL) {
		t.Errorf("sees %s", raw)
	}
}

// A second's worth goes through at once, what comes next waits for its turn,
// and whoever would wait longer than a second is told when to come back.
func TestASecondsAllowance(t *testing.T) {
	const ms = time.Millisecond
	var u usage
	at := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		what        string
		after       time.Duration
		n           int64
		hold, later time.Duration
	}{
		{"half of it", 0, 50, 0, 0},
		{"the other half", 0, 50, 0, 0},
		{"one more, that is owed", 0, 10, 0, 0},
		{"waits until that is made up for", 0, 80, 100 * ms, 0},
		{"waits behind the others", 0, 20, 900 * ms, 0},
		{"too long a wait", 0, 1, 0, 100 * ms},
		{"nor has asking cost anything", 0, 1, 0, 100 * ms},
		{"back as soon as told", 100 * ms, 1, time.Second, 0},
		{"a second later there is a little to wait", time.Second, 1, 10 * ms, 0},
		{"more than there ever is at once goes when all is made up for", 20 * ms, 1000, 0, 0},
		{"and is owed for ten seconds", 0, 1, 0, 9 * time.Second},
		{"idle for long is no more than a second in hand", time.Hour, 100, 0, 0},
		{"which is used up now", 0, 100, 0, 0},
		{"now it is owed", 0, 1, time.Second, 0},
	} {
		at = at.Add(c.after)
		if hold, later := u.take(Allowance{Second: 100}, c.n, at); hold != c.hold || later != c.later {
			t.Fatalf("%s: held %v and sent away %v, not %v and %v", c.what, hold, later, c.hold, c.later)
		}
	}
}

// What is left for a day is never overdrawn, and there is a new day at
// midnight UTC.
func TestADaysAllowance(t *testing.T) {
	var u usage
	a, at := Allowance{Day: 1000}, time.Date(2026, 3, 1, 23, 0, 0, 0, time.FixedZone("far away", 5*3600))
	midnight := 6 * time.Hour
	take := func(n int64, wantLater time.Duration) {
		t.Helper()
		if hold, later := u.take(a, n, at); hold != 0 || later != wantLater {
			t.Fatalf("%d: held %v and sent away %v, not %v", n, hold, later, wantLater)
		}
	}
	take(600, 0)
	take(500, midnight)
	take(400, 0)
	take(1, midnight)
	at = at.Add(midnight - time.Second)
	take(1, time.Second)
	at = at.Add(time.Second)
	take(1000, 0)
	take(1, 24*time.Hour)
}

// However many ask for however much, in no stretch of time does more go
// through than the allowance has for it, and nobody who does as told is sent
// away twice.
func TestAllowancesHoldForAnyone(t *testing.T) {
	for seed := range uint64(300) {
		r := rand.New(rand.NewPCG(seed, 1))
		a := Allowance{Second: 1 + r.Int64N(1000)}
		if r.IntN(2) == 0 {
			a.Day = a.Second * (1 + r.Int64N(200))
		}
		type passed struct {
			asked, at time.Time
			n         int64
		}
		var u usage
		var through []passed
		at, most := time.Date(2026, 3, 1, 23, 50, 0, 0, time.UTC), int64(0)
		for range 400 {
			at = at.Add(time.Duration(r.ExpFloat64() * float64(time.Second) / 2))
			n := 1 + r.Int64N(2*a.Second)
			if a.Day > 0 {
				n = min(n, a.Day)
			}
			hold, later := u.take(a, n, at)
			if hold < 0 || later < 0 || hold > patience || hold > 0 && later > 0 {
				t.Fatalf("seed %d: held %v and sent away %v", seed, hold, later)
			}
			if later > 0 {
				after := u
				if _, again := after.take(a, n, at.Add(later)); again > 0 {
					t.Fatalf("seed %d: came back after %v as told, and was sent away for %v", seed, later, again)
				}
				continue
			}
			most = max(most, n)
			through = append(through, passed{at, at.Add(hold), n})
		}
		for i := range through {
			sum := int64(0)
			for _, p := range through[i:] {
				sum += p.n
				stretch := p.at.Sub(through[i].at) + time.Second
				if limit := int64(stretch.Seconds()*float64(a.Second)) + most + 1; sum > limit {
					t.Fatalf("seed %d: %d in %v at %d a second", seed, sum, stretch, a.Second)
				}
			}
		}
		if a.Day == 0 {
			continue
		}
		days := map[int64]int64{}
		for _, p := range through {
			day := p.asked.Unix() / 86400
			if days[day] += p.n; days[day] > a.Day {
				t.Fatalf("seed %d: %d in a day that has %d", seed, days[day], a.Day)
			}
		}
	}
}

// inside runs a handler where time passes as fast as it can.
type inside struct{ h http.Handler }

func (s inside) call(method, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/pipberry.v1.LogService/"+method, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	s.h.ServeHTTP(w, r)
	return w
}

func startInside(t *testing.T, log io.Writer, tokens *Tokens) (inside, *Agent) {
	t.Helper()
	cfg := testAgentConfig(memory.New(memory.Config{}), "agent-a")
	cfg.Logger = NewLogger(log, LogJSON, slog.LevelInfo)
	a, err := StartAgent(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	return inside{NewHandler(a, HTTPConfig{Tokens: tokens})}, a
}

func TestCallsOverTheLimitWaitOrComeBackLater(t *testing.T) {
	ada, adas := limited(t, "ada", forAPI, "calls=5/s")
	bob, bobs := limited(t, "bob", forAPI, "calls=5/s")
	tokens := accept(t, adas, bobs)
	synctest.Test(t, func(t *testing.T) {
		var log lockedBuffer
		in, a := startInside(t, &log, tokens)
		began := time.Now()
		for i, want := range []time.Duration{0, 0, 0, 0, 0, 0, 200, 400, 600, 800, 1000} {
			go func() {
				if w := in.call("ListTopics", ada, `{}`); w.Code != http.StatusOK || time.Since(began) != want*time.Millisecond {
					t.Errorf("call %d: %d after %v, not after %v ms", i, w.Code, time.Since(began), want)
				}
			}()
			synctest.Wait()
		}
		for range 3 {
			w := in.call("ListTopics", ada, `{}`)
			if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" || w.Header().Get(AgentHeader) != "agent-a" ||
				!strings.Contains(w.Body.String(), `"resource_exhausted"`) || !strings.Contains(w.Body.String(), "ada may make calls at 5/s") {
				t.Fatalf("%d %v %s", w.Code, w.Header(), w.Body)
			}
		}
		if w := in.call("ListTopics", bob, `{}`); w.Code != http.StatusOK || time.Since(began) != 0 {
			t.Errorf("another token: %d after %v", w.Code, time.Since(began))
		}
		time.Sleep(time.Second)
		if w := in.call("ListTopics", ada, `{}`); w.Code != http.StatusOK {
			t.Errorf("came back as told: %d %s", w.Code, w.Body)
		}
		if m := metricsOf(a); !strings.Contains(m, `pipberry_refused_calls_total{reason="resource_exhausted"} 3`) {
			t.Errorf("no such count in %s", m)
		}
		if said := log.lines(t, "a token is over its limit"); len(said) != 1 || said[0]["token"] != "ada" || said[0]["limit"] != "calls=5/s" {
			t.Errorf("the log says %v", said)
		}
		time.Sleep(time.Hour)
		for range 20 {
			go in.call("ListTopics", ada, `{}`)
		}
		time.Sleep(time.Minute)
		if said := log.lines(t, "a token is over its limit"); len(said) != 2 {
			t.Errorf("the log says it %d times", len(said))
		}
	})
}

// Calls that wait for records hold no more places than the token has, and give
// theirs back however they end.
func TestCallsAtTheSameTime(t *testing.T) {
	ada, adas := limited(t, "ada", forAPI, "open=2")
	bob, bobs := limited(t, "bob", forAPI, "open=2")
	tokens := accept(t, adas, bobs)
	synctest.Test(t, func(t *testing.T) {
		in, a := startInside(t, io.Discard, tokens)
		mustCreate(t, a, "orders", 1)
		const wait = `{"topic": "orders", "maxWaitMs": 10000}`
		for round := range 3 {
			for range 2 {
				go in.call("Fetch", ada, wait)
			}
			synctest.Wait()
			w := in.call("ListTopics", ada, `{}`)
			if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" || !strings.Contains(w.Body.String(), "ada may make calls 2 at a time") {
				t.Fatalf("round %d, a third one: %d %v %s", round, w.Code, w.Header(), w.Body)
			}
			if w := in.call("ListTopics", bob, `{}`); w.Code != http.StatusOK {
				t.Fatalf("another token: %d %s", w.Code, w.Body)
			}
			time.Sleep(11 * time.Second)
			for _, body := range []string{`{}`, `{"topic": "nope"}`, `not json`} {
				for range 5 {
					if w := in.call("Fetch", ada, body); w.Code == http.StatusTooManyRequests {
						t.Fatalf("round %d, after %s: %s", round, body, w.Body)
					}
				}
			}
		}
	})
}

// A call that is refused over one limit gives back what it had of another.
func TestARefusedCallIsNotOpen(t *testing.T) {
	ada, adas := limited(t, "ada", forAPI, "open=1", "calls=1/day")
	tokens := accept(t, adas)
	synctest.Test(t, func(t *testing.T) {
		in, _ := startInside(t, io.Discard, tokens)
		for range 2 {
			if w := in.call("ListTopics", ada, `{}`); w.Code != http.StatusOK {
				t.Fatalf("%d %s", w.Code, w.Body)
			}
			for range 2 {
				if w := in.call("ListTopics", ada, `{}`); !strings.Contains(w.Body.String(), "ada may make calls at 1/day and has 0 left") {
					t.Fatalf("%d %s", w.Code, w.Body)
				}
			}
			time.Sleep(24 * time.Hour)
		}
	})
}

func produceBody(seq, size int) string {
	return fmt.Sprintf(`{"topic": "orders", "producerId": "AZUAAAAAAAAAAAAAAAAACg==", "sequence": "%d", "records": [{"value": %q}]}`, seq, strings.Repeat("aaaa", size/3))
}

// Records are measured as everywhere else: 16 bytes, and what is in them.
func TestWritesAndReadsOverTheLimit(t *testing.T) {
	token, line := limited(t, "ada", forAPI, "write=1000B/s,5000B/day", "read=3KiB/s")
	tokens := accept(t, line)
	synctest.Test(t, func(t *testing.T) {
		in, a := startInside(t, io.Discard, tokens)
		mustCreate(t, a, "orders", 1)
		send := func(seq int) (*httptest.ResponseRecorder, time.Duration) {
			began := time.Now()
			w := in.call("Produce", token, produceBody(seq, 984))
			return w, time.Since(began).Round(100 * time.Millisecond)
		}
		for seq, want := range []time.Duration{0, 0, 1000 * time.Millisecond} {
			if w, took := send(seq); !strings.Contains(w.Body.String(), "RESULT_COMMITTED") || took != want {
				t.Fatalf("batch %d: %d %s after %v, not after %v", seq, w.Code, w.Body, took, want)
			}
		}
		// Turned away by the headers, while what was written is made up for.
		body := &counted{Reader: strings.NewReader(produceBody(3, 984))}
		go in.call("Produce", token, produceBody(3, 984))
		synctest.Wait()
		r := httptest.NewRequest(http.MethodPost, pipberryv1connect.LogServiceProduceProcedure, body)
		r.Header = bearer(token)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		in.h.ServeHTTP(w, r)
		if w.Code != http.StatusTooManyRequests || body.n != 0 || !strings.Contains(w.Body.String(), "ada may write 1000B/s") {
			t.Fatalf("%d %s, and %d bytes were read", w.Code, w.Body, body.n)
		}
		time.Sleep(time.Minute)
		if w, _ := send(4); w.Code != http.StatusOK {
			t.Fatalf("the last batch of the day: %d %s", w.Code, w.Body)
		}
		w, _ = send(5)
		wait, _ := strconv.Atoi(w.Header().Get("Retry-After"))
		midnight := time.Until(time.Now().UTC().Truncate(24 * time.Hour).Add(24 * time.Hour))
		if early := time.Duration(wait)*time.Second - midnight; w.Code != http.StatusTooManyRequests || early < 0 || early >= time.Second || !strings.Contains(w.Body.String(), "ada may write 5000B/day") {
			t.Fatalf("%d, come back in %d s: %s", w.Code, wait, w.Body)
		}

		// A fetch brings no more than a second allows, whatever it asks for:
		// two of the five.
		began := time.Now()
		for i, want := range []time.Duration{0, 0, 300 * time.Millisecond} {
			w := in.call("Fetch", token, `{"topic": "orders", "maxBytes": 1000000}`)
			var got struct{ Records []any }
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Records) != 2 || time.Since(began).Round(100*time.Millisecond) != want {
				t.Fatalf("fetch %d: %d with %d records after %v: %v", i, w.Code, len(got.Records), time.Since(began), err)
			}
		}
		time.Sleep(time.Duration(wait) * time.Second)
		if w, _ := send(5); !strings.Contains(w.Body.String(), "RESULT_COMMITTED") {
			t.Fatalf("a new day: %d %s", w.Code, w.Body)
		}
	})
}

type counted struct {
	io.Reader
	n int
}

func (c *counted) Read(p []byte) (int, error) {
	n, err := c.Reader.Read(p)
	c.n += n
	return n, err
}

// Every protocol hears in its own way that it is too much, and when to come back.
func TestOverTheLimitInEveryProtocol(t *testing.T) {
	token, line := limited(t, "ada", forAPI, "calls=1/day")
	for name, opts := range map[string][]connect.ClientOption{"connect": nil, "grpc": {connect.WithGRPC()}, "grpc web": {connect.WithGRPCWeb()}} {
		sv := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: accept(t, line)})
		ask := func() error {
			req := connect.NewRequest(&pipberryv1.ListTopicsRequest{})
			req.Header().Set("Authorization", "Bearer "+token)
			_, err := sv.client(opts...).ListTopics(testCtx(t), req)
			return err
		}
		if err := ask(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		err := ask()
		ce := coded(err)
		if wait, _ := strconv.Atoi(ce.Meta().Get("Retry-After")); ce.Code() != connect.CodeResourceExhausted || wait < 1 || wait > 86400 || ce.Meta().Get(AgentHeader) != "agent-a" {
			t.Errorf("%s: %v with %v", name, err, ce.Meta())
		}
	}
}

// What went through stays counted when the file changes, for the tokens that
// stay in it, and new limits hold at once.
func TestLimitsChangeWhileTheAgentRuns(t *testing.T) {
	file := filepath.Join(t.TempDir(), "tokens")
	ada, line := limited(t, "ada", forAPI, "calls=3/day")
	bob, bobs := limited(t, "bob", forAPI)
	writeTokens(t, file, line)
	tokens, err := ReadTokens(file, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	tokens.users.every = 0
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: tokens})
	check := func(when, token string, want ...int) {
		t.Helper()
		for i, code := range want {
			if got, _, _ := post(t, sv.url, "ListTopics", `{}`, bearer(token)); got != code {
				t.Fatalf("%s, call %d: %d, want %d", when, i, got, code)
			}
		}
	}
	check("at first", ada, 200, 200)
	writeTokens(t, file, line, bobs)
	check("with another token in the file", ada, 200, 429)
	check("the other one", bob, 200, 200, 200, 200)
	writeTokens(t, file, strings.Replace(line, "calls=3/day", "calls=5/day", 1), bobs)
	check("with more to use", ada, 200, 200, 429)
	writeTokens(t, file, strings.Replace(line, "calls=3/day", "calls=none", 1))
	check("a file with a mistake", ada, 429)
	writeTokens(t, file, strings.Replace(line, " calls=3/day", "", 1))
	check("without a limit", ada, 200, 200)
}

func TestLimitsThatMakeNoSense(t *testing.T) {
	for _, limits := range []string{
		"topics=", "topics=*", "topics=a/b", "topics=a,,b", "topics=*.a", "topics=a**", "calls=5", "calls=5/m", "calls=0/s", "calls=-1/s", "calls=5/s,6/s", "calls=", "calls=1MiB/s",
		"write=/s", "write=1XiB/s", "write=0/day", "read=1MiB/s,", "speed=5/s", "topics", "=", "open=0", "open=-1", "open=5/s", "open=many", "calls=1/s calls=2/s", "calls=99999999999999999999/s",
	} {
		if _, g, err := NewToken("ada", forAPI, strings.Fields(limits)...); err == nil {
			t.Errorf("%q is fine: %s", limits, g)
		}
	}
	for _, limit := range []string{"topics=ada.*", "calls=5/s", "open=1"} {
		if _, _, err := NewToken("ada", []Scope{ScopeConsume, ScopeMetrics}, limit); err == nil {
			t.Errorf("%s holds for metrics", limit)
		}
	}
	_, g, err := NewToken("ada", forAPI, "read=4MiB/s", "calls=1000/day,20/s", "open=016", "topics=ada.*,shared", "write=1024KiB/s,1GiB/day")
	if want := " topics=ada.*,shared open=16 calls=20/s,1000/day write=1MiB/s,1GiB/day read=4MiB/s"; err != nil || !strings.HasSuffix(g.String(), want) {
		t.Errorf("%v %v, not %s", g, err, want)
	}
}

// Whoever passes a produce on also passes on that the owner has no room for
// it, which says that nothing was written.
func TestAnOwnersLimitIsPassedOn(t *testing.T) {
	s, dir := memory.New(memory.Config{}), t.TempDir()
	token, line := limited(t, "ada", []Scope{ScopeProduce}, "write=1000B/day")
	up := func(name, line string, most int) (*Agent, string) {
		file := filepath.Join(dir, name)
		writeTokens(t, file, line)
		tokens, err := ReadTokens(file, nil, slog.New(slog.DiscardHandler))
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
		srv.Config.Handler = NewHandler(a, HTTPConfig{Tokens: tokens, ForwardToOwner: true, MaxRequestBytes: most})
		srv.Start()
		t.Cleanup(srv.Close)
		return a, srv.URL
	}
	owner, _ := up("agent-b", line, 2<<10)
	mustCreate(t, owner, "orders", 1)
	a, url := up("agent-a", strings.Replace(line, " write=1000B/day", "", 1), 0)
	waitMembers(t, a, "agent-a", "agent-b")
	if code, out, _ := post(t, url, "Produce", produceBody(0, 600), bearer(token)); code != http.StatusOK || out["result"] != "RESULT_COMMITTED" {
		t.Fatalf("%d %v", code, out)
	}
	code, out, h := post(t, url, "Produce", produceBody(1, 600), bearer(token))
	if wait, _ := strconv.Atoi(h.Get("Retry-After")); code != http.StatusTooManyRequests || wait < 1 || !strings.Contains(fmt.Sprint(out["message"]), "ada may write 1000B/day and has 384B left where this takes 616B, come back in") {
		t.Fatalf("%d %v %v", code, out, h)
	}
	// The same code without a time to come back is not about limits.
	if code, out, h := post(t, url, "Produce", produceBody(1, 3000), bearer(token)); code != http.StatusOK || out["result"] != "RESULT_UNKNOWN_RESULT" {
		t.Fatalf("%d %v %v", code, out, h)
	}
}

// A caller that hangs up while it waits for its turn is not kept.
func TestWaitingForATurnEndsWithTheCaller(t *testing.T) {
	token, line := limited(t, "ada", forAPI, "calls=1/s")
	tokens := accept(t, line)
	synctest.Test(t, func(t *testing.T) {
		in, _ := startInside(t, io.Discard, tokens)
		in.call("ListTopics", token, `{}`)
		in.call("ListTopics", token, `{}`)
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, pipberryv1connect.LogServiceListTopicsProcedure, strings.NewReader(`{}`))
		r.Header = bearer(token)
		r.Header.Set("Content-Type", "application/json")
		began := time.Now()
		in.h.ServeHTTP(httptest.NewRecorder(), r)
		if took := time.Since(began); took != 300*time.Millisecond {
			t.Errorf("kept for %v", took)
		}
	})
}

// Many at once, for the race detector and the sum.
func TestOneAllowanceForAllConnections(t *testing.T) {
	token, line := limited(t, "ada", []Scope{ScopeProduce}, "write=100KiB/day")
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: accept(t, line)})
	mustCreate(t, sv.agent, "orders", 4)
	var all sync.WaitGroup
	for i := range 40 {
		all.Go(func() {
			for seq := range 10 {
				req := connect.NewRequest(&pipberryv1.ProduceRequest{Topic: "orders", Partition: uint32(i % 4), ProducerId: slices.Concat([]byte{1, 0x95}, make([]byte, 13), []byte{byte(i)}), Sequence: uint64(seq), Records: []*pipberryv1.Record{{Value: make([]byte, 1000)}}})
				req.Header().Set("Authorization", "Bearer "+token)
				if _, err := sv.client().Produce(testCtx(t), req); err != nil && connect.CodeOf(err) != connect.CodeResourceExhausted {
					t.Error(err)
				}
			}
		})
	}
	all.Wait()
	kept := 0
	for p := range uint32(4) {
		for _, r := range fetchAll(t, sv.agent, "orders", p) {
			kept += writer.RecordSize(&format.Record{Key: r.Key, Value: r.Value})
		}
	}
	if day := 100 << 10; kept > day || kept < day-1016 {
		t.Errorf("%d bytes were kept of a day's %d", kept, day)
	}
}
