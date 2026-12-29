package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// disk is a store for each prefix, and stays when a playground is gone.
type disk struct {
	mu     sync.Mutex
	stores map[string]*memory.Store
	broken bool
}

func (d *disk) below(prefix string) store.Store {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stores == nil {
		d.stores = map[string]*memory.Store{}
	}
	if d.stores[prefix] == nil {
		s := memory.New(memory.Config{})
		s.SetHook(func(memory.Call) memory.Fault {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.broken {
				return memory.Fault{Reject: store.Transient}
			}
			return memory.Fault{}
		})
		d.stores[prefix] = s
	}
	return d.stores[prefix]
}

func (d *disk) breaks(broken bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.broken = broken
}

func (d *disk) prefixes() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []string
	for p := range d.stores {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

// open runs a playground until the test is over or stop is called.
func open(t *testing.T, on *disk, change func(*settings)) (p *playground, stop func()) {
	t.Helper()
	s := defaults()
	if change != nil {
		change(&s)
	}
	p = newPlayground(s, on.below, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); p.run(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return p, stop
}

func ask(p *playground, method, path string, change func(*http.Request)) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader("{}"))
	r.Header.Set("Content-Type", "application/json")
	if change != nil {
		change(r)
	}
	w := httptest.NewRecorder()
	p.handler().ServeHTTP(w, r)
	return w
}

func answer[T any](t *testing.T, w *httptest.ResponseRecorder, code int) (out T) {
	t.Helper()
	if w.Code != code {
		t.Fatalf("%d %s, want %d", w.Code, w.Body, code)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("%v: %s", err, w.Body)
	}
	return out
}

func topicsOf(p *playground, token string) *httptest.ResponseRecorder {
	return ask(p, http.MethodPost, "/pipberry.v1.LogService/ListTopics", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) })
}

// eventually is for what a playground does by itself after it was started.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 2000 {
		if ok() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("never: %s", what)
}

func up(t *testing.T, p *playground) *httptest.Server {
	t.Helper()
	eventually(t, "open", func() bool { return ask(p, http.MethodGet, "/status", nil).Code == http.StatusOK })
	srv := httptest.NewUnstartedServer(p.handler())
	srv.Config.Protocols = new(http.Protocols)
	srv.Config.Protocols.SetHTTP1(true)
	srv.Config.Protocols.SetUnencryptedHTTP2(true)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

func visit(t *testing.T, url string) (*pipberry.Client, issued) {
	t.Helper()
	res, err := http.Post(url+"/token", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var got issued
	if err := json.NewDecoder(res.Body).Decode(&got); err != nil || res.StatusCode != http.StatusCreated {
		t.Fatalf("%s: %v", res.Status, err)
	}
	c, err := pipberry.Dial(t.Context(), url, pipberry.WithToken(got.Token))
	if err != nil {
		t.Fatal(err)
	}
	return c, got
}

// What a stranger does: ask for a token, write, and read it back.
func TestAStrangerWritesAndReads(t *testing.T) {
	p, _ := open(t, &disk{}, nil)
	srv := up(t, p)
	c, mine := visit(t, srv.URL)
	if !strings.HasPrefix(mine.Topic, "guest-") || !strings.HasSuffix(mine.Topic, ".orders") || !mine.Until.Equal(time.Now().UTC().Truncate(24*time.Hour).Add(24*time.Hour)) {
		t.Fatalf("%+v", mine)
	}
	ctx := t.Context()
	producer := c.Producer(mine.Topic, pipberry.ProducerOptions{})
	for i := range 30 {
		producer.Send(ctx, pipberry.Record{Key: fmt.Append(nil, i), Value: fmt.Appendf(nil, "order %d", i)})
	}
	if err := producer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	topic, err := c.DescribeTopic(ctx, mine.Topic)
	if err != nil {
		t.Fatal(err)
	}
	if topic.Partitions != 3 || topic.CGSize != 3 || topic.RetentionMs != (24*time.Hour).Milliseconds() {
		t.Errorf("%+v", topic)
	}
	read := 0
	for part := range topic.Partitions {
		from := c.Consumer(mine.Topic, part, pipberry.StopAtEnd(), pipberry.Fresh())
		for from.Next(ctx) {
			read++
		}
		if from.Err() != nil {
			t.Fatal(from.Err())
		}
	}
	if read != 30 {
		t.Fatalf("read %d of 30", read)
	}
}

func TestNobodyGetsAtAnothersTopic(t *testing.T) {
	p, _ := open(t, &disk{}, nil)
	srv := up(t, p)
	ada, adas := visit(t, srv.URL)
	bob, bobs := visit(t, srv.URL)
	ctx := t.Context()
	if adas.Topic == bobs.Topic || adas.Token == bobs.Token {
		t.Fatal("two visitors are one")
	}
	if _, err := bob.Producer(bobs.Topic, pipberry.ProducerOptions{}).SendTo(ctx, 0, pipberry.Record{Value: []byte("private")}).Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if all, err := ada.ListTopics(ctx); err != nil || len(all) != 1 || all[0].Name != adas.Topic {
		t.Errorf("ada sees %+v %v", all, err)
	}
	spy := ada.Consumer(bobs.Topic, 0, pipberry.StopAtEnd())
	if spy.Next(ctx) || connect.CodeOf(spy.Err()) != connect.CodePermissionDenied {
		t.Errorf("ada reads: %v", spy.Err())
	}
	if _, err := ada.Producer(bobs.Topic, pipberry.ProducerOptions{}).SendTo(ctx, 0, pipberry.Record{Value: []byte("x")}).Wait(ctx); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("ada writes: %v", err)
	}
	for _, name := range []string{adas.Topic + "2", "orders"} {
		if _, _, err := ada.CreateTopic(ctx, name, pipberry.TopicSpec{Partitions: 100}); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("ada makes topic %s: %v", name, err)
		}
	}
	if res, err := http.Get(srv.URL + "/metrics"); err != nil || res.StatusCode != http.StatusUnauthorized {
		t.Errorf("metrics: %v %v", res, err)
	}
}

// Asking for another token is no way to a second helping of the first.
func TestAnotherTokenChangesNothingForTheFirst(t *testing.T) {
	p, _ := open(t, &disk{}, func(s *settings) { s.Limits = []string{"calls=3/day"} })
	up(t, p)
	first := answer[issued](t, ask(p, http.MethodPost, "/token", nil), http.StatusCreated)
	for range 3 {
		if w := topicsOf(p, first.Token); w.Code != http.StatusOK {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
	}
	second := answer[issued](t, ask(p, http.MethodPost, "/token", nil), http.StatusCreated)
	if a, b := topicsOf(p, first.Token), topicsOf(p, second.Token); a.Code != http.StatusTooManyRequests || b.Code != http.StatusOK {
		t.Errorf("the first %d, the second %d", a.Code, b.Code)
	}
}

func TestTokensRunOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(6 * time.Hour)
		p, stop := open(t, &disk{}, func(s *settings) { s.Tokens, s.PerAddress, s.AddressHeader = 5, 2, "CF-Connecting-IP" })
		defer stop()
		synctest.Wait()
		get := func(from string) *httptest.ResponseRecorder {
			return ask(p, http.MethodPost, "/token", func(r *http.Request) { r.Header.Set("CF-Connecting-IP", from) })
		}
		none := func(w *httptest.ResponseRecorder, why string) {
			t.Helper()
			if wait, _ := strconv.Atoi(w.Header().Get("Retry-After")); w.Code != http.StatusTooManyRequests || wait < 17*3600 || wait > 18*3600 || !strings.Contains(w.Body.String(), why) {
				t.Errorf("%d %v %s", w.Code, w.Header(), w.Body)
			}
		}
		for _, from := range []string{"203.0.113.1", "203.0.113.1", "2001:db8:1:2::1", "2001:db8:1:2:ffff::9"} {
			answer[issued](t, get(from), http.StatusCreated)
		}
		none(get("203.0.113.1"), "2 tokens")
		none(get("2001:db8:1:2::77"), "2 tokens")
		if got := answer[status](t, ask(p, http.MethodGet, "/status", nil), http.StatusOK); got.Tokens != 4 || got.Left != 1 {
			t.Errorf("%+v", got)
		}
		answer[issued](t, get("2001:db8:1:3::1"), http.StatusCreated)
		none(get("198.51.100.7"), "5 tokens")

		time.Sleep(18*time.Hour + 2*look)
		answer[issued](t, get("203.0.113.1"), http.StatusCreated)
		if got := answer[status](t, ask(p, http.MethodGet, "/status", nil), http.StatusOK); got.Tokens != 1 || got.Left != 4 {
			t.Errorf("the next day: %+v", got)
		}
	})
}

// At midnight UTC nothing is left of the day: not the tokens, not the topics,
// and nobody writes below its prefix any more.
func TestMidnight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		on := &disk{}
		p, stop := open(t, on, nil)
		defer stop()
		synctest.Wait()
		mine := answer[issued](t, ask(p, http.MethodPost, "/token", nil), http.StatusCreated)
		if w := topicsOf(p, mine.Token); !strings.Contains(w.Body.String(), mine.Topic) {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
		if want := time.Date(2000, 1, 2, 0, 0, 0, 0, time.UTC); !mine.Until.Equal(want) {
			t.Fatalf("until %v", mine.Until)
		}
		time.Sleep(time.Until(mine.Until) - time.Millisecond)
		if w := topicsOf(p, mine.Token); w.Code != http.StatusOK {
			t.Fatalf("a moment before: %d %s", w.Code, w.Body)
		}
		time.Sleep(time.Millisecond)
		if w := topicsOf(p, mine.Token); w.Code == http.StatusOK {
			t.Fatal("yesterday goes on")
		}
		time.Sleep(10 * time.Second)
		if w := topicsOf(p, mine.Token); w.Code != http.StatusUnauthorized {
			t.Fatalf("a token of yesterday: %d %s", w.Code, w.Body)
		}
		before := on.stores["2000-01-01"].Len()
		next := answer[issued](t, ask(p, http.MethodPost, "/token", nil), http.StatusCreated)
		if w := topicsOf(p, next.Token); !strings.Contains(w.Body.String(), next.Topic) || strings.Contains(w.Body.String(), mine.Topic) {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
		time.Sleep(time.Hour)
		if after := on.stores["2000-01-01"].Len(); after != before {
			t.Errorf("%d objects became %d after the day was over", before, after)
		}
		if got := on.prefixes(); !slices.Equal(got, []string{"2000-01-01", "2000-01-02", "tokens/2000-01-01", "tokens/2000-01-02"}) {
			t.Errorf("%q", got)
		}
	})
}

// A playground that comes back the same day knows its visitors.
func TestARestartKeepsTheDay(t *testing.T) {
	on := &disk{}
	p, stop := open(t, on, func(s *settings) { s.Tokens = 2 })
	srv := up(t, p)
	c, mine := visit(t, srv.URL)
	if _, err := c.Producer(mine.Topic, pipberry.ProducerOptions{}).SendTo(t.Context(), 1, pipberry.Record{Value: []byte("kept")}).Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	stop()
	if w := ask(p, http.MethodGet, "/status", nil); w.Code != http.StatusServiceUnavailable {
		t.Errorf("after it stopped: %d", w.Code)
	}

	p, _ = open(t, on, func(s *settings) { s.Tokens = 2 })
	srv = up(t, p)
	if got := answer[status](t, ask(p, http.MethodGet, "/status", nil), http.StatusOK); got.Tokens != 1 || got.Left != 1 {
		t.Errorf("%+v", got)
	}
	again, err := pipberry.Dial(t.Context(), srv.URL, pipberry.WithToken(mine.Token))
	if err != nil {
		t.Fatal(err)
	}
	from := again.Consumer(mine.Topic, 1, pipberry.StopAtEnd(), pipberry.Fresh())
	if !from.Next(t.Context()) || string(from.Record().Value) != "kept" {
		t.Fatalf("%v", from.Err())
	}
}

func TestAStoreThatIsNotThere(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		on := &disk{}
		on.breaks(true)
		p, stop := open(t, on, func(s *settings) { s.PerAddress = 2 })
		defer stop()
		time.Sleep(time.Minute)
		for _, path := range []string{"/status", "/token", "/pipberry.v1.LogService/ListTopics"} {
			method := http.MethodPost
			if path == "/status" {
				method = http.MethodGet
			}
			if w := ask(p, method, path, nil); w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
				t.Errorf("%s: %d %v", path, w.Code, w.Header())
			}
		}
		on.breaks(false)
		time.Sleep(time.Minute)
		answer[issued](t, ask(p, http.MethodPost, "/token", nil), http.StatusCreated)

		// A token nobody can write down is not handed out, and costs nobody anything.
		on.breaks(true)
		if w := ask(p, http.MethodPost, "/token", nil); w.Code != http.StatusServiceUnavailable {
			t.Errorf("%d %s", w.Code, w.Body)
		}
		on.breaks(false)
		if got := answer[status](t, ask(p, http.MethodGet, "/status", nil), http.StatusOK); got.Tokens != 1 {
			t.Errorf("%+v", got)
		}
		answer[issued](t, ask(p, http.MethodPost, "/token", nil), http.StatusCreated)
	})
}

// A full batch of an SDK fits, as JSON too. What is larger than anything they
// send does not.
func TestHowMuchFitsIntoARequest(t *testing.T) {
	p, _ := open(t, &disk{}, func(s *settings) { s.Limits = nil })
	srv := up(t, p)
	c, mine := visit(t, srv.URL)
	producer := c.Producer(mine.Topic, pipberry.ProducerOptions{})
	for range 11 {
		producer.SendTo(t.Context(), 0, pipberry.Record{Value: make([]byte, 95<<10)})
	}
	if err := producer.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	for size, code := range map[int]int{1 << 20: http.StatusOK, 2 << 20: http.StatusTooManyRequests} {
		body, _ := json.Marshal(map[string]any{"topic": mine.Topic, "partition": 1, "producerId": make([]byte, 16), "records": []any{map[string]any{"value": make([]byte, size)}}})
		w := ask(p, http.MethodPost, "/pipberry.v1.LogService/Produce", func(r *http.Request) {
			r.Header.Set("Authorization", "Bearer "+mine.Token)
			r.Body = io.NopCloser(bytes.NewReader(body))
		})
		if w.Code != code || code != http.StatusOK && !strings.Contains(w.Body.String(), "larger than") {
			t.Errorf("%d bytes: %d %s", size, w.Code, w.Body)
		}
	}
}

func TestWhoAsks(t *testing.T) {
	for _, c := range []struct{ header, sent, remote, want string }{
		{"", "", "198.51.100.7:4711", "198.51.100.7"},
		{"", "203.0.113.1", "198.51.100.7:4711", "198.51.100.7"},
		{"CF-Connecting-IP", "203.0.113.1", "172.18.0.4:4711", "203.0.113.1"},
		{"CF-Connecting-IP", "", "172.18.0.4:4711", "172.18.0.4"},
		{"CF-Connecting-IP", "nonsense", "172.18.0.4:4711", "172.18.0.4"},
		{"CF-Connecting-IP", "::ffff:203.0.113.1", "172.18.0.4:4711", "203.0.113.1"},
		{"CF-Connecting-IP", "2001:db8:1:2:3:4:5:6", "172.18.0.4:4711", "2001:db8:1:2::/64"},
		{"", "", "[2001:db8:1:2:3:4:5:6]:4711", "2001:db8:1:2::/64"},
	} {
		r := httptest.NewRequest(http.MethodPost, "/token", nil)
		r.RemoteAddr = c.remote
		r.Header.Set("CF-Connecting-IP", c.sent)
		if got := asker(r, c.header); got != c.want {
			t.Errorf("%+v is %s", c, got)
		}
	}
}

// Nothing but a MinIO next to the playground will do. Everybody else may send a
// bill.
func TestOnlyAStoreOfItsOwn(t *testing.T) {
	for endpoint, fine := range map[string]bool{
		"http://minio:9000": true, "http://127.0.0.1:19000": true, "http://localhost:9000": true, "http://[::1]:9000": true,
		"https://minio":                        true,
		"http://min io:9000":                   false,
		"":                                     false,
		"minio:9000":                           false,
		"https://s3.amazonaws.com":             false,
		"https://abc.r2.cloudflarestorage.com": false,
		"http://203.0.113.9:9000":              false,
		"https://minio.example.com":            false,
		"http://minio.example.com:9000":        false,
		"http://minio@s3.eu-central-1.amazonaws.com/x": false,
		"http://2130706433:9000":                       false,
	} {
		if got := ownStore(endpoint); got != fine {
			t.Errorf("%q: %v", endpoint, got)
		}
	}
}

func TestItDoesNotStartWith(t *testing.T) {
	for _, args := range [][]string{
		{"--store", "https://s3.eu-central-1.amazonaws.com"},
		{"--store", "https://0123.r2.cloudflarestorage.com"},
		{"--limits", "write=lots"},
		{"--limits", "topics=orders"},
		{"--listen", "nowhere"},
	} {
		if err := run(t.Context(), args, func(string) string { return "" }); err == nil {
			t.Errorf("%q runs", args)
		}
	}
}

func TestThePage(t *testing.T) {
	p, _ := open(t, &disk{}, nil)
	up(t, p)
	w := ask(p, http.MethodGet, "/", nil)
	if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/html") || !strings.Contains(w.Header().Get("Content-Security-Policy"), "default-src 'none'") {
		t.Fatalf("%d %v", w.Code, w.Header())
	}
	if w := ask(p, http.MethodGet, "/nothing", nil); w.Code != http.StatusNotFound {
		t.Errorf("%d", w.Code)
	}
	for path, method := range map[string]string{"/status": http.MethodGet, "/token": http.MethodPost} {
		if w := ask(p, method, path, nil); w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("%s may be kept by whoever passes it on: %v", path, w.Header())
		}
	}
	// Any page may ask how it is and for a token.
	for _, path := range []string{"/status", "/token"} {
		w := ask(p, http.MethodOptions, path, func(r *http.Request) {
			r.Header.Set("Origin", "https://pages.example")
			r.Header.Set("Access-Control-Request-Method", http.MethodPost)
		})
		if got := w.Header().Get("Access-Control-Allow-Origin"); got != "https://pages.example" {
			t.Errorf("%s: %q", path, got)
		}
	}
}

// Visitors at the same time get tokens of their own, and no more than there are.
func TestAllAtOnce(t *testing.T) {
	p, _ := open(t, &disk{}, func(s *settings) { s.Tokens, s.PerAddress = 20, 100 })
	up(t, p)
	var mu sync.Mutex
	topics := map[string]bool{}
	var all sync.WaitGroup
	for range 40 {
		all.Go(func() {
			w := ask(p, http.MethodPost, "/token", nil)
			var got issued
			if w.Code == http.StatusCreated && json.Unmarshal(w.Body.Bytes(), &got) == nil {
				mu.Lock()
				defer mu.Unlock()
				topics[got.Topic] = true
			}
		})
	}
	all.Wait()
	if got := answer[status](t, ask(p, http.MethodGet, "/status", nil), http.StatusOK); len(topics) != 20 || got.Tokens != 20 || got.Left != 0 {
		t.Errorf("%d topics, %+v", len(topics), got)
	}
}
