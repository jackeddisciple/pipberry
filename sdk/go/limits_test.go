package pipberry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// held starts an agent with a topic, and gives a client that may do as much as
// it likes and the token of one that is held to limits.
func held(t testing.TB, limits ...string) (free *Client, url, token string) {
	t.Helper()
	scopes := []server.Scope{server.ScopeProduce, server.ScopeConsume, server.ScopeAdmin}
	all, every, err := server.NewToken("all", scopes)
	if err != nil {
		t.Fatal(err)
	}
	token, some, err := server.NewToken("ada", scopes, limits...)
	if err != nil {
		t.Fatal(err)
	}
	a := startLive(t, memory.New(memory.Config{}), "agent-a", server.HTTPConfig{Tokens: server.Accept(every, some)})
	free = dial(t, a.url, WithToken(all))
	createTopic(t, free, "orders", TopicSpec{Partitions: 2})
	return free, a.url, token
}

func readAll(t testing.TB, c *Client) (out []string) {
	t.Helper()
	r := c.Consumer("orders", 0, StopAtEnd(), Fresh())
	for r.Next(testCtx(t)) {
		out = append(out, string(r.Record().Value))
	}
	if r.Err() != nil {
		t.Fatal(r.Err())
	}
	return out
}

// occupy holds one call open for a while.
func occupy(t testing.TB, url, token string, long time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), long)
	t.Cleanup(cancel)
	c := dial(t, url, WithToken(token))
	go c.Consumer("orders", 1, MaxWait(long)).Next(ctx)
	time.Sleep(100 * time.Millisecond)
}

// Four times what a second allows arrives once, in order and in time, and the
// reader that is held to as much gets all of it.
func TestClientsKeepToTheLimitsOfTheirToken(t *testing.T) {
	t.Parallel()
	free, url, token := held(t, "write=20KiB/s", "read=20KiB/s", "calls=200/s")
	c := dial(t, url, WithToken(token))
	p := c.Producer("orders", ProducerOptions{MaxBatchBytes: 5 << 10})
	start := time.Now()
	var results []*Result
	var want []string
	for i := range 80 {
		want = append(want, fmt.Sprintf("%-1000d", i))
		results = append(results, p.SendTo(testCtx(t), 0, Record{Value: []byte(want[i])}))
	}
	for i, r := range results {
		if off, err := r.Wait(testCtx(t)); err != nil || off != uint64(i) {
			t.Fatalf("record %d: offset %d, %v", i, off, err)
		}
	}
	if took := time.Since(start); took < 1500*time.Millisecond {
		t.Errorf("80 KiB in %v with 20 KiB a second", took)
	}
	if got := readAll(t, free); strings.Join(got, "") != strings.Join(want, "") {
		t.Fatalf("the log holds %d records", len(got))
	}
	start = time.Now()
	if got := readAll(t, c); strings.Join(got, "") != strings.Join(want, "") {
		t.Fatalf("read %d records", len(got))
	}
	if took := time.Since(start); took < 1500*time.Millisecond {
		t.Errorf("read 80 KiB in %v with 20 KiB a second", took)
	}
}

// What would take too long to wait for is said at once. Nothing was written,
// so the producer goes on once there is room.
func TestAWaitThatIsTooLongIsAnError(t *testing.T) {
	t.Parallel()
	free, url, token := held(t, "write=50B/s", "read=1B/s")
	c := dial(t, url, WithToken(token))
	p := c.Producer("orders", ProducerOptions{RetryTimeout: 2 * time.Second})
	ctx := testCtx(t)
	send := func(value string) error {
		_, err := p.SendTo(ctx, 0, Record{Value: []byte(value)}).Wait(ctx)
		return err
	}
	if err := send(strings.Repeat("a", 234)); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := send("b")
	if took := time.Since(start); !errors.Is(err, ErrOverLimit) || errors.Is(err, ErrUnknownResult) || took > time.Second {
		t.Fatalf("after %v: %v", took, err)
	}
	if !strings.Contains(err.Error(), "ada may write 50B/s, come back in 3s") {
		t.Fatal(err)
	}
	time.Sleep(4 * time.Second)
	if err := send("c"); err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, free); len(got) != 2 || got[1] != "c" {
		t.Fatalf("the log holds %.9q", got)
	}

	long, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	slow := c.Consumer("orders", 0, FromOffset(0), StopAtEnd())
	if !slow.Next(long) || slow.Next(long) || !errors.Is(slow.Err(), ErrOverLimit) {
		t.Fatalf("at offset %d: %v", slow.Offset(), slow.Err())
	}
}

// The wait is over once it was waited for. What comes after it is retried as
// fast as ever.
func TestOnlyALimitIsWaitedFor(t *testing.T) {
	t.Parallel()
	f := newFront(t, newAgent(t).url, "agent-b")
	c := dial(t, f.url)
	createTopic(t, c, "orders", TopicSpec{Partitions: 1})
	f.setProduce(func(n int, _ *pipberryv1.ProduceRequest, forward func() (*pipberryv1.ProduceResponse, error)) (*pipberryv1.ProduceResponse, error) {
		switch n {
		case 0:
			later := connect.NewError(connect.CodeResourceExhausted, errors.New("over the limit"))
			later.Meta().Set("Retry-After", "1")
			return nil, later
		case 1, 2, 3:
			return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_UNAVAILABLE}, nil
		}
		return forward()
	})
	start := time.Now()
	if _, err := c.Producer("orders", ProducerOptions{}).SendTo(testCtx(t), 0, Record{Value: []byte("a")}).Wait(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < time.Second || took > 1800*time.Millisecond {
		t.Fatalf("it took %v", took)
	}
}

func TestOnlyWhatSaysWhenToComeBackIsALimit(t *testing.T) {
	for after, limit := range map[string]bool{"5": true, "": false, "0": false, "-1": false, "soon": false} {
		no := connect.NewError(connect.CodeResourceExhausted, errors.New("no"))
		no.Meta().Set("Retry-After", after)
		if err := adminError(no); errors.Is(err, ErrOverLimit) != limit {
			t.Errorf("%q: %v", after, err)
		}
	}
}

type counting struct{ n atomic.Int32 }

func (c *counting) RoundTrip(r *http.Request) (*http.Response, error) {
	c.n.Add(1)
	return http.DefaultTransport.RoundTrip(r)
}

// Closing while the agent has not taken a batch in leaves nothing in doubt.
func TestClosingWhileOverTheLimit(t *testing.T) {
	t.Parallel()
	free, url, token := held(t, "write=50B/s")
	p := dial(t, url, WithToken(token)).Producer("orders", ProducerOptions{RetryTimeout: time.Minute})
	if _, err := p.SendTo(testCtx(t), 0, Record{Value: make([]byte, 984)}).Wait(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	waits := p.SendTo(testCtx(t), 0, Record{Value: []byte("b")})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := p.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if _, err := waits.Wait(testCtx(t)); !errors.Is(err, ErrClosed) || errors.Is(err, ErrUnknownResult) {
		t.Fatal(err)
	}
	if got := readAll(t, free); len(got) != 1 {
		t.Fatalf("the log holds %d records", len(got))
	}
}

// With its one call held open for a while the token is good for others only
// after that. Those that have the time wait.
func TestCallsWaitForTheirTurn(t *testing.T) {
	t.Parallel()
	free, url, token := held(t, "open=1")
	occupy(t, url, token, 2*time.Second)
	sent := &counting{}
	c := dial(t, url, WithToken(token), WithHTTPClient(&http.Client{Transport: sent}))
	if id := c.eps[0].agentID(); id != "agent-a" {
		t.Fatalf("dialed %q", id)
	}
	commit := func(ctx context.Context) error {
		_, err := c.CommitOffset(ctx, OffsetCommit{Group: "billing", Topic: "orders", Member: "m1", On: on(0)})
		return err
	}
	for name, call := range map[string]func(context.Context) error{
		"topics": func(ctx context.Context) error { _, err := c.ListTopics(ctx); return err },
		"commit": commit,
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		start := time.Now()
		if err := call(ctx); !errors.Is(err, ErrOverLimit) || errors.Is(err, ErrUnknownResult) || time.Since(start) > 400*time.Millisecond {
			t.Errorf("%s after %v: %v", name, time.Since(start), err)
		}
		cancel()
	}
	sent.n.Store(0)
	if err := commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if n := sent.n.Load(); n > 4 {
		t.Errorf("asked %d times within two seconds", n)
	}
	if at, ok, err := free.FetchOffset(testCtx(t), "billing", "orders", 0); err != nil || !ok || at.Generation != 1 {
		t.Fatalf("%+v %v %v", at, ok, err)
	}
}
