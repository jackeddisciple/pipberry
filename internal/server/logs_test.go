package server

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// logbook keeps what was logged.
type logbook struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logbook) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logbook) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func (l *logbook) lines(t *testing.T, msg string) (out []map[string]any) {
	t.Helper()
	for line := range strings.Lines(l.String()) {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		if m["msg"] == msg {
			out = append(out, m)
		}
	}
	return out
}

// logged starts an agent that logs down to level, with its requests.
func logged(t *testing.T, s store.Store, level slog.Level, tune func(*AgentConfig)) (*Agent, *logbook) {
	t.Helper()
	book := &logbook{}
	log := NewLogger(book, LogJSON, level)
	return startTuned(t, store.Counted(s, &store.Tally{See: LogRequests(log)}), func(c *AgentConfig) {
		c.Logger = log
		tune(c)
	}), book
}

var attemptIn = regexp.MustCompile(`\(attempt ([0-9A-Z]{26})\)$`)

func TestAnAttemptIDLeadsFromAnErrorToTheRequestsBehindIt(t *testing.T) {
	bucket := memory.New(memory.Config{})
	a, book := logged(t, bucket, slog.LevelDebug, func(c *AgentConfig) {
		c.Writer.CommitDeadline, c.Writer.RecheckBase, c.Writer.RecheckMax = 200*time.Millisecond, 10*time.Millisecond, 40*time.Millisecond
	})
	mustCreate(t, a, "orders", 1)
	const logs = "cg/orders.g0/log/"
	bucket.Inject(
		memory.Rule{Op: store.OpPut, Prefix: logs, Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}},
		memory.Rule{Prefix: logs, Fault: memory.Fault{Reject: store.Transient}},
	)
	res := mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("r", 1)}, core.UnknownResult)
	bucket.ClearFaults()
	m := attemptIn.FindStringSubmatch(res.Reason)
	if m == nil {
		t.Fatalf("the client is told %q, without an attempt", res.Reason)
	}
	id, segment, ops := m[1], "", map[string]int{}
	eventually(t, "the attempt is decided", func() bool {
		var outcomes []any
		for _, l := range book.lines(t, "commit") {
			if l["attempt"] == id {
				outcomes = append(outcomes, l["outcome"])
				segment = l["segment"].(string)
				if l["cg"] != "orders.g0" || l["gen"] != 2.0 || l["epoch"] != 1.0 || l["agent"] != "agent-a" {
					t.Fatalf("%v", l)
				}
			}
		}
		return len(outcomes) == 2 && outcomes[0] == "uncertain" && outcomes[1] == "readback_ours"
	})
	stored := false
	for _, l := range book.lines(t, "store request") {
		if l["attempt"] == id {
			ops[l["op"].(string)+" "+l["outcome"].(string)]++
			if l["key"] != format.LogKey("orders.g0", 2) {
				t.Errorf("a request of the attempt for %v", l["key"])
			}
		}
		stored = stored || l["key"] == segment && l["op"] == "put" && l["outcome"] == "ok"
	}
	if ops["put ambiguous"] != 1 || ops["put transient"]+ops["get transient"] == 0 || !stored {
		t.Errorf("requests of the attempt: %v, and its segment %q stored: %t", ops, segment, stored)
	}
}

// At the level agents run at, appends that go well say nothing.
func TestAHealthyAgentIsQuiet(t *testing.T) {
	a, book := logged(t, memory.New(memory.Config{}), slog.LevelInfo, func(*AgentConfig) {})
	mustCreate(t, a, "orders", 1)
	eventually(t, "the group is open", func() bool {
		states := book.lines(t, "group state")
		return len(states) > 0 && states[len(states)-1]["state"] == "serving"
	})
	before := book.String()
	for seq := range uint64(20) {
		mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("r", 1)}, core.Committed)
	}
	if more := strings.TrimPrefix(book.String(), before); more != "" {
		t.Fatalf("20 appends logged\n%s", more)
	}
}

func TestLogsNeverHoldRecords(t *testing.T) {
	secrets := []string{"key-of-a-customer", "value-nobody-may-read", "header-to-keep-quiet"}
	rec := []format.Record{{Key: []byte(secrets[0]), Value: []byte(secrets[1]), Headers: []format.RecordHeader{{Key: secrets[2], Value: []byte(secrets[1])}}}}
	for _, inline := range []int{0, 4 << 10} {
		bucket := memory.New(memory.Config{})
		a, book := logged(t, bucket, slog.LevelDebug, func(c *AgentConfig) {
			c.Writer.InlineBytes, c.Writer.CommitDeadline = inline, 100*time.Millisecond
		})
		mustCreate(t, a, "orders", 2)
		send := func(p uint32, seq uint64, want core.Code) {
			t.Helper()
			mustProduce(t, a, writer.Produce{Topic: "orders", Partition: p, Producer: producerA, Seq: seq, Records: rec}, want)
		}
		send(0, 0, core.Committed)
		// One group cannot tell how its commit went, the other is refused.
		bucket.Inject(
			memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/log/", Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}},
			memory.Rule{Prefix: "cg/orders.g0/log/", Fault: memory.Fault{Reject: store.Transient}},
			memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g1/log/", Fault: memory.Fault{Reject: store.Fatal}},
		)
		send(0, 1, core.UnknownResult)
		send(1, 0, core.Unavailable)
		eventually(t, "both alerts", func() bool { return len(book.lines(t, "alert")) == 2 })
		bucket.ClearFaults()
		out := book.String()
		for _, s := range secrets {
			if strings.Contains(out, s) || strings.Contains(out, hex.EncodeToString([]byte(s))) {
				t.Errorf("inline %d: the log has %q", inline, s)
			}
		}
		blocks := 0
		for gen := uint64(1); gen < 4; gen++ {
			r := bucket.Get(testCtx(t), store.GetRequest{Key: format.LogKey("orders.g0", gen)})
			if r.Outcome != store.OK {
				continue
			}
			c, err := format.DecodeCommit(r.Body)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range c.Entries {
				for _, b := range e.Blocks {
					if b.IsInline() {
						blocks++
						if strings.Contains(out, base64.StdEncoding.EncodeToString(b.Data)[:24]) {
							t.Errorf("the log has the block of %s record %d", c.CG, gen)
						}
					}
				}
			}
		}
		if (blocks > 0) != (inline > 0) {
			t.Fatalf("%d inline blocks with a threshold of %d", blocks, inline)
		}
	}
}

// What an alert is about helps only as far as it can be shown.
func TestAlertsShowTheirEvidenceWithoutTheRecords(t *testing.T) {
	block := format.Block{Topic: "orders", Producer: producerA, Records: recs("secret", 1)}
	raw, index, err := format.EncodeSegment(format.SegmentHeader{WriterEpoch: 1, CreatedMs: 1, WriterAgent: "a", Intents: []format.Intent{{CG: "orders.g0", Gen: 2}}}, []format.Block{block})
	if err != nil {
		t.Fatal(err)
	}
	data := raw[index[0].Offset : index[0].Offset+uint64(index[0].Length)]
	commit, err := format.EncodeCommit(&format.Commit{
		Format: 2, Cluster: "c1", CG: "orders.g0", Gen: 2, Kind: format.KindAppend, Epoch: 1, CreatedMs: 1,
		Writer: format.Writer{Agent: "a", Attempt: format.NewULID(1, [10]byte{1})}, Prev: &format.PrevLink{Gen: 1},
		Entries: []format.Entry{{Topic: "orders", Blocks: []format.BlockRef{{Data: data, SHA256: index[0].SHA256, Records: 1, Producer: format.ProducerSeq{ID: producerA}}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	book := &logbook{}
	logAlert(NewLogger(book, LogJSON, slog.LevelInfo), "writer/orders.g0", core.Alert{Code: core.AlertImpossible, Reason: "why", Objects: []core.Object{
		{Key: format.LogKey("orders.g0", 2), Body: commit}, {Key: writer.StateObject, Body: []byte(`{"cg":"orders.g0","head":7}`)},
		{Key: format.LogKey("orders.g0", 3), Body: commit[:len(commit)-9]}, {Key: "seg/x", Body: raw},
		{Key: writer.AttemptObject, Body: bytes.Replace(commit, []byte(`"gen":2`), []byte(`"gen":0`), 1)},
	}})
	line := book.lines(t, "alert")[0]
	object := func(i string) map[string]any { return line["object"+i].(map[string]any) }
	shown, _ := object("0")["body"].(string)
	if !strings.Contains(shown, `"gen":2`) || !strings.Contains(shown, `"inline":`) || strings.Contains(shown, `"data"`) {
		t.Errorf("a record is shown as %q", shown)
	}
	if object("1")["body"] != `{"cg":"orders.g0","head":7}` {
		t.Errorf("the state is shown as %v", object("1"))
	}
	for i, want := range map[string]int{"2": len(commit) - 9, "3": len(raw)} {
		if o := object(i); o["body"] != nil || o["bytes"] != float64(want) || len(o["sha256"].(string)) != 64 {
			t.Errorf("something unreadable is shown as %v", o)
		}
	}
	if head, _ := object("4")["body"].(string); !strings.Contains(head, `"gen":0`) || !strings.Contains(head, `"cg":"orders.g0"`) || strings.Contains(head, "entries") {
		t.Errorf("of a record that breaks a rule %q is shown", head)
	}
	if out := book.String(); strings.Contains(out, base64.StdEncoding.EncodeToString(data)[:24]) || strings.Contains(out, "secret") {
		t.Errorf("the alert has the record\n%s", out)
	}
}

func TestRequestsAreLoggedByHowTheyWent(t *testing.T) {
	book := &logbook{}
	see := LogRequests(NewLogger(book, LogText, slog.LevelInfo))
	for _, o := range []store.Outcome{store.OK, store.NotFound, store.PreconditionFailed} {
		see(store.Exchange{Op: store.OpPut, Key: "k", Outcome: o})
	}
	if out := book.String(); out != "" {
		t.Errorf("what is part of the protocol was logged: %s", out)
	}
	see(store.Exchange{Op: store.OpPut, Key: "k", Outcome: store.Throttled, Status: 429, Took: 1500 * time.Microsecond, ID: "R1", Attempt: "A1"})
	if out := book.String(); !strings.Contains(out, `level=WARN msg="store request" op=put key=k outcome=throttled status=429 ms=1.5 attempt=A1 request_id=R1`) {
		t.Errorf("%s", out)
	}
	see(store.Exchange{Key: "k", Outcome: store.Ambiguous, Attempt: "A2", Err: errors.New("no file")})
	if out := book.String(); !strings.Contains(out, `level=WARN msg="store credentials" key=k attempt=A2 err="no file"`) {
		t.Errorf("a request that could not be signed: %s", out)
	}
}
