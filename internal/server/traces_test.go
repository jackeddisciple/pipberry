package server

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func traced(t *testing.T, s store.Store, ratio float64, tune func(*AgentConfig)) (*Agent, *tracetest.SpanRecorder) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	return startTuned(t, s, func(c *AgentConfig) {
		c.Traces = sdk.NewTracerProvider(sdk.WithSpanProcessor(rec), sdk.WithSampler(SampleOdd(ratio)))
		tune(c)
	}), rec
}

func attrsOf(s sdk.ReadOnlySpan) map[string]any {
	out := map[string]any{}
	for _, kv := range s.Attributes() {
		out[string(kv.Key)] = kv.Value.AsInterface()
	}
	return out
}

// spansOf are the spans of the n-th append and its stages by name.
func spansOf(t *testing.T, rec *tracetest.SpanRecorder, n int) map[string]sdk.ReadOnlySpan {
	t.Helper()
	var roots []sdk.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == "append" {
			roots = append(roots, s)
		}
	}
	if len(roots) <= n {
		t.Fatalf("%d appends traced, want more than %d", len(roots), n)
	}
	out := map[string]sdk.ReadOnlySpan{"append": roots[n]}
	for _, s := range rec.Ended() {
		if s.Parent().SpanID() == roots[n].SpanContext().SpanID() {
			out[s.Name()] = s
		}
	}
	return out
}

func TestAnAppendIsTracedStageByStage(t *testing.T) {
	bucket := memory.New(memory.Config{})
	a, rec := traced(t, bucket, 1, func(c *AgentConfig) { c.Writer.MaxBatchDelay = 20 * time.Millisecond })
	mustCreate(t, a, "orders", 1)
	res := mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("r", 3)}, core.Committed)
	bucket.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/log/", Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}})
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: 1, Records: recs("r", 1)}, core.Committed)

	for n, stages := range [][]string{{"batch", "segment upload", "commit create"}, {"batch", "segment upload", "commit create", "read back"}} {
		spans := spansOf(t, rec, n)
		root := spans["append"]
		if len(spans) != len(stages)+1 || root.SpanKind() != trace.SpanKindServer || root.Status().Code == codes.Error {
			t.Fatalf("append %d is traced as %v", n, spans)
		}
		end := root.StartTime()
		for i, name := range stages {
			s := spans[name]
			if s == nil {
				t.Fatalf("append %d has no %s", n, name)
			}
			if s.StartTime().Before(end) || i > 0 && !s.StartTime().Equal(end) || s.EndTime().Before(s.StartTime()) || s.EndTime().After(root.EndTime()) {
				t.Errorf("%s from %v to %v, after %v and within %v to %v", name, s.StartTime(), s.EndTime(), end, root.StartTime(), root.EndTime())
			}
			end = s.EndTime()
			got := attrsOf(s)
			for _, key := range []string{"pipberry.cg", "pipberry.generation", "pipberry.epoch", "pipberry.attempt"} {
				if got[key] == nil || got[key] != attrsOf(root)[key] {
					t.Errorf("%s has %s %v, and the append %v", name, key, got[key], attrsOf(root)[key])
				}
			}
		}
	}
	batch := spansOf(t, rec, 0)["batch"]
	if took := batch.EndTime().Sub(batch.StartTime()); took < 15*time.Millisecond {
		t.Errorf("a batch that was held for 20ms took %v", took)
	}
	got := attrsOf(spansOf(t, rec, 0)["append"])
	for key, want := range map[string]any{
		"pipberry.cg": "orders.g0", "pipberry.generation": int64(2), "pipberry.epoch": int64(1), "pipberry.attempt": res.Attempt.ID, "pipberry.outcome": "committed",
		"pipberry.topic": "orders", "pipberry.partition": int64(0), "pipberry.records": int64(3), "pipberry.result": "COMMITTED",
	} {
		if got[key] != want {
			t.Errorf("%s is %v, want %v", key, got[key], want)
		}
	}
	if s := attrsOf(spansOf(t, rec, 0)["segment upload"])["pipberry.segment"]; s != res.Attempt.Segment {
		t.Errorf("segment %v, want %v", s, res.Attempt.Segment)
	}
	if o := attrsOf(spansOf(t, rec, 1)["append"])["pipberry.outcome"]; o != "readback_ours" {
		t.Errorf("the outcome of a lost answer is %v", o)
	}
}

// Trouble is always traced. The rest is by share, or because whoever asked
// traces it.
func TestWhatIsTraced(t *testing.T) {
	bucket := memory.New(memory.Config{})
	a, rec := traced(t, bucket, 0, func(c *AgentConfig) { c.Writer.InlineBytes = 4 << 10 })
	mustCreate(t, a, "orders", 1)
	srv := httptest.NewServer(NewHandler(a, HTTPConfig{}))
	defer srv.Close()
	seq := uint64(0)
	produce := func(parent string, want pipberryv1.Result) {
		t.Helper()
		req := connect.NewRequest(&pipberryv1.ProduceRequest{Topic: "orders", ProducerId: producerA[:], Sequence: seq, Records: []*pipberryv1.Record{{Value: []byte("v")}}})
		if parent != "" {
			req.Header().Set("Traceparent", parent)
		}
		res, err := pipberryv1connect.NewLogServiceClient(http.DefaultClient, srv.URL).Produce(testCtx(t), req)
		if err != nil || res.Msg.Result != want {
			t.Fatalf("%+v %v", res, err)
		}
		seq++
	}
	const id, span = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	produce("", pipberryv1.Result_RESULT_COMMITTED)
	produce("00-"+id+"-"+span+"-00", pipberryv1.Result_RESULT_COMMITTED)
	if n := len(rec.Ended()); n != 0 {
		t.Fatalf("%d spans of appends that went well", n)
	}
	produce("00-"+id+"-"+span+"-01", pipberryv1.Result_RESULT_COMMITTED)
	spans := spansOf(t, rec, 0)
	if root := spans["append"]; root.SpanContext().TraceID().String() != id || root.Parent().SpanID().String() != span || len(spans) != 3 || spans["segment upload"] != nil {
		t.Fatalf("an inline append of a traced caller: %v", spans)
	}

	b := startAgent(t, bucket, "agent-b")
	if res, _, err := b.TakeOver(testCtx(t), "orders", 0); err != nil || res.Code != core.OK {
		t.Fatalf("%+v %v", res, err)
	}
	produce("", pipberryv1.Result_RESULT_NOT_OWNER)
	root := spansOf(t, rec, 1)["append"]
	if got := attrsOf(root); got["pipberry.outcome"] != "fenced" || got["pipberry.result"] != "NOT_OWNER" || root.Status().Code != codes.Error || !strings.Contains(root.Status().Description, "attempt") {
		t.Fatalf("a fenced append: %v %v", got, root.Status())
	}
}

func TestSpansNeverHoldRecords(t *testing.T) {
	a, rec := traced(t, memory.New(memory.Config{}), 1, func(c *AgentConfig) { c.Writer.InlineBytes = 4 << 10 })
	mustCreate(t, a, "orders", 1)
	const secret = "nobody-else-reads-this"
	r := []format.Record{{Key: []byte(secret), Value: []byte(secret), Headers: []format.RecordHeader{{Key: secret, Value: []byte(secret)}}}}
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: r}, core.Committed)
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: 9, Records: r}, core.OutOfOrderSequence)
	known := []attribute.Key{"pipberry.topic", "pipberry.partition", "pipberry.records", "pipberry.result", "pipberry.cg", "pipberry.generation", "pipberry.epoch", "pipberry.attempt", "pipberry.outcome", "pipberry.creates", "pipberry.segment"}
	if len(rec.Ended()) != 4 {
		t.Fatalf("%d spans", len(rec.Ended()))
	}
	for _, s := range rec.Ended() {
		for _, kv := range s.Attributes() {
			if !slices.Contains(known, kv.Key) || strings.Contains(kv.Value.String(), secret) {
				t.Errorf("%s has %s = %s", s.Name(), kv.Key, kv.Value)
			}
		}
		if strings.Contains(s.Status().Description, secret) {
			t.Errorf("%s ended with %q", s.Name(), s.Status().Description)
		}
	}
}

// Traces go to an OpenTelemetry collector over HTTP, with who sent them.
func TestTracesArriveAtACollector(t *testing.T) {
	arrived := make(chan string, 16)
	collector := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		arrived <- r.Method + " " + r.URL.Path + " " + r.Header.Get("Content-Type")
	}))
	defer collector.Close()
	p, err := NewTraces(testCtx(t), TracesConfig{Endpoint: collector.URL, Ratio: 1, Agent: "agent-a", Cluster: "c1", Version: "test"})
	if err != nil {
		t.Fatal(err)
	}
	a := startTuned(t, memory.New(memory.Config{}), func(c *AgentConfig) { c.Traces = p })
	mustCreate(t, a, "orders", 1)
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("r", 1)}, core.Committed)
	if err := p.Shutdown(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-arrived:
		if got != "POST /v1/traces application/x-protobuf" {
			t.Fatal(got)
		}
	default:
		t.Fatal("nothing arrived")
	}
	for _, bad := range []string{"localhost:4318", "ftp://collector", "http://"} {
		if _, err := NewTraces(testCtx(t), TracesConfig{Endpoint: bad}); err == nil {
			t.Errorf("took %q for a collector", bad)
		}
	}
}

func BenchmarkTracingAnAppend(b *testing.B) {
	at := writer.Attempt{CG: "orders.g0", Gen: 7, Epoch: 1, ID: "01MAPYGHK9XYBA48FQ6GYHYQRR", Segment: "seg/x", Outcome: writer.Committed, Sealed: time.Millisecond, Stored: 2 * time.Millisecond, Decided: 3 * time.Millisecond}
	p, r := writer.Produce{Topic: "orders"}, writer.Result{Code: core.Committed, Attempt: &at}
	for name, ratio := range map[string]float64{"dropped": 0, "sampled": 1} {
		b.Run(name, func(b *testing.B) {
			a := &Agent{tracer: sdk.NewTracerProvider(sdk.WithSampler(SampleOdd(ratio))).Tracer("x")}
			b.ReportAllocs()
			for b.Loop() {
				a.traced(b.Context(), &p, r, nil, time.Now())
			}
		})
	}
}
