package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func testAgentConfig(s store.Store, agent string) AgentConfig {
	return AgentConfig{
		Cluster: "c1", Agent: agent, Store: s, Version: "test",
		Writer: writer.Config{MaxBatchDelay: 2 * time.Millisecond},
		Reader: reader.Config{RefreshInterval: 20 * time.Millisecond},
	}
}

func startAgent(t testing.TB, s store.Store, agent string) *Agent {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, err := StartAgent(ctx, testAgentConfig(s, agent))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	return a
}

func testCtx(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

var producerA = format.UUID{0x01, 0x95, 15: 0xa}

func recs(tag string, n int) []format.Record {
	out := make([]format.Record, n)
	for i := range out {
		out[i] = format.Record{Key: []byte(tag), Value: fmt.Appendf(nil, "%s-%d", tag, i)}
	}
	return out
}

func mustCreate(t testing.TB, a *Agent, name string, partitions uint32) {
	t.Helper()
	res, err := a.CreateTopic(testCtx(t), topics.Create{Name: name, Partitions: partitions})
	if err != nil || res.Outcome != topics.OK || res.Topic.Partitions != partitions {
		t.Fatalf("create %s: %+v %v", name, res, err)
	}
}

func mustProduce(t testing.TB, a *Agent, p writer.Produce, want core.Code) writer.Result {
	t.Helper()
	res, err := a.Produce(testCtx(t), p)
	if err != nil {
		t.Fatal(err)
	}
	if res.Code != want {
		t.Fatalf("produce %s/%d seq %d: %+v, want %v", p.Topic, p.Partition, p.Seq, res, want)
	}
	return res
}

func fetchAll(t testing.TB, a *Agent, topic string, p uint32) []reader.Record {
	t.Helper()
	var out []reader.Record
	for {
		res, err := a.Fetch(testCtx(t), reader.Fetch{Topic: topic, Partition: p, Offset: uint64(len(out)), Mode: reader.Fresh})
		if err != nil || res.Code != core.OK {
			t.Fatalf("fetch %s/%d at %d: %+v %v", topic, p, len(out), res, err)
		}
		out = append(out, res.Records...)
		if uint64(len(out)) >= res.HighWatermark {
			return out
		}
	}
}

func genesisOf(t testing.TB, s store.Store, cg string) *format.Commit {
	t.Helper()
	r := s.Get(context.Background(), store.GetRequest{Key: format.LogKey(cg, 1)})
	if r.Outcome != store.OK {
		t.Fatalf("no genesis for %s: %v", cg, r)
	}
	c, err := format.DecodeCommit(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// replayGroup checks a group's whole stored chain against the reference model.
func replayGroup(t testing.TB, s store.Store, cg string) refmodel.State {
	t.Helper()
	m := refmodel.New(refmodel.Config{}, segs{s})
	for gen := uint64(1); ; gen++ {
		r := s.Get(context.Background(), store.GetRequest{Key: format.LogKey(cg, gen)})
		if r.Outcome == store.NotFound {
			return m.State()
		}
		if err := m.ApplyBytes(r.Body); err != nil {
			t.Fatalf("%s record %d: %v", cg, gen, err)
		}
	}
}

type segs struct{ s store.Store }

func (g segs) Segment(key string) (refmodel.SegmentInfo, bool) {
	r := g.s.Get(context.Background(), store.GetRequest{Key: key})
	if r.Outcome != store.OK {
		return refmodel.SegmentInfo{}, false
	}
	seg, err := format.DecodeSegment(r.Body)
	if err != nil {
		return refmodel.SegmentInfo{}, false
	}
	return refmodel.SegmentInfoOf(seg), true
}

func TestCreateTopicWritesAGenesisPerGroup(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 3)
	for p := range uint32(3) {
		g := genesisOf(t, s, fmt.Sprintf("orders.g%d", p))
		if g.Genesis.Owner != "agent-a" || len(g.Genesis.Partitions) != 1 || g.Genesis.Partitions[0] != (format.PartitionRef{Topic: "orders", Partition: p}) {
			t.Fatalf("genesis of partition %d: %+v", p, g.Genesis)
		}
	}
}

func TestProduceThenFetch(t *testing.T) {
	a := startAgent(t, memory.New(memory.Config{}), "agent-a")
	mustCreate(t, a, "orders", 2)
	res := mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 1, Producer: producerA, Records: recs("x", 3)}, core.Committed)
	if res.Offsets != (format.OffsetRange{First: 0, Last: 2}) {
		t.Fatalf("offsets %+v", res.Offsets)
	}
	got := fetchAll(t, a, "orders", 1)
	if len(got) != 3 || string(got[2].Value) != "x-2" || string(got[0].Key) != "x" {
		t.Fatalf("fetched %+v", got)
	}
	if empty := fetchAll(t, a, "orders", 0); len(empty) != 0 {
		t.Fatalf("partition 0 holds %+v", empty)
	}
	mustCreate(t, a, "payments", 2)
	if other := fetchAll(t, a, "payments", 1); len(other) != 0 {
		t.Fatalf("another topic holds %+v", other)
	}
}

func TestRestartRecoversEveryGroup(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 2)
	var acked []writer.Result
	for seq := range uint64(4) {
		acked = append(acked, mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: seq, Records: recs(fmt.Sprint(seq), 2)}, core.Committed))
	}
	a.Close()

	b := startAgent(t, s, "agent-a")
	got := fetchAll(t, b, "orders", 0)
	if len(got) != 8 || string(got[7].Value) != "3-1" {
		t.Fatalf("after restart fetched %d records", len(got))
	}
	dup := mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 3, Records: recs("3", 2)}, core.Duplicate)
	if dup.Offsets != acked[3].Offsets {
		t.Fatalf("retry after restart answered %+v, first ack %+v", dup.Offsets, acked[3].Offsets)
	}
	next := mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 4, Records: recs("4", 1)}, core.Committed)
	if next.Offsets.First != 8 {
		t.Fatalf("offsets after restart start at %d", next.Offsets.First)
	}
	mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 1, Producer: producerA, Records: recs("p1", 1)}, core.Committed)
	// The restart fences its earlier incarnation with an epoch change.
	if st := replayGroup(t, s, "orders.g0"); st.Head != 7 || st.Epoch != 2 || st.Partitions[0].NextOffset != 9 {
		t.Fatalf("chain %+v", st)
	}
}

func TestUnknownTopicsAndPartitions(t *testing.T) {
	a := startAgent(t, memory.New(memory.Config{}), "agent-a")
	mustCreate(t, a, "orders", 2)
	for _, tc := range []struct {
		topic string
		part  uint32
		want  core.Code
	}{{"nope", 0, core.TopicNotFound}, {"orders", 2, core.TopicNotFound}, {"bad/name", 0, core.InvalidRequest}} {
		mustProduce(t, a, writer.Produce{Topic: tc.topic, Partition: tc.part, Producer: producerA, Records: recs("x", 1)}, tc.want)
		if res, err := a.Fetch(testCtx(t), reader.Fetch{Topic: tc.topic, Partition: tc.part}); err != nil || res.Code != tc.want {
			t.Fatalf("fetch %s/%d: %+v %v", tc.topic, tc.part, res, err)
		}
		if _, r, err := a.DescribePartition(testCtx(t), tc.topic, tc.part); err != nil || r == nil || r.Code != tc.want {
			t.Fatalf("describe %s/%d: %+v %v", tc.topic, tc.part, r, err)
		}
	}
}

func TestAlterOpensNewPartitions(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 1)
	five := uint32(5)
	res, err := a.AlterTopic(testCtx(t), topics.Alter{Name: "orders", Partitions: &five})
	if err != nil || res.Outcome != topics.OK || res.Topic.Partitions != 5 {
		t.Fatalf("alter %+v %v", res, err)
	}
	genesisOf(t, s, "orders.g4")
	mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 4, Producer: producerA, Records: recs("x", 1)}, core.Committed)
}

func TestDescribePartition(t *testing.T) {
	a := startAgent(t, memory.New(memory.Config{}), "agent-a")
	mustCreate(t, a, "orders", 2)
	mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 1, Producer: producerA, Records: recs("x", 3)}, core.Committed)
	info, r, err := a.DescribePartition(testCtx(t), "orders", 1)
	if err != nil || r != nil {
		t.Fatal(r, err)
	}
	want := PartitionInfo{Topic: "orders", Partition: 1, CG: "orders.g1", Owner: "agent-a", Epoch: 1, Head: 2, Next: 3, State: "serving"}
	if info != want {
		t.Fatalf("got %+v\nwant %+v", info, want)
	}
}

func TestAnotherAgentsGroupAnswersNotOwner(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 1)
	a.Close()
	b := startAgent(t, s, "agent-b")
	res := mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Records: recs("x", 1)}, core.NotOwner)
	if res.Owner != "agent-a" {
		t.Fatalf("owner hint %q", res.Owner)
	}
	info, _, _ := b.DescribePartition(testCtx(t), "orders", 0)
	if info.State != "fenced" || info.Owner != "agent-a" {
		t.Fatalf("describe %+v", info)
	}
	if got := fetchAll(t, b, "orders", 0); len(got) != 0 {
		t.Fatalf("fetched %d", len(got))
	}
}

// A crash between revision 1 and the geneses leaves groups that are created
// on first use.
func TestMissingGenesisIsCreatedOnFirstUse(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	rev, err := format.EncodeTopicRevision(&format.TopicRevision{
		Format: 1, Cluster: "c1", Topic: "orders", TopicID: format.NewULID(1, [10]byte{1}), Rev: 1, Agent: "agent-a",
		Partitions: 2, CGSize: 1, MaxRecordBytes: 1 << 20, Producers: format.ProducerRules{Window: 5, ExpiryMs: 7 * 24 * 3600 * 1000},
	})
	if err != nil {
		t.Fatal(err)
	}
	s.Put(context.Background(), store.PutRequest{Key: format.TopicRevisionKey("orders", 1), Body: rev, Cond: store.IfAbsent()})
	mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 1, Producer: producerA, Records: recs("x", 1)}, core.Committed)
	genesisOf(t, s, "orders.g1")
}

func TestGroupOpenRetriesAfterAnOutage(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 1)
	a.Close()
	b := startAgent(t, s, "agent-a")
	s.Inject(memory.Rule{Op: store.OpGet, Prefix: "cg/", Fault: memory.Fault{Reject: store.Fatal}})
	res := mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Records: recs("x", 1)}, core.Unavailable)
	if !strings.Contains(res.Reason, "recovering orders.g0") {
		t.Fatalf("reason %q", res.Reason)
	}
	s.ClearFaults()
	mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Records: recs("x", 1)}, core.Committed)
}

func TestAnotherClustersPrefixIsRefused(t *testing.T) {
	s := memory.New(memory.Config{})
	startAgent(t, s, "agent-a").Close()
	cfg := testAgentConfig(s, "agent-a")
	cfg.Cluster = "c2"
	if _, err := StartAgent(testCtx(t), cfg); err == nil || !strings.Contains(err.Error(), "belongs to cluster c1") {
		t.Fatalf("started on another cluster's prefix: %v", err)
	}
}

func TestConcurrentFirstUseOpensOneWriter(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 1)
	a.Close()
	b := startAgent(t, s, "agent-a")
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := range 20 {
		wg.Go(func() {
			id := format.UUID{0x01, 0x96, 15: byte(i + 1)}
			res, err := b.Produce(testCtx(t), writer.Produce{Topic: "orders", Partition: 0, Producer: id, Records: recs("c", 1)})
			if err == nil && res.Code != core.Committed {
				err = fmt.Errorf("producer %d: %+v", i, res)
			}
			if err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if st := replayGroup(t, s, "orders.g0"); st.Partitions[0].NextOffset != 20 {
		t.Fatalf("chain %+v", st)
	}
}

func TestCanceledCallIsNotAnAnswer(t *testing.T) {
	a := startAgent(t, memory.New(memory.Config{}), "agent-a")
	mustCreate(t, a, "orders", 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := a.Produce(ctx, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Records: recs("x", 1)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled produce returned %v", err)
	}
}

func TestCachedReadsSeeTheAgentsOwnAcks(t *testing.T) {
	cfg := testAgentConfig(memory.New(memory.Config{}), "agent-a")
	cfg.Reader.RefreshInterval = time.Hour
	a, err := StartAgent(testCtx(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	mustCreate(t, a, "orders", 1)
	for seq := range uint64(3) {
		res := mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("x", 2)}, core.Committed)
		got, err := a.Fetch(testCtx(t), reader.Fetch{Topic: "orders", Mode: reader.Cached})
		if err != nil || got.HighWatermark != res.Offsets.Last+1 || uint64(len(got.Records)) != res.Offsets.Last+1 {
			t.Fatalf("batch %d acked up to %d, cached fetch saw %+v %v", seq, res.Offsets.Last, got, err)
		}
	}
}

// Altering the record limit applies to groups that are already open, in both
// directions, and the limit holds after a restart.
func TestAlteredRecordLimitReachesOpenGroups(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 1)
	sized := func(seq uint64, n int) writer.Produce {
		return writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: []format.Record{{Value: make([]byte, n)}}}
	}
	alter := func(a *Agent, limit uint32) {
		t.Helper()
		if res, err := a.AlterTopic(testCtx(t), topics.Alter{Name: "orders", MaxRecordBytes: &limit}); err != nil || res.Outcome != topics.OK {
			t.Fatalf("alter to %d: %+v %v", limit, res, err)
		}
	}
	mustProduce(t, a, sized(0, 1500<<10), core.InvalidRequest)
	alter(a, 2<<20)
	mustProduce(t, a, sized(0, 1500<<10), core.Committed)
	alter(a, 1<<10)
	mustProduce(t, a, sized(1, 2<<10), core.InvalidRequest)
	mustProduce(t, a, sized(1, 512), core.Committed)
	a.Close()

	b := startAgent(t, s, "agent-a")
	mustProduce(t, b, sized(2, 2<<10), core.InvalidRequest)
	mustProduce(t, b, sized(2, 512), core.Committed)
}

// Produces racing alters never see a limit older than the newest alter that
// returned before they started.
func TestRecordLimitNeverGoesBackwards(t *testing.T) {
	a := startAgent(t, memory.New(memory.Config{}), "agent-a")
	mustCreate(t, a, "orders", 1)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			id := producerA
			id[15] = byte(i + 1)
			for seq := range uint64(20) {
				if _, err := a.Produce(testCtx(t), writer.Produce{Topic: "orders", Producer: id, Seq: seq, Records: recs("x", 1)}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	for limit := uint32(1 << 20); limit < 1<<20+20; limit++ {
		if res, err := a.AlterTopic(testCtx(t), topics.Alter{Name: "orders", MaxRecordBytes: &limit}); err != nil || res.Outcome != topics.OK {
			t.Fatalf("alter: %+v %v", res, err)
		}
	}
	wg.Wait()
	last := uint32(1<<20 + 19)
	over := writer.Produce{Topic: "orders", Producer: producerA, Seq: 0, Records: []format.Record{{Value: make([]byte, int(last)-16+1)}}}
	mustProduce(t, a, over, core.InvalidRequest)
	over.Records[0].Value = over.Records[0].Value[:len(over.Records[0].Value)-1]
	mustProduce(t, a, over, core.Committed)
}

// gate holds the create of one key until released, so a test can look at
// the bucket while a commit is in flight.
type gate struct {
	store.Store
	key      string
	reached  chan struct{}
	released chan struct{}
}

func (g *gate) Put(ctx context.Context, req store.PutRequest) store.Result {
	if req.Key == g.key {
		close(g.reached)
		<-g.released
	}
	return g.Store.Put(ctx, req)
}

// Records are invisible until the commit that holds them exists, though
// their segment is already in the bucket, and visible right after.
func TestNothingIsVisibleBeforeItsCommit(t *testing.T) {
	mem := memory.New(memory.Config{})
	g := &gate{Store: mem, key: format.LogKey("orders.g0", 2), reached: make(chan struct{}), released: make(chan struct{})}
	a := startAgent(t, g, "agent-a")
	mustCreate(t, a, "orders", 1)
	done := make(chan writer.Result, 1)
	go func() {
		res, _ := a.Produce(testCtx(t), writer.Produce{Topic: "orders", Producer: producerA, Records: recs("x", 3)})
		done <- res
	}()
	<-g.reached
	if l := mem.List(context.Background(), store.ListRequest{Prefix: "seg/"}); l.Outcome != store.OK || len(l.Keys()) != 1 {
		t.Fatalf("the segment should be uploaded before its commit: %+v", l)
	}
	for _, mode := range []reader.Mode{reader.Fresh, reader.Cached} {
		res, err := a.Fetch(testCtx(t), reader.Fetch{Topic: "orders", Mode: mode})
		if err != nil || res.Code != core.OK || len(res.Records) != 0 || res.HighWatermark != 0 {
			t.Fatalf("%v fetch saw uncommitted data: %+v %v", mode, res, err)
		}
	}
	select {
	case res := <-done:
		t.Fatalf("acknowledged before its commit was created: %+v", res)
	default:
	}
	close(g.released)
	if res := <-done; res.Code != core.Committed {
		t.Fatalf("produce: %+v", res)
	}
	if got := fetchAll(t, a, "orders", 0); len(got) != 3 {
		t.Fatalf("after the commit: %d records", len(got))
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

// lines returns what the agent logged with this message.
func (l *lockedBuffer) lines(t *testing.T, msg string) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for line := range strings.Lines(l.b.String()) {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if m["msg"] == msg {
			out = append(out, m)
		}
	}
	return out
}

// alerts returns the error lines the agent logged as alerts.
func (l *lockedBuffer) alerts(t *testing.T) []map[string]any {
	t.Helper()
	return slices.DeleteFunc(l.lines(t, "alert"), func(m map[string]any) bool { return m["level"] != "ERROR" })
}

func startLoggedAgent(t *testing.T, s store.Store, wc writer.Config) (*Agent, *lockedBuffer) {
	t.Helper()
	buf := &lockedBuffer{}
	cfg := testAgentConfig(s, "agent-a")
	cfg.Logger = slog.New(slog.NewJSONHandler(buf, nil))
	cfg.Writer = wc
	a, err := StartAgent(testCtx(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	return a, buf
}

func TestACorruptChainAlertsRefusesWorkAndReopensOnceRepaired(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 1)
	for seq := range uint64(3) {
		mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: seq, Records: recs("x", 1)}, core.Committed)
	}
	a.Close()
	key := format.LogKey("orders.g0", 3)
	good := s.Get(context.Background(), store.GetRequest{Key: key}).Body
	s.Put(context.Background(), store.PutRequest{Key: key, Body: []byte(`{"format":1}`), Cond: store.Unconditional()})

	b, logs := startLoggedAgent(t, s, testAgentConfig(s, "").Writer)
	res := mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 3, Records: recs("x", 1)}, core.Unavailable)
	if !strings.Contains(res.Reason, "recovering orders.g0") {
		t.Fatalf("reason %q", res.Reason)
	}
	alerts := logs.alerts(t)
	if len(alerts) != 1 || alerts[0]["code"] != "corrupt_chain" || alerts[0]["actor"] != "writer/orders.g0" {
		t.Fatalf("alerts %v", alerts)
	}
	obj, _ := alerts[0]["object0"].(map[string]any)
	if obj["key"] != key || obj["body"] != `{"format":1}` || obj["bytes"] != float64(12) || obj["sha256"] == "" {
		t.Fatalf("the alert must carry the record it rejected: %v", alerts[0])
	}

	s.Put(context.Background(), store.PutRequest{Key: key, Body: good, Cond: store.Unconditional()})
	mustProduce(t, b, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 3, Records: recs("x", 1)}, core.Committed)
}

// slowLog delays reads of commit records while delay is set.
type slowLog struct {
	store.Store
	delay atomic.Int64
}

func (s *slowLog) Get(ctx context.Context, req store.GetRequest) store.Result {
	if d := time.Duration(s.delay.Load()); d > 0 && strings.Contains(req.Key, "/log/") {
		time.Sleep(d)
	}
	return s.Store.Get(ctx, req)
}

// TestARecoveryThatHaltsAfterTheOpenTimeoutIsReopened: a group whose
// recovery outlives the open timeout and then halts is opened again by a
// later request, like one that halts in time.
func TestARecoveryThatHaltsAfterTheOpenTimeoutIsReopened(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 1)
	p := writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Records: recs("x", 1)}
	for seq := range uint64(3) {
		p.Seq = seq
		mustProduce(t, a, p, core.Committed)
	}
	a.Close()
	key := format.LogKey("orders.g0", 3)
	good := s.Get(context.Background(), store.GetRequest{Key: key}).Body
	s.Put(context.Background(), store.PutRequest{Key: key, Body: []byte(`{"format":1}`), Cond: store.Unconditional()})

	slow := &slowLog{Store: s}
	slow.delay.Store(int64(100 * time.Millisecond))
	logs := &lockedBuffer{}
	cfg := testAgentConfig(slow, "agent-a")
	cfg.OpenTimeout = 20 * time.Millisecond
	cfg.Logger = slog.New(slog.NewJSONHandler(logs, nil))
	b, err := StartAgent(testCtx(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	p.Seq = 3
	if res := mustProduce(t, b, p, core.Unavailable); !strings.Contains(res.Reason, "recovering orders.g0") {
		t.Fatalf("reason %q", res.Reason)
	}
	for end := time.Now().Add(5 * time.Second); len(logs.alerts(t)) == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("recovery never halted")
		}
	}
	slow.delay.Store(0)
	s.Put(context.Background(), store.PutRequest{Key: key, Body: good, Cond: store.Unconditional()})
	var res writer.Result
	for end := time.Now().Add(5 * time.Second); res.Code != core.Committed; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("never reopened: %+v", res)
		}
		if res, err = b.Produce(testCtx(t), p); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDescribeShowsAnUncertainGroupUntilItsSlotIsDecided(t *testing.T) {
	s := memory.New(memory.Config{})
	a, logs := startLoggedAgent(t, s, writer.Config{MaxBatchDelay: 2 * time.Millisecond, CommitDeadline: 150 * time.Millisecond, RecheckBase: 10 * time.Millisecond, RecheckMax: 40 * time.Millisecond})
	mustCreate(t, a, "orders", 1)
	mustProduce(t, a, writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 0, Records: recs("x", 1)}, core.Committed)
	s.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/log/", Fault: memory.Fault{Reject: store.Transient}})
	p := writer.Produce{Topic: "orders", Partition: 0, Producer: producerA, Seq: 1, Records: recs("y", 2)}
	mustProduce(t, a, p, core.UnknownResult)
	info, _, _ := a.DescribePartition(testCtx(t), "orders", 0)
	if (info.State != "uncertain" && info.State != "recovering") || !strings.Contains(info.Reason, "still ambiguous") {
		t.Fatalf("describe %+v", info)
	}
	if mustProduce(t, a, p, core.Unavailable); len(logs.alerts(t)) != 1 || logs.alerts(t)[0]["code"] != "uncertain" {
		t.Fatalf("alerts %v", logs.alerts(t))
	}

	s.ClearFaults()
	deadline := time.Now().Add(10 * time.Second)
	for info.State != "serving" {
		if time.Now().After(deadline) {
			t.Fatalf("still %+v", info)
		}
		time.Sleep(5 * time.Millisecond)
		info, _, _ = a.DescribePartition(testCtx(t), "orders", 0)
	}
	if dup := mustProduce(t, a, p, core.Duplicate); dup.Offsets != (format.OffsetRange{First: 1, Last: 2}) {
		t.Fatalf("retry after the slot was decided: %+v", dup)
	}
	if st := replayGroup(t, s, "orders.g0"); st.Head != 3 || st.Partitions[0].NextOffset != 3 {
		t.Fatalf("chain %+v", st)
	}
}
