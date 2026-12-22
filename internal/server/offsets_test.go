package server

import (
	"net/http"
	"strings"
	"testing"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

var billing = format.OffsetChain{Group: "billing", Topic: "orders"}

func commitOffset(t testing.TB, a *Agent, c offsets.Commit, want core.Code) offsets.Result {
	t.Helper()
	res, err := a.CommitOffset(testCtx(t), c)
	if err != nil || res.Code != want {
		t.Fatalf("commit %+v: %+v %v, want %v", c, res, err, want)
	}
	return res
}

func gen(g uint64) *uint64 { return &g }

func TestAnyAgentServesAnyGroupsOffsets(t *testing.T) {
	s := memory.New(memory.Config{})
	a, b := startAgent(t, s, "agent-a"), startAgent(t, s, "agent-b")
	mustCreate(t, a, "orders", 1)
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("x", 5)}, core.Committed)
	res, err := b.FetchOffset(testCtx(t), billing)
	if err != nil || res.Code != core.OK || res.Commit != nil {
		t.Fatalf("before any commit: %+v %v", res, err)
	}
	commitOffset(t, b, offsets.Commit{Chain: billing, Offset: 3, Member: "m1", On: gen(0)}, core.OK)
	commitOffset(t, a, offsets.Commit{Chain: billing, Offset: 5, Member: "m1", Metadata: "done", On: gen(1)}, core.OK)
	res, err = b.FetchOffset(testCtx(t), billing)
	if err != nil || res.Code != core.OK || res.Commit.Gen != 2 || res.Commit.Offset != 5 || res.Commit.Metadata != "done" || res.Commit.Agent != "agent-a" {
		t.Fatalf("read back %+v %v", res, err)
	}
	if r := commitOffset(t, b, offsets.Commit{Chain: billing, Offset: 4, Member: "m2", On: gen(1)}, core.OffsetConflict); r.Commit.Member != "m1" || r.Commit.Gen != 2 {
		t.Fatalf("conflict %+v", r)
	}
	if d := describe(t, a); d.Owner != "agent-a" || d.Epoch != 1 {
		t.Fatalf("offsets moved the group: %+v", d)
	}
}

func TestOffsetsStayWithinTheLog(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 1)
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("x", 5)}, core.Committed)
	if r := commitOffset(t, a, offsets.Commit{Chain: billing, Offset: 6, Member: "m1"}, core.OffsetOutOfRange); !strings.Contains(r.Reason, "5") {
		t.Fatalf("reason %q", r.Reason)
	}
	mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: 1, Records: recs("y", 1)}, core.Committed)
	commitOffset(t, a, offsets.Commit{Chain: billing, Offset: 6, Member: "m1"}, core.OK)
	missing := billing
	missing.Topic = "nope"
	commitOffset(t, a, offsets.Commit{Chain: missing, Member: "m1"}, core.TopicNotFound)
	missing = billing
	missing.Partition = 1
	commitOffset(t, a, offsets.Commit{Chain: missing, Member: "m1"}, core.TopicNotFound)
	if res, err := a.FetchOffset(testCtx(t), missing); err != nil || res.Code != core.TopicNotFound {
		t.Fatalf("fetch for a missing partition: %+v %v", res, err)
	}
	commitOffset(t, a, offsets.Commit{Chain: billing}, core.InvalidRequest)
	commitOffset(t, a, offsets.Commit{Chain: format.OffsetChain{Group: "billing", Topic: "a/b"}, Offset: 1, Member: "m1"}, core.InvalidRequest)
	for k := range s.Snapshot() {
		if strings.HasPrefix(k, "groups/") && !strings.HasPrefix(k, "groups/billing/orders/0/log/") {
			t.Fatalf("a refused commit wrote %s", k)
		}
	}
}

func TestOffsetsOverTheWire(t *testing.T) {
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{})
	ctx := testCtx(t)
	c := sv.client()
	mustCreate(t, sv.agent, "orders", 1)
	mustProduce(t, sv.agent, writer.Produce{Topic: "orders", Producer: producerA, Records: recs("x", 5)}, core.Committed)

	none, err := c.FetchOffset(ctx, connect.NewRequest(&pipberryv1.FetchOffsetRequest{Group: "billing", Topic: "orders"}))
	if err != nil || none.Msg.Result != pipberryv1.Result_RESULT_OK || none.Msg.Committed != nil {
		t.Fatalf("%+v %v", none, err)
	}
	req := &pipberryv1.CommitOffsetRequest{Group: "billing", Topic: "orders", Offset: 2, Member: "m1", Metadata: "x", OnGeneration: gen(0)}
	for range 2 {
		res, err := c.CommitOffset(ctx, connect.NewRequest(req))
		if err != nil || res.Msg.Result != pipberryv1.Result_RESULT_OK || res.Msg.Committed.Generation != 1 || res.Header().Get(AgentHeader) != "agent-a" {
			t.Fatalf("%+v %v", res, err)
		}
	}
	// Plain JSON, as curl sends it.
	code, out, _ := post(t, sv.url, "CommitOffset", `{"group":"billing","topic":"orders","offset":"4","member":"m2","onGeneration":"0"}`, nil)
	got, _ := out["committed"].(map[string]any)
	if code != http.StatusOK || out["result"] != "RESULT_OFFSET_CONFLICT" || got["member"] != "m1" || got["offset"] != "2" || got["metadata"] != "x" {
		t.Fatalf("%d %v", code, out)
	}
	if _, out, _ = post(t, sv.url, "CommitOffset", `{"group":"billing","topic":"orders","offset":"4","member":"m2"}`, nil); out["result"] != "RESULT_OK" {
		t.Fatalf("%v", out)
	}
	_, out, _ = post(t, sv.url, "FetchOffset", `{"group":"billing","topic":"orders"}`, nil)
	got, _ = out["committed"].(map[string]any)
	if out["result"] != "RESULT_OK" || got["offset"] != "4" || got["generation"] != "2" || got["agent"] != "agent-a" || got["createdMs"] == nil {
		t.Fatalf("%v", out)
	}
	if _, out, _ = post(t, sv.url, "FetchOffset", `{"group":"b b","topic":"orders"}`, nil); out["result"] != "RESULT_INVALID_REQUEST" || out["reason"] == "" {
		t.Fatalf("%v", out)
	}
}

func TestOffsetCommitsDuringShutdownAreUnknown(t *testing.T) {
	s := memory.New(memory.Config{})
	a := startAgent(t, s, "agent-a")
	mustCreate(t, a, "orders", 1)
	s.Inject(memory.Rule{Op: store.OpPut, Prefix: "groups/", Fault: memory.Fault{Reject: store.Transient}})
	done := make(chan offsets.Result, 1)
	go func() {
		res, _ := a.CommitOffset(testCtx(t), offsets.Commit{Chain: billing, Member: "m1"})
		done <- res
	}()
	eventually(t, "the commit is under way", func() bool { return s.Usage().Put > 3 })
	a.Close()
	if res := <-done; res.Code != core.UnknownResult {
		t.Fatalf("%+v", res)
	}
	if res, err := a.FetchOffset(testCtx(t), billing); err != nil || res.Code != core.Unavailable {
		t.Fatalf("%+v %v", res, err)
	}
}
