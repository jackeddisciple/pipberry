package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

type served struct {
	agent *Agent
	url   string
	srv   *httptest.Server
}

func serve(t testing.TB, s store.Store, cfg HTTPConfig) *served {
	t.Helper()
	a := startAgent(t, s, "agent-a")
	srv := httptest.NewUnstartedServer(NewHandler(a, cfg))
	srv.Config.Protocols = new(http.Protocols)
	srv.Config.Protocols.SetHTTP1(true)
	srv.Config.Protocols.SetUnencryptedHTTP2(true)
	srv.Start()
	t.Cleanup(srv.Close)
	return &served{agent: a, url: srv.URL, srv: srv}
}

func h2c() *http.Client {
	tr := &http.Transport{Protocols: new(http.Protocols)}
	tr.Protocols.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: tr}
}

func (s *served) client(opts ...connect.ClientOption) pipberryv1connect.LogServiceClient {
	return pipberryv1connect.NewLogServiceClient(h2c(), s.url, opts...)
}

// Squeezing an acknowledgement makes it larger, and takes a megabyte of memory
// for as long as it lasts.
func TestOnlyLargeAnswersAreCompressed(t *testing.T) {
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{})
	mustCreate(t, sv.agent, "orders", 2)
	for p, size := range []int{10, 10_000} {
		mustProduce(t, sv.agent, writer.Produce{Topic: "orders", Partition: uint32(p), Producer: producerA, Records: []format.Record{{Value: bytes.Repeat([]byte("x"), size)}}}, core.Committed)
		req, err := http.NewRequestWithContext(testCtx(t), http.MethodPost, sv.url+pipberryv1connect.LogServiceFetchProcedure, strings.NewReader(fmt.Sprintf(`{"topic":"orders","partition":%d}`, p)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept-Encoding", "gzip")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		_ = res.Body.Close()
		want := map[bool]string{true: "gzip"}[size > 1000]
		if got := res.Header.Get("Content-Encoding"); err != nil || res.StatusCode != http.StatusOK || got != want {
			t.Errorf("a record of %d bytes came as %q in %d bytes, want %q: %d %v", size, got, len(body), want, res.StatusCode, err)
		}
	}
}

func TestEveryProtocolRoundTrips(t *testing.T) {
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{})
	ctx := testCtx(t)
	if _, err := sv.client().CreateTopic(ctx, connect.NewRequest(&pipberryv1.CreateTopicRequest{Name: "orders", Partitions: 1})); err != nil {
		t.Fatal(err)
	}
	for i, opts := range [][]connect.ClientOption{nil, {connect.WithGRPC()}, {connect.WithGRPCWeb()}, {connect.WithProtoJSON()}} {
		c := sv.client(opts...)
		res, err := c.Produce(ctx, connect.NewRequest(&pipberryv1.ProduceRequest{
			Topic: "orders", ProducerId: producerA[:], Sequence: uint64(i),
			Records: []*pipberryv1.Record{{Key: []byte("k"), Value: []byte("v"), Headers: []*pipberryv1.Header{{Key: "h", Value: []byte("x")}}}, {Value: []byte("no key")}, {Key: []byte{}, Value: []byte("empty key")}},
		}))
		if err != nil {
			t.Fatalf("protocol %d: %v", i, err)
		}
		if res.Msg.Result != pipberryv1.Result_RESULT_COMMITTED || res.Msg.FirstOffset != uint64(3*i) || res.Header().Get(AgentHeader) != "agent-a" {
			t.Fatalf("protocol %d: %+v %v", i, res.Msg, res.Header())
		}
		got, err := c.Fetch(ctx, connect.NewRequest(&pipberryv1.FetchRequest{Topic: "orders", Offset: uint64(3 * i), Mode: pipberryv1.ReadMode_READ_MODE_FRESH}))
		if err != nil {
			t.Fatal(err)
		}
		recs := got.Msg.Records
		if len(recs) != 3 || string(recs[0].Key) != "k" || recs[0].Headers[0].Key != "h" || recs[1].Key != nil || recs[2].Key == nil || len(recs[2].Key) != 0 {
			t.Fatalf("protocol %d fetched %+v", i, recs)
		}
	}
}

func post(t *testing.T, base, method, body string, header http.Header) (int, map[string]any, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(testCtx(t), http.MethodPost, base+"/pipberry.v1.LogService/"+method, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range header {
		req.Header[k] = v
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("%s answered %s", method, raw)
	}
	return res.StatusCode, out, res.Header
}

// What curl would send: plain HTTP/1.1 and JSON.
func TestPlainJSONOverHTTP1(t *testing.T) {
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{})
	if code, out, _ := post(t, sv.url, "CreateTopic", `{"name":"orders","partitions":2}`, nil); code != 200 || out["created"] != true {
		t.Fatalf("create %d %v", code, out)
	}
	code, out, _ := post(t, sv.url, "Produce", `{"topic":"orders","partition":1,"producerId":"AZUAAAAAAAAAAAAAAAAACg==","records":[{"value":"aGVsbG8="}]}`, nil)
	if code != 200 || out["result"] != "RESULT_COMMITTED" {
		t.Fatalf("produce %d %v", code, out)
	}
	code, out, _ = post(t, sv.url, "Fetch", `{"topic":"orders","partition":1,"mode":"READ_MODE_FRESH"}`, nil)
	recs, _ := out["records"].([]any)
	if code != 200 || len(recs) != 1 || recs[0].(map[string]any)["value"] != "aGVsbG8=" || out["highWatermark"] != "1" {
		t.Fatalf("fetch %d %v", code, out)
	}
	q := url.Values{"encoding": {"json"}, "message": {`{"name":"orders"}`}}
	res, err := http.Get(sv.url + "/pipberry.v1.LogService/DescribeTopic?" + q.Encode())
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != 200 || !strings.Contains(string(raw), `"partitions":2`) {
		t.Fatalf("GET describe %d %s", res.StatusCode, raw)
	}
	if code, out, hdr := post(t, sv.url, "DescribeTopic", `{"name":"nope"}`, nil); code != 404 || out["code"] != "not_found" || hdr.Get(AgentHeader) != "agent-a" {
		t.Fatalf("missing topic %d %v %v", code, out, hdr)
	}
}

func TestAdminErrorsUseConnectCodes(t *testing.T) {
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{})
	c, ctx := sv.client(), testCtx(t)
	if _, err := c.CreateTopic(ctx, connect.NewRequest(&pipberryv1.CreateTopicRequest{Name: "orders", Partitions: 2})); err != nil {
		t.Fatal(err)
	}
	two, one := uint32(2), uint32(1)
	for name, call := range map[string]struct {
		err  error
		want connect.Code
	}{
		"invalid create": {func() error {
			_, err := c.CreateTopic(ctx, connect.NewRequest(&pipberryv1.CreateTopicRequest{Name: "x"}))
			return err
		}(), connect.CodeInvalidArgument},
		"clashing create": {func() error {
			_, err := c.CreateTopic(ctx, connect.NewRequest(&pipberryv1.CreateTopicRequest{Name: "orders", Partitions: 3}))
			return err
		}(), connect.CodeAlreadyExists},
		"missing topic": {func() error {
			_, err := c.DescribeTopic(ctx, connect.NewRequest(&pipberryv1.DescribeTopicRequest{Name: "nope"}))
			return err
		}(), connect.CodeNotFound},
		"shrinking alter": {func() error {
			_, err := c.AlterTopic(ctx, connect.NewRequest(&pipberryv1.AlterTopicRequest{Name: "orders", Partitions: &one}))
			return err
		}(), connect.CodeInvalidArgument},
		"missing partition": {func() error {
			_, err := c.DescribePartition(ctx, connect.NewRequest(&pipberryv1.DescribePartitionRequest{Topic: "orders", Partition: two}))
			return err
		}(), connect.CodeNotFound},
	} {
		if connect.CodeOf(call.err) != call.want {
			t.Errorf("%s: %v, want %v", name, call.err, call.want)
		}
		// The code travels as the Connect code, so the message does not repeat it.
		var ce *connect.Error
		if errors.As(call.err, &ce) && (strings.Contains(ce.Message(), "NOT_FOUND") || strings.Contains(ce.Message(), "INVALID")) {
			t.Errorf("%s: message %q repeats the code", name, ce.Message())
		}
	}
	res, err := c.Produce(ctx, connect.NewRequest(&pipberryv1.ProduceRequest{Topic: "orders", ProducerId: []byte{1, 2}}))
	if err != nil || res.Msg.Result != pipberryv1.Result_RESULT_INVALID_REQUEST {
		t.Fatalf("short producer id: %+v %v", res, err)
	}
	ag, err := c.DescribeAgent(ctx, connect.NewRequest(&pipberryv1.DescribeAgentRequest{}))
	if err != nil || ag.Msg.AgentId != "agent-a" || ag.Msg.Mode != Mode || ag.Msg.Cluster != "c1" {
		t.Fatalf("agent %+v %v", ag, err)
	}
}

// Running out of time and hanging up are the caller's doing. Both used to come
// back, and to be logged, as an unknown error of the agent.
func TestGivingUpIsNoMistakeOfTheAgent(t *testing.T) {
	a, book := logged(t, memory.New(memory.Config{}), slog.LevelInfo, func(*AgentConfig) {})
	if _, err := a.CreateTopic(testCtx(t), topics.Create{Name: "orders", Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(a, HTTPConfig{})
	late, cancel := context.WithTimeout(testCtx(t), 50*time.Millisecond)
	defer cancel()
	gone, hangUp := context.WithCancel(testCtx(t))
	hangUp()
	for _, c := range []struct {
		ctx        context.Context
		call, body string
		status     int
		code       string
	}{
		{late, "Fetch", `{"topic":"orders","maxWaitMs":60000}`, http.StatusGatewayTimeout, "deadline_exceeded"},
		{gone, "CreateTopic", `{"name":"payments","partitions":1}`, 499, "canceled"},
	} {
		req := httptest.NewRequestWithContext(c.ctx, http.MethodPost, "/pipberry.v1.LogService/"+c.call, strings.NewReader(c.body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != c.status || !strings.Contains(rec.Body.String(), `"code":"`+c.code+`"`) || rec.Header().Get(AgentHeader) != "agent-a" {
			t.Errorf("%s: %d %s, want %d %s", c.call, rec.Code, rec.Body, c.status, c.code)
		}
	}
	if calls := book.lines(t, "admin call"); len(calls) != 1 || calls[0]["code"] != "canceled" {
		t.Errorf("logged as %v", calls)
	}
}

// Whatever an agent on its way out is asked, it says that another one has to
// answer.
func TestAClosedAgentIsUnavailable(t *testing.T) {
	a := startTuned(t, memory.New(memory.Config{}), func(c *AgentConfig) { c.Liveness = liveConfig("agent-a") })
	if _, err := a.CreateTopic(testCtx(t), topics.Create{Name: "orders", Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(a, HTTPConfig{})
	a.Close()
	id := base64.StdEncoding.EncodeToString(producerA[:])
	for procedure := range calls {
		body := `{"topic":"orders"}`
		switch path.Base(procedure) {
		case "Produce":
			body = `{"topic":"orders","producerId":"` + id + `","records":[{}]}`
		case "CommitOffset", "FetchOffset":
			body = `{"topic":"orders","group":"billing"}`
		case "CreateTopic", "AlterTopic", "DescribeTopic":
			body = `{"name":"orders","partitions":2}`
		}
		req := httptest.NewRequestWithContext(testCtx(t), http.MethodPost, procedure, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		// Who it is, it still knows.
		if known := path.Base(procedure) == "DescribeAgent"; known != (rec.Code == http.StatusOK && strings.Contains(rec.Body.String(), "agent-a")) || !known && !strings.Contains(rec.Body.String(), "agent is shutting down") {
			t.Errorf("%s: %d %s", procedure, rec.Code, rec.Body)
		}
	}
}

func TestBearerTokens(t *testing.T) {
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{Tokens: everything(t, "t0ken", "other")})
	ctx := testCtx(t)
	call := func(token string) error {
		req := connect.NewRequest(&pipberryv1.ListTopicsRequest{})
		if token != "" {
			req.Header().Set("Authorization", "Bearer "+token)
		}
		_, err := sv.client().ListTopics(ctx, req)
		return err
	}
	for _, bad := range []string{"", "t0ke", "t0kenx", "Bearer t0ken"} {
		err := call(bad)
		var ce *connect.Error
		if connect.CodeOf(err) != connect.CodeUnauthenticated || !errors.As(err, &ce) || ce.Meta().Get(AgentHeader) != "agent-a" {
			t.Errorf("token %q: %v", bad, err)
		}
	}
	for _, good := range []string{"t0ken", "other"} {
		if err := call(good); err != nil {
			t.Errorf("token %q: %v", good, err)
		}
	}
	if code, _, _ := post(t, sv.url, "ListTopics", `{}`, http.Header{"Authorization": {"Bearer other"}}); code != 200 {
		t.Fatalf("json with a token: %d", code)
	}
	if code, out, _ := post(t, sv.url, "ListTopics", `{}`, nil); code != 401 || out["code"] != "unauthenticated" {
		t.Fatalf("json without a token: %d %v", code, out)
	}
	res, err := http.Get(sv.url + "/healthz")
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("healthz %v %v", res, err)
	}
	res.Body.Close()
}

// The round trip across restarts: a new agent over the same bucket serves
// everything the old one acknowledged.
func TestProduceAndFetchAcrossRestarts(t *testing.T) {
	s := memory.New(memory.Config{})
	ctx := testCtx(t)
	var acked []uint64
	for round := range 3 {
		sv := serve(t, s, HTTPConfig{})
		c := sv.client()
		if round == 0 {
			if _, err := c.CreateTopic(ctx, connect.NewRequest(&pipberryv1.CreateTopicRequest{Name: "orders", Partitions: 1})); err != nil {
				t.Fatal(err)
			}
		}
		res, err := c.Produce(ctx, connect.NewRequest(&pipberryv1.ProduceRequest{Topic: "orders", ProducerId: producerA[:], Sequence: uint64(round), Records: []*pipberryv1.Record{{Value: []byte{byte(round)}}}}))
		if err != nil || res.Msg.Result != pipberryv1.Result_RESULT_COMMITTED {
			t.Fatalf("round %d: %+v %v", round, res, err)
		}
		acked = append(acked, res.Msg.FirstOffset)
		got, err := c.Fetch(ctx, connect.NewRequest(&pipberryv1.FetchRequest{Topic: "orders", Mode: pipberryv1.ReadMode_READ_MODE_FRESH}))
		if err != nil || len(got.Msg.Records) != round+1 {
			t.Fatalf("round %d fetched %+v %v", round, got, err)
		}
		for i, r := range got.Msg.Records {
			if r.Offset != acked[i] || !bytes.Equal(r.Value, []byte{byte(i)}) {
				t.Fatalf("round %d record %d: %+v", round, i, r)
			}
		}
		sv.srv.Close()
		sv.agent.Close()
	}
}

func TestServerSpeaksH2CAndHTTP1(t *testing.T) {
	a := startAgent(t, memory.New(memory.Config{}), "agent-a")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewHTTPServer(ln.Addr().String(), NewHandler(a, HTTPConfig{}), nil, slog.New(slog.DiscardHandler))
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	base := "http://" + ln.Addr().String()
	for _, hc := range []*http.Client{h2c(), http.DefaultClient} {
		c := pipberryv1connect.NewLogServiceClient(hc, base, connect.WithGRPC())
		if hc == http.DefaultClient {
			c = pipberryv1connect.NewLogServiceClient(hc, base)
		}
		if _, err := c.DescribeAgent(testCtx(t), connect.NewRequest(&pipberryv1.DescribeAgentRequest{})); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOwnershipCallsCarryTheirOutcomeInTheBody(t *testing.T) {
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{})
	ctx := testCtx(t)
	c := sv.client()
	if _, err := c.CreateTopic(ctx, connect.NewRequest(&pipberryv1.CreateTopicRequest{Name: "orders", Partitions: 1})); err != nil {
		t.Fatal(err)
	}
	take, err := c.TakeOverPartition(ctx, connect.NewRequest(&pipberryv1.TakeOverPartitionRequest{Topic: "orders"}))
	if err != nil || take.Msg.Result != pipberryv1.Result_RESULT_OK || take.Msg.Owner != "agent-a" || take.Msg.Epoch != 1 || take.Msg.CommitGroup != "orders.g0" {
		t.Fatalf("takeover %+v %v", take.Msg, err)
	}
	bad, err := c.HandOffPartition(ctx, connect.NewRequest(&pipberryv1.HandOffPartitionRequest{Topic: "orders", Successor: "a/b", Force: true}))
	if err != nil || bad.Msg.Result != pipberryv1.Result_RESULT_INVALID_REQUEST || bad.Msg.Reason == "" {
		t.Fatalf("bad successor %+v %v", bad.Msg, err)
	}
	hand, err := c.HandOffPartition(ctx, connect.NewRequest(&pipberryv1.HandOffPartitionRequest{Topic: "orders", Successor: "agent-b", Force: true}))
	if err != nil || hand.Msg.Result != pipberryv1.Result_RESULT_OK || hand.Msg.Owner != "agent-b" || hand.Msg.Epoch != 1 {
		t.Fatalf("handoff %+v %v", hand.Msg, err)
	}
	desc, err := c.DescribePartition(ctx, connect.NewRequest(&pipberryv1.DescribePartitionRequest{Topic: "orders"}))
	if err != nil || !desc.Msg.Sealed || desc.Msg.Successor != "agent-b" || desc.Msg.HeadGeneration != 2 {
		t.Fatalf("describe %+v %v", desc.Msg, err)
	}
	missing, err := c.TakeOverPartition(ctx, connect.NewRequest(&pipberryv1.TakeOverPartitionRequest{Topic: "nope"}))
	if err != nil || missing.Msg.Result != pipberryv1.Result_RESULT_TOPIC_NOT_FOUND {
		t.Fatalf("missing topic %+v %v", missing.Msg, err)
	}
	again, err := c.HandOffPartition(ctx, connect.NewRequest(&pipberryv1.HandOffPartitionRequest{Topic: "orders", Successor: "agent-b"}))
	if err != nil || again.Msg.Result != pipberryv1.Result_RESULT_NOT_OWNER || again.Msg.Owner != "agent-b" {
		t.Fatalf("handoff after the seal %+v %v", again.Msg, err)
	}
}
