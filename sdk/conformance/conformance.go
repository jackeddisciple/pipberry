// Package conformance holds the shared SDK conformance vectors and a
// simulated agent to run them against. Every SDK runs every vector: send
// the steps, then hand the outcomes to Check.
package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"slices"
	"strconv"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/server"
)

const AgentHeader = "Pipberry-Agent"

// Error categories an SDK maps its errors to.
const (
	ErrUnknownResult      = "unknown_result"
	ErrOutOfOrderSequence = "out_of_order_sequence"
	ErrUnknownProducer    = "unknown_producer"
	ErrInvalid            = "invalid"
	ErrTopicNotFound      = "topic_not_found"
	ErrClosed             = "closed"
	ErrNotSent            = "not_sent"
	ErrOffsetOutOfRange   = "offset_out_of_range"
	ErrOverLimit          = "over_limit"
)

var categories = []string{ErrUnknownResult, ErrOutOfOrderSequence, ErrUnknownProducer, ErrInvalid, ErrTopicNotFound, ErrClosed, ErrNotSent, ErrOffsetOutOfRange, ErrOverLimit}

type Vector struct {
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Topic       Topic    `json:"topic"`
	Agents      []Agent  `json:"agents"`
	Producer    Producer `json:"producer"`
	Steps       []Step   `json:"steps"`
	Expect      Expect   `json:"expect"`
	file        string
}

type Topic struct {
	Name           string `json:"name"`
	Partitions     uint32 `json:"partitions"`
	MaxRecordBytes uint32 `json:"max_record_bytes,omitempty"`
}

// Agent is one simulated agent. Its produce requests, in arrival order,
// get Script's actions, then Default (pass if empty).
type Agent struct {
	ID      string   `json:"id"`
	Script  []Action `json:"script,omitempty"`
	Default string   `json:"default,omitempty"`
	// Undialled agents are left out of the URLs a client is given. It has
	// to learn about them from the others.
	Undialled bool `json:"undialled,omitempty"`
}

// Action is what an agent does with one produce request:
//
//	pass                 apply it and answer
//	drop                 apply nothing, fail the call (lost request)
//	commit_then_drop     apply it, fail the call (lost response)
//	unknown              apply nothing, answer UNKNOWN_RESULT
//	commit_then_unknown  apply it, answer UNKNOWN_RESULT
//	unavailable          apply nothing, answer UNAVAILABLE
//	not_owner            apply nothing, answer NOT_OWNER with Hint, and with
//	                     the hinted agent's endpoint if Endpoint is set
//	invalid, out_of_order, unknown_producer
//	                     apply nothing, answer that result
//	over_limit           apply nothing, fail the call with resource_exhausted
type Action struct {
	Action   string `json:"action"`
	Hint     string `json:"hint,omitempty"`
	Endpoint bool   `json:"endpoint,omitempty"`
	// RetryAfter goes with the error of a failed call, in seconds.
	RetryAfter int `json:"retry_after,omitempty"`
}

type Producer struct {
	RetryTimeoutMs int64 `json:"retry_timeout_ms,omitempty"`
}

// Step is one client action, or a trim by the agents. Records of one send
// are flushed as one batch.
type Step struct {
	Send *Send `json:"send,omitempty"`
	Trim *Trim `json:"trim,omitempty"`
	Read *Read `json:"read,omitempty"`
}

// Trim drops a partition's records below Before, as retention does.
type Trim struct {
	Partition uint32 `json:"partition"`
	Before    uint64 `json:"before"`
}

// Read has the named consumer return up to Records records, or all there
// are if that is 0. The first step to name a consumer starts it: at From,
// or at the beginning, and with OnTrimmed, "skip", "fail" or the default.
type Read struct {
	Consumer  string  `json:"consumer"`
	Partition uint32  `json:"partition"`
	From      *uint64 `json:"from,omitempty"`
	OnTrimmed string  `json:"on_trimmed,omitempty"`
	Records   int     `json:"records,omitempty"`
}

// ReadOutcome is what one read step returned: the records' offsets, how
// many the consumer has passed over so far, and the error that ended it.
type ReadOutcome struct {
	Offsets []uint64 `json:"offsets"`
	Skipped uint64   `json:"skipped,omitempty"`
	Error   string   `json:"error,omitempty"`
}

func (o ReadOutcome) String() string {
	return fmt.Sprintf("offsets %v, %d skipped, error %q", o.Offsets, o.Skipped, o.Error)
}

type Send struct {
	Partition uint32   `json:"partition"`
	Records   []Record `json:"records"`
}

type Record struct {
	Key     *string           `json:"key,omitempty"`
	Value   string            `json:"value"`
	Size    int               `json:"size,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

// Bytes returns the value, padded with 'x' to Size when set.
func (r Record) Bytes() []byte {
	v := []byte(r.Value)
	if len(v) < r.Size {
		v = append(v, bytes.Repeat([]byte{'x'}, r.Size-len(v))...)
	}
	return v
}

type Expect struct {
	Results  []Outcome           `json:"results"`
	Requests []Request           `json:"requests"`
	Log      map[string][]string `json:"log"`
	Reads    []ReadOutcome       `json:"reads,omitempty"`
}

// Outcome is one sent record's result: an offset, or an error category.
type Outcome struct {
	Offset *uint64 `json:"offset,omitempty"`
	Error  string  `json:"error,omitempty"`
}

func (o Outcome) String() string {
	if o.Error != "" {
		return "error " + o.Error
	}
	if o.Offset == nil {
		return "nothing"
	}
	return "offset " + strconv.FormatUint(*o.Offset, 10)
}

// Request is one produce request an agent received. SameAs names an
// earlier expected request whose message must be identical. Repeat
// matches one or more consecutive requests, for retry loops whose length
// depends on timing.
type Request struct {
	Agent     string `json:"agent"`
	Partition uint32 `json:"partition"`
	Sequence  uint64 `json:"sequence"`
	Records   int    `json:"records"`
	SameAs    *int   `json:"same_as,omitempty"`
	Repeat    bool   `json:"repeat,omitempty"`
}

func (r Request) String() string {
	return fmt.Sprintf("%s partition %d sequence %d with %d records", r.Agent, r.Partition, r.Sequence, r.Records)
}

// Load reads every vector in dir, sorted by file name.
func Load(dir string) ([]Vector, error) { return load(os.DirFS(dir), ".") }

func load(from fs.FS, dir string) ([]Vector, error) {
	names, err := fs.Glob(from, path.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	var out []Vector
	for _, f := range names {
		raw, err := fs.ReadFile(from, f)
		if err != nil {
			return nil, err
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		var v Vector
		if err := dec.Decode(&v); err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		if dec.More() {
			return nil, fmt.Errorf("%s: data after the vector", f)
		}
		v.file = path.Base(f)
		if err := v.validate(); err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no vectors in %s", dir)
	}
	return out, nil
}

func (v *Vector) validate() error {
	sent, reads := 0, 0
	for i, s := range v.Steps {
		switch {
		case s.Send != nil && s.Trim == nil && s.Read == nil && len(s.Send.Records) > 0:
			sent += len(s.Send.Records)
		case s.Trim != nil && s.Send == nil && s.Read == nil:
		case s.Read != nil && s.Send == nil && s.Trim == nil && s.Read.Consumer != "" && slices.Contains([]string{"", "skip", "fail"}, s.Read.OnTrimmed):
			reads++
		default:
			return fmt.Errorf("step %d must send records, trim or read", i)
		}
	}
	switch {
	case v.Name == "" || v.Description == "":
		return errors.New("name and description are required")
	case v.Name+".json" != v.file:
		return fmt.Errorf("name %q does not match the file name", v.Name)
	case len(v.Agents) == 0 || v.Topic.Partitions == 0:
		return errors.New("at least one agent and one partition")
	case v.Agents[0].Undialled:
		return errors.New("the client needs the first agent to start from")
	case len(v.Expect.Results) != sent:
		return fmt.Errorf("%d results expected for %d records", len(v.Expect.Results), sent)
	case len(v.Expect.Reads) != reads:
		return fmt.Errorf("%d reads expected of %d", len(v.Expect.Reads), reads)
	}
	for i, r := range v.Expect.Results {
		if (r.Offset == nil) == (r.Error == "") || r.Error != "" && !slices.Contains(categories, r.Error) {
			return fmt.Errorf("result %d: want an offset or one of the errors %v", i, categories)
		}
	}
	for i, r := range v.Expect.Requests {
		if r.SameAs != nil && (*r.SameAs < 0 || *r.SameAs >= i) {
			return fmt.Errorf("request %d: same_as must name an earlier request", i)
		}
	}
	return nil
}

// Cluster is the simulated agents of one vector, sharing one log.
type Cluster struct {
	v       Vector
	servers []*httptest.Server

	mu       sync.Mutex
	log      map[uint32][][]byte
	starts   map[uint32]uint64
	table    map[producer.Key]*producer.Entry
	seen     []seen
	arrivals map[string]int
}

type seen struct {
	agent string
	req   *pipberryv1.ProduceRequest
	at    time.Time
	// after is how long the client was told to wait before it asks again.
	after time.Duration
}

func Start(v Vector) *Cluster {
	c := &Cluster{v: v, log: map[uint32][][]byte{}, starts: map[uint32]uint64{}, table: map[producer.Key]*producer.Entry{}, arrivals: map[string]int{}}
	for _, a := range v.Agents {
		path, h := pipberryv1connect.NewLogServiceHandler(&agent{c: c, a: a}, connect.WithInterceptors(stamp(a.ID)))
		mux := http.NewServeMux()
		mux.Handle(path, h)
		srv := httptest.NewUnstartedServer(server.CORS([]string{"*"}, mux))
		srv.Config.Protocols = new(http.Protocols)
		srv.Config.Protocols.SetHTTP1(true)
		srv.Config.Protocols.SetUnencryptedHTTP2(true)
		srv.Start()
		c.servers = append(c.servers, srv)
	}
	return c
}

// URLs lists the agents in dial order: the first, then the rest as extra
// endpoints.
func (c *Cluster) URLs() []string {
	var out []string
	for i, s := range c.servers {
		if !c.v.Agents[i].Undialled {
			out = append(out, s.URL)
		}
	}
	return out
}

func (c *Cluster) urlOf(id string) string {
	for i, a := range c.v.Agents {
		if a.ID == id {
			return c.servers[i].URL
		}
	}
	return ""
}

func (c *Cluster) Close() {
	for _, s := range c.servers {
		s.Close()
	}
}

// Trim moves a partition's log start, as an owner enforcing retention does.
func (c *Cluster) Trim(t Trim) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.starts[t.Partition] = max(c.starts[t.Partition], min(t.Before, uint64(len(c.log[t.Partition]))))
}

// Check compares what happened with the vector's expectations and returns
// every difference.
func (c *Cluster) Check(results []Outcome, reads ...ReadOutcome) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var diffs []string
	want := c.v.Expect
	for i := range max(len(results), len(want.Results)) {
		var got, exp Outcome
		if i < len(results) {
			got = results[i]
		}
		if i < len(want.Results) {
			exp = want.Results[i]
		}
		if got.String() != exp.String() {
			diffs = append(diffs, fmt.Sprintf("record %d: got %s, want %s", i, got, exp))
		}
	}
	for i := range max(len(reads), len(want.Reads)) {
		var got, exp ReadOutcome
		if i < len(reads) {
			got = reads[i]
		}
		if i < len(want.Reads) {
			exp = want.Reads[i]
		}
		if got.String() != exp.String() {
			diffs = append(diffs, fmt.Sprintf("read %d: got %s, want %s", i, got, exp))
		}
	}
	diffs = append(diffs, c.matchRequests(want.Requests)...)
	parts := make([]uint32, 0, len(c.log))
	for p := range c.log {
		parts = append(parts, p)
	}
	for p := range want.Log {
		n, err := strconv.ParseUint(p, 10, 32)
		if err != nil {
			diffs = append(diffs, fmt.Sprintf("log key %q is not a partition", p))
			continue
		}
		if !slices.Contains(parts, uint32(n)) {
			parts = append(parts, uint32(n))
		}
	}
	slices.Sort(parts)
	for _, p := range parts {
		var got []string
		for _, v := range c.log[p] {
			got = append(got, string(v))
		}
		if exp := want.Log[strconv.FormatUint(uint64(p), 10)]; !slices.Equal(got, exp) {
			diffs = append(diffs, fmt.Sprintf("partition %d log: got %q, want %q", p, got, exp))
		}
	}
	return diffs
}

// matchRequests walks the expected requests over the ones seen. first[i]
// is the index of the first seen request matched by expected request i.
func (c *Cluster) matchRequests(want []Request) []string {
	var diffs []string
	first := make([]int, len(want))
	j := 0
	for i, w := range want {
		first[i] = j
		matched := 0
		for j < len(c.seen) && (matched == 0 || w.Repeat) {
			s := c.seen[j]
			got := Request{Agent: s.agent, Partition: s.req.Partition, Sequence: s.req.Sequence, Records: len(s.req.Records)}
			if got.String() != w.String() {
				if matched == 0 {
					diffs = append(diffs, fmt.Sprintf("request %d: got %s, want %s", j, got, w))
					j++
					matched++
				}
				break
			}
			if w.SameAs != nil && !proto.Equal(s.req, c.seen[first[*w.SameAs]].req) {
				diffs = append(diffs, fmt.Sprintf("request %d differs from request %d: a retry must resend identical bytes", j, first[*w.SameAs]))
			}
			// Timers may be a little early.
			if j > 0 && w.SameAs != nil {
				if told, waited := c.seen[j-1].after, s.at.Sub(c.seen[j-1].at); waited < told-5*time.Millisecond {
					diffs = append(diffs, fmt.Sprintf("request %d came after %v, and was told to wait for %v", j, waited, told))
				}
			}
			j++
			matched++
		}
		if matched == 0 {
			diffs = append(diffs, fmt.Sprintf("expected request %d never arrived: %s", i, w))
		}
	}
	for ; j < len(c.seen); j++ {
		s := c.seen[j]
		diffs = append(diffs, fmt.Sprintf("request %d was not expected: %s", j, Request{Agent: s.agent, Partition: s.req.Partition, Sequence: s.req.Sequence, Records: len(s.req.Records)}))
	}
	return diffs
}

func stamp(id string) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			res, err := next(ctx, req)
			var ce *connect.Error
			if errors.As(err, &ce) {
				ce.Meta().Set(AgentHeader, id)
			} else if err == nil {
				res.Header().Set(AgentHeader, id)
			}
			return res, err
		}
	}
}

type agent struct {
	pipberryv1connect.UnimplementedLogServiceHandler
	c *Cluster
	a Agent
}

func (g *agent) DescribeAgent(context.Context, *connect.Request[pipberryv1.DescribeAgentRequest]) (*connect.Response[pipberryv1.DescribeAgentResponse], error) {
	return connect.NewResponse(&pipberryv1.DescribeAgentResponse{AgentId: g.a.ID, Cluster: "conformance", Version: "vectors", Mode: "simulated"}), nil
}

func (g *agent) DescribeTopic(_ context.Context, req *connect.Request[pipberryv1.DescribeTopicRequest]) (*connect.Response[pipberryv1.DescribeTopicResponse], error) {
	t := g.c.v.Topic
	if req.Msg.Name != t.Name {
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("topic %s not found", req.Msg.Name))
	}
	return connect.NewResponse(&pipberryv1.DescribeTopicResponse{Topic: &pipberryv1.TopicConfig{Name: t.Name, Revision: 1, Partitions: t.Partitions, CgSize: 1, MaxRecordBytes: t.MaxRecordBytes}}), nil
}

// Fetch answers one record at a time, so that a trim can come between any
// two of them.
func (g *agent) Fetch(_ context.Context, req *connect.Request[pipberryv1.FetchRequest]) (*connect.Response[pipberryv1.FetchResponse], error) {
	c, m := g.c, req.Msg
	c.mu.Lock()
	defer c.mu.Unlock()
	if m.Topic != c.v.Topic.Name || m.Partition >= c.v.Topic.Partitions {
		return connect.NewResponse(&pipberryv1.FetchResponse{Result: pipberryv1.Result_RESULT_TOPIC_NOT_FOUND}), nil
	}
	log := c.log[m.Partition]
	res := &pipberryv1.FetchResponse{Result: pipberryv1.Result_RESULT_OK, HighWatermark: uint64(len(log)), LogStart: c.starts[m.Partition]}
	switch {
	case m.Offset < res.LogStart:
		res.Result = pipberryv1.Result_RESULT_OFFSET_OUT_OF_RANGE
	case m.Offset < res.HighWatermark:
		res.Records = []*pipberryv1.FetchedRecord{{Offset: m.Offset, Value: log[m.Offset]}}
	}
	return connect.NewResponse(res), nil
}

func (g *agent) Produce(_ context.Context, req *connect.Request[pipberryv1.ProduceRequest]) (*connect.Response[pipberryv1.ProduceResponse], error) {
	c := g.c
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.arrivals[g.a.ID]
	c.arrivals[g.a.ID] = n + 1
	act := Action{Action: g.a.Default}
	if n < len(g.a.Script) {
		act = g.a.Script[n]
	}
	now := seen{agent: g.a.ID, req: proto.Clone(req.Msg).(*pipberryv1.ProduceRequest), at: time.Now()}
	if act.Action == "over_limit" {
		now.after = time.Duration(act.RetryAfter) * time.Second
	}
	c.seen = append(c.seen, now)
	fail := func(code connect.Code, why string) error {
		no := connect.NewError(code, errors.New("simulated: "+why))
		if act.RetryAfter > 0 {
			no.Meta().Set("Retry-After", strconv.Itoa(act.RetryAfter))
		}
		return no
	}
	answer := func(r pipberryv1.Result, why string) (*connect.Response[pipberryv1.ProduceResponse], error) {
		return connect.NewResponse(&pipberryv1.ProduceResponse{Result: r, Reason: "simulated: " + why, OwnerHint: act.Hint}), nil
	}
	switch act.Action {
	case "", "pass":
		return connect.NewResponse(c.apply(req.Msg)), nil
	case "drop":
		return nil, fail(connect.CodeUnavailable, "connection reset")
	case "commit_then_drop":
		c.apply(req.Msg)
		return nil, fail(connect.CodeUnavailable, "connection reset")
	case "unknown":
		return answer(pipberryv1.Result_RESULT_UNKNOWN_RESULT, "unknown")
	case "commit_then_unknown":
		c.apply(req.Msg)
		return answer(pipberryv1.Result_RESULT_UNKNOWN_RESULT, "committed, reply unknown")
	case "unavailable":
		return answer(pipberryv1.Result_RESULT_UNAVAILABLE, "unavailable")
	case "not_owner":
		res, err := answer(pipberryv1.Result_RESULT_NOT_OWNER, "not owner")
		if act.Endpoint {
			res.Msg.OwnerEndpoint = c.urlOf(act.Hint)
		}
		return res, err
	case "invalid":
		return answer(pipberryv1.Result_RESULT_INVALID_REQUEST, "invalid")
	case "out_of_order":
		return answer(pipberryv1.Result_RESULT_OUT_OF_ORDER_SEQUENCE, "out of order")
	case "unknown_producer":
		return answer(pipberryv1.Result_RESULT_UNKNOWN_PRODUCER, "unknown producer")
	case "over_limit":
		return nil, fail(connect.CodeResourceExhausted, "over the limit")
	}
	return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("vector %s: unknown action %q", c.v.Name, act.Action))
}

// apply decides the batch the way the engine's producer table does. Holds
// c.mu.
func (c *Cluster) apply(req *pipberryv1.ProduceRequest) *pipberryv1.ProduceResponse {
	t := c.v.Topic
	if req.Topic != t.Name || req.Partition >= t.Partitions {
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_TOPIC_NOT_FOUND}
	}
	for _, r := range req.Records {
		rec := format.Record{Key: r.Key, Value: r.Value}
		for _, h := range r.Headers {
			rec.Headers = append(rec.Headers, format.RecordHeader{Key: h.Key, Value: h.Value})
		}
		if t.MaxRecordBytes > 0 && writer.RecordSize(&rec) > int(t.MaxRecordBytes) {
			return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_INVALID_REQUEST, Reason: "record too large"}
		}
	}
	if len(req.ProducerId) != 16 || len(req.Records) == 0 {
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_INVALID_REQUEST}
	}
	k := producer.Key{Part: format.PartitionRef{Topic: req.Topic, Partition: req.Partition}, ID: format.UUID(req.ProducerId)}
	e := c.table[k]
	d := producer.Decide(e, req.Sequence)
	switch d.Verdict {
	case producer.Accept:
		first := uint64(len(c.log[req.Partition]))
		for _, r := range req.Records {
			c.log[req.Partition] = append(c.log[req.Partition], r.Value)
		}
		b := producer.Batch{Seq: req.Sequence, First: first, Last: first + uint64(len(req.Records)) - 1}
		next := &producer.Entry{LastSeq: req.Sequence}
		if e != nil {
			next.Recent = append(next.Recent, e.Recent...)
		}
		next.Recent = append(next.Recent, b)
		if len(next.Recent) > producer.DefaultWindow {
			next.Recent = next.Recent[len(next.Recent)-producer.DefaultWindow:]
		}
		c.table[k] = next
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_COMMITTED, FirstOffset: b.First, LastOffset: b.Last}
	case producer.Duplicate:
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_DUPLICATE, FirstOffset: d.Original.First, LastOffset: d.Original.Last}
	case producer.DuplicateOutOfWindow:
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_DUPLICATE, OutOfWindow: true}
	case producer.OutOfOrderSequence:
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_OUT_OF_ORDER_SEQUENCE}
	default:
		return &pipberryv1.ProduceResponse{Result: pipberryv1.Result_RESULT_UNKNOWN_PRODUCER}
	}
}
