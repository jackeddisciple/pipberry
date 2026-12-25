package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel/propagation"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
)

// service maps the wire API onto the agent. Produce and Fetch carry every
// protocol outcome in the response; admin calls use Connect error codes.
type service struct {
	a *Agent
	// fwd is nil unless the agent passes produces on to their owner.
	fwd *forwarder
}

var _ pipberryv1connect.LogServiceHandler = service{}

func (s service) Produce(ctx context.Context, req *connect.Request[pipberryv1.ProduceRequest]) (*connect.Response[pipberryv1.ProduceResponse], error) {
	m := req.Msg
	if len(m.ProducerId) != len(format.UUID{}) {
		return connect.NewResponse(&pipberryv1.ProduceResponse{Result: ResultOf(core.InvalidRequest), Reason: "producer_id must be 16 bytes"}), nil
	}
	p := writer.Produce{Topic: m.Topic, Partition: m.Partition, Producer: format.UUID(m.ProducerId), Seq: m.Sequence, Records: make([]format.Record, len(m.Records))}
	for i, r := range m.Records {
		p.Records[i] = format.Record{Key: r.Key, Value: r.Value, Headers: headersIn(r.Headers)}
	}
	res, endpoint, err := s.a.route(traceContext.Extract(ctx, propagation.HeaderCarrier(req.Header())), p)
	if err != nil {
		return nil, err
	}
	if s.fwd != nil && res.Code == core.NotOwner && endpoint != "" && res.Owner != s.a.ID() && req.Header().Get(ForwardedHeader) == "" {
		return s.fwd.produce(ctx, res.Owner, endpoint, req)
	}
	return connect.NewResponse(&pipberryv1.ProduceResponse{
		Result: ResultOf(res.Code), FirstOffset: res.Offsets.First, LastOffset: res.Offsets.Last,
		OwnerHint: res.Owner, OwnerEndpoint: endpoint, Reason: res.Reason, OutOfWindow: res.OutOfWindow,
	}), nil
}

func (s service) Fetch(ctx context.Context, req *connect.Request[pipberryv1.FetchRequest]) (*connect.Response[pipberryv1.FetchResponse], error) {
	m := req.Msg
	f := reader.Fetch{Topic: m.Topic, Partition: m.Partition, Offset: m.Offset, MaxBytes: int(m.MaxBytes), MaxWait: time.Duration(m.MaxWaitMs) * time.Millisecond}
	switch m.Mode {
	case pipberryv1.ReadMode_READ_MODE_UNSPECIFIED, pipberryv1.ReadMode_READ_MODE_CACHED:
		f.Mode = reader.Cached
	case pipberryv1.ReadMode_READ_MODE_FRESH:
		f.Mode = reader.Fresh
	default:
		return connect.NewResponse(&pipberryv1.FetchResponse{Result: ResultOf(core.InvalidRequest), Reason: fmt.Sprintf("unknown read mode %d", m.Mode)}), nil
	}
	res, err := s.a.Fetch(ctx, f)
	if err != nil {
		return nil, err
	}
	out := &pipberryv1.FetchResponse{Result: ResultOf(res.Code), HighWatermark: res.HighWatermark, LogStart: res.LogStart, Reason: res.Reason}
	out.Records = make([]*pipberryv1.FetchedRecord, len(res.Records))
	for i, r := range res.Records {
		out.Records[i] = &pipberryv1.FetchedRecord{Offset: r.Offset, TimestampMs: r.TimestampMs, Key: r.Key, Value: r.Value, Headers: headersOut(r.Headers)}
	}
	return connect.NewResponse(out), nil
}

func (s service) CreateTopic(ctx context.Context, req *connect.Request[pipberryv1.CreateTopicRequest]) (*connect.Response[pipberryv1.CreateTopicResponse], error) {
	m := req.Msg
	res, err := s.a.CreateTopic(ctx, topics.Create{Name: m.Name, Partitions: m.Partitions, CGSize: m.CgSize, RetentionMs: m.RetentionMs, RetentionBytes: m.RetentionBytes, MaxRecordBytes: m.MaxRecordBytes})
	if err := topicError(res, err); err != nil {
		return nil, err
	}
	return connect.NewResponse(&pipberryv1.CreateTopicResponse{Topic: TopicConfigOf(res.Topic), Created: res.Changed}), nil
}

func (s service) AlterTopic(ctx context.Context, req *connect.Request[pipberryv1.AlterTopicRequest]) (*connect.Response[pipberryv1.AlterTopicResponse], error) {
	m := req.Msg
	res, err := s.a.AlterTopic(ctx, topics.Alter{Name: m.Name, Partitions: m.Partitions, RetentionMs: m.RetentionMs, RetentionBytes: m.RetentionBytes, MaxRecordBytes: m.MaxRecordBytes, IfRev: m.IfRevision})
	if err := topicError(res, err); err != nil {
		return nil, err
	}
	return connect.NewResponse(&pipberryv1.AlterTopicResponse{Topic: TopicConfigOf(res.Topic), Changed: res.Changed}), nil
}

func (s service) DescribeTopic(ctx context.Context, req *connect.Request[pipberryv1.DescribeTopicRequest]) (*connect.Response[pipberryv1.DescribeTopicResponse], error) {
	res, err := s.a.DescribeTopic(ctx, req.Msg.Name)
	if err := topicError(res, err); err != nil {
		return nil, err
	}
	return connect.NewResponse(&pipberryv1.DescribeTopicResponse{Topic: TopicConfigOf(res.Topic)}), nil
}

func (s service) ListTopics(ctx context.Context, _ *connect.Request[pipberryv1.ListTopicsRequest]) (*connect.Response[pipberryv1.ListTopicsResponse], error) {
	res, err := s.a.ListTopics(ctx)
	if err := topicError(res, err); err != nil {
		return nil, err
	}
	out := &pipberryv1.ListTopicsResponse{}
	for _, t := range res.Topics {
		out.Topics = append(out.Topics, TopicConfigOf(t))
	}
	return connect.NewResponse(out), nil
}

func (s service) DescribePartition(ctx context.Context, req *connect.Request[pipberryv1.DescribePartitionRequest]) (*connect.Response[pipberryv1.DescribePartitionResponse], error) {
	info, refused, err := s.a.DescribePartition(ctx, req.Msg.Topic, req.Msg.Partition)
	if err != nil {
		return nil, err
	}
	if refused != nil {
		code := connect.CodeUnavailable
		switch refused.Code {
		case core.TopicNotFound:
			code = connect.CodeNotFound
		case core.InvalidRequest:
			code = connect.CodeInvalidArgument
		default:
		}
		return nil, connect.NewError(code, errors.New(refused.Reason))
	}
	return connect.NewResponse(&pipberryv1.DescribePartitionResponse{
		Topic: info.Topic, Partition: info.Partition, CommitGroup: info.CG, Owner: info.Owner, Epoch: info.Epoch,
		HeadGeneration: info.Head, NextOffset: info.Next, LogStart: info.LogStart, Sealed: info.Sealed, State: info.State, Reason: info.Reason,
		Successor: info.Successor, CheckpointGeneration: info.Checkpoint,
	}), nil
}

func (s service) TakeOverPartition(ctx context.Context, req *connect.Request[pipberryv1.TakeOverPartitionRequest]) (*connect.Response[pipberryv1.TakeOverPartitionResponse], error) {
	res, cg, err := s.a.TakeOver(ctx, req.Msg.Topic, req.Msg.Partition)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pipberryv1.TakeOverPartitionResponse{Result: ResultOf(res.Code), Owner: res.Owner, Epoch: res.Epoch, CommitGroup: cg, Reason: res.Reason}), nil
}

func (s service) HandOffPartition(ctx context.Context, req *connect.Request[pipberryv1.HandOffPartitionRequest]) (*connect.Response[pipberryv1.HandOffPartitionResponse], error) {
	m := req.Msg
	res, cg, err := s.a.HandOff(ctx, m.Topic, m.Partition, m.Successor, m.Force)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pipberryv1.HandOffPartitionResponse{Result: ResultOf(res.Code), Owner: res.Owner, Epoch: res.Epoch, CommitGroup: cg, Reason: res.Reason}), nil
}

func (s service) DescribeAgent(context.Context, *connect.Request[pipberryv1.DescribeAgentRequest]) (*connect.Response[pipberryv1.DescribeAgentResponse], error) {
	return connect.NewResponse(&pipberryv1.DescribeAgentResponse{AgentId: s.a.ID(), Cluster: s.a.Cluster(), Version: s.a.Version(), Mode: Mode}), nil
}

func (s service) DescribeCluster(ctx context.Context, _ *connect.Request[pipberryv1.DescribeClusterRequest]) (*connect.Response[pipberryv1.DescribeClusterResponse], error) {
	v, err := s.a.Members(ctx)
	if err != nil {
		return nil, err
	}
	out := &pipberryv1.DescribeClusterResponse{Cluster: s.a.Cluster()}
	for _, m := range v.Agents {
		w := &pipberryv1.ClusterAgent{AgentId: m.Agent, Endpoint: m.Endpoint, State: agentStates[m.State]}
		for _, g := range m.Owned {
			w.OwnedGroups = append(w.OwnedGroups, &pipberryv1.OwnedGroup{CommitGroup: g.CG, Epoch: g.Epoch})
		}
		out.Agents = append(out.Agents, w)
	}
	return connect.NewResponse(out), nil
}

var agentStates = map[liveness.State]pipberryv1.AgentState{
	liveness.Live:    pipberryv1.AgentState_AGENT_STATE_LIVE,
	liveness.Leaving: pipberryv1.AgentState_AGENT_STATE_LEAVING,
	liveness.Dead:    pipberryv1.AgentState_AGENT_STATE_DEAD,
}

func topicError(res topics.Result, err error) error {
	if err != nil {
		return err
	}
	code := connect.CodeUnavailable
	switch res.Outcome {
	case topics.OK:
		return nil
	case topics.Invalid:
		code = connect.CodeInvalidArgument
	case topics.Exists:
		code = connect.CodeAlreadyExists
	case topics.NotFound:
		code = connect.CodeNotFound
	case topics.Conflict:
		code = connect.CodeAborted
	case topics.Unknown:
		code = connect.CodeUnknown
	case topics.Unavailable:
	}
	return connect.NewError(code, fmt.Errorf("%s", res.Reason))
}

// TopicConfigOf is the wire form of a revision.
func TopicConfigOf(r *format.TopicRevision) *pipberryv1.TopicConfig {
	if r == nil {
		return nil
	}
	return &pipberryv1.TopicConfig{
		Name: r.Topic, TopicId: r.TopicID, Revision: r.Rev, Partitions: r.Partitions, CgSize: r.CGSize,
		RetentionMs: r.RetentionMs, RetentionBytes: r.RetentionBytes, MaxRecordBytes: r.MaxRecordBytes, CreatedMs: r.CreatedMs,
	}
}

func headersIn(hs []*pipberryv1.Header) []format.RecordHeader {
	if len(hs) == 0 {
		return nil
	}
	out := make([]format.RecordHeader, len(hs))
	for i, h := range hs {
		out[i] = format.RecordHeader{Key: h.Key, Value: h.Value}
	}
	return out
}

func headersOut(hs []format.RecordHeader) []*pipberryv1.Header {
	if len(hs) == 0 {
		return nil
	}
	out := make([]*pipberryv1.Header, len(hs))
	for i, h := range hs {
		out[i] = &pipberryv1.Header{Key: h.Key, Value: h.Value}
	}
	return out
}
