package server

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/runtime"
)

// CommitOffset puts a consumer group at an offset. The log has to reach that
// far, which this agent's reader of the partition knows or finds out.
func (a *Agent) CommitOffset(ctx context.Context, c offsets.Commit) (offsets.Result, error) {
	rev, err := a.offsetTopic(ctx, c.Chain)
	if err != nil {
		return refusedOffset(err)
	}
	if c.Offset > 0 {
		rd, err := a.reader(rev.Group(c.Chain.Partition), producerRules(rev))
		if err != nil {
			return refusedOffset(err)
		}
		out, err := rd.Call(ctx, reader.Reach{Ref: format.PartitionRef{Topic: c.Chain.Topic, Partition: c.Chain.Partition}, Offset: c.Offset})
		if err != nil {
			return refusedOffset(err)
		}
		if res := out.(reader.Result); res.Code != core.OK {
			return offsets.Result{Code: res.Code, Reason: res.Reason}, nil
		}
	}
	out, err := a.offsets.Call(ctx, c)
	if errors.Is(err, runtime.ErrClosed) {
		// The commit may already be on its way to the store.
		return offsets.Result{Code: core.UnknownResult, Reason: "agent is shutting down"}, nil
	}
	if err != nil {
		return refusedOffset(err)
	}
	return out.(offsets.Result), nil
}

// FetchOffset reads where a consumer group is in a partition.
func (a *Agent) FetchOffset(ctx context.Context, chain format.OffsetChain) (offsets.Result, error) {
	if _, err := a.offsetTopic(ctx, chain); err != nil {
		return refusedOffset(err)
	}
	out, err := a.offsets.Call(ctx, offsets.Read{Chain: chain})
	if err != nil {
		return refusedOffset(err)
	}
	return out.(offsets.Result), nil
}

func (a *Agent) offsetTopic(ctx context.Context, chain format.OffsetChain) (*format.TopicRevision, error) {
	if err := chain.Validate(); err != nil {
		return nil, &Refusal{Code: core.InvalidRequest, Reason: err.Error()}
	}
	return a.topicFor(ctx, chain.Topic, chain.Partition)
}

// refusedOffset turns what stopped a request before it could change
// anything into its answer, if there is one.
func refusedOffset(err error) (offsets.Result, error) {
	if r, ok := asRefusal(err); ok {
		return offsets.Result{Code: r.Code, Reason: r.Reason}, nil
	}
	if code, why, ok := runtimeRefusal(err); ok {
		return offsets.Result{Code: code, Reason: why}, nil
	}
	return offsets.Result{}, err
}

func (s service) CommitOffset(ctx context.Context, req *connect.Request[pipberryv1.CommitOffsetRequest]) (*connect.Response[pipberryv1.CommitOffsetResponse], error) {
	m := req.Msg
	res, err := s.a.CommitOffset(ctx, offsets.Commit{
		Chain: format.OffsetChain{Group: m.Group, Topic: m.Topic, Partition: m.Partition}, Offset: m.Offset, Member: m.Member, Metadata: m.Metadata, On: m.OnGeneration,
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pipberryv1.CommitOffsetResponse{Result: ResultOf(res.Code), Committed: committedOffset(res.Commit), Reason: res.Reason}), nil
}

func (s service) FetchOffset(ctx context.Context, req *connect.Request[pipberryv1.FetchOffsetRequest]) (*connect.Response[pipberryv1.FetchOffsetResponse], error) {
	m := req.Msg
	res, err := s.a.FetchOffset(ctx, format.OffsetChain{Group: m.Group, Topic: m.Topic, Partition: m.Partition})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pipberryv1.FetchOffsetResponse{Result: ResultOf(res.Code), Committed: committedOffset(res.Commit), Reason: res.Reason}), nil
}

func committedOffset(c *format.OffsetCommit) *pipberryv1.CommittedOffset {
	if c == nil {
		return nil
	}
	return &pipberryv1.CommittedOffset{Offset: c.Offset, Generation: c.Gen, Member: c.Member, Metadata: c.Metadata, Agent: c.Agent, CreatedMs: c.CreatedMs}
}
