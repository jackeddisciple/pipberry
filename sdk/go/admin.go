package pipberry

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
)

// TopicSpec configures a new topic. Zero values take the agent's defaults.
type TopicSpec struct {
	Partitions     uint32
	CGSize         uint32
	RetentionMs    int64
	RetentionBytes int64
	MaxRecordBytes uint32
}

// TopicChange alters a topic; nil fields stay as they are. Values are
// absolute, so repeating a change is harmless.
type TopicChange struct {
	Partitions     *uint32
	RetentionMs    *int64
	RetentionBytes *int64
	MaxRecordBytes *uint32
	// IfRevision applies the change on top of that revision or not at all
	// (ErrConflict). Zero alters whatever revision is current.
	IfRevision uint64
}

type Topic struct {
	Name           string    `json:"name"`
	ID             string    `json:"topic_id"`
	Revision       uint64    `json:"revision"`
	Partitions     uint32    `json:"partitions"`
	CGSize         uint32    `json:"cg_size"`
	RetentionMs    int64     `json:"retention_ms"`
	RetentionBytes int64     `json:"retention_bytes"`
	MaxRecordBytes uint32    `json:"max_record_bytes"`
	Created        time.Time `json:"created"`
}

type PartitionInfo struct {
	Topic       string `json:"topic"`
	Partition   uint32 `json:"partition"`
	CommitGroup string `json:"commit_group"`
	Owner       string `json:"owner"`
	Epoch       uint64 `json:"epoch"`
	Head        uint64 `json:"head_generation"`
	NextOffset  uint64 `json:"next_offset"`
	LogStart    uint64 `json:"log_start"`
	Sealed      bool   `json:"sealed"`
	Successor   string `json:"successor,omitempty"`
	Checkpoint  uint64 `json:"checkpoint_generation,omitempty"`
	State       string `json:"state"`
	Reason      string `json:"reason,omitempty"`
}

// Ownership answers a takeover or handoff: the agent that owns the commit
// group, or for a handoff the successor that may take it, and the epoch.
type Ownership struct {
	CommitGroup string `json:"commit_group"`
	Owner       string `json:"owner"`
	Epoch       uint64 `json:"epoch"`
}

// AgentInfo is one agent of the cluster. State is live, leaving, dead or
// unreachable, and Groups are the commit groups it says it serves. Version
// and Mode are known for the client's own endpoints only.
type AgentInfo struct {
	ID      string   `json:"agent_id"`
	Cluster string   `json:"cluster"`
	State   string   `json:"state"`
	Version string   `json:"version,omitempty"`
	Mode    string   `json:"mode,omitempty"`
	URL     string   `json:"url"`
	Groups  []string `json:"groups"`
}

func topicOf(t *pipberryv1.TopicConfig) Topic {
	if t == nil {
		return Topic{}
	}
	return Topic{
		Name: t.Name, ID: t.TopicId, Revision: t.Revision, Partitions: t.Partitions, CGSize: t.CgSize,
		RetentionMs: t.RetentionMs, RetentionBytes: t.RetentionBytes, MaxRecordBytes: t.MaxRecordBytes,
		Created: time.UnixMilli(t.CreatedMs).UTC(),
	}
}

// adminError turns a Connect error into one that matches the package's
// sentinel errors.
func adminError(err error) error {
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return err
	}
	var kind error
	switch ce.Code() {
	case connect.CodeNotFound:
		kind = ErrTopicNotFound
	case connect.CodeAlreadyExists:
		kind = ErrTopicExists
	case connect.CodeInvalidArgument:
		kind = ErrInvalid
	case connect.CodeAborted:
		kind = ErrConflict
	case connect.CodeUnavailable:
		kind = ErrUnavailable
	default:
		if comeBack(err) == 0 {
			return err
		}
		kind = ErrOverLimit
	}
	return fmt.Errorf("%w: %s", kind, ce.Message())
}

// call retries an idempotent admin request across endpoints while the
// answer is ambiguous or the agent is unavailable.
func call[Req, Res any](ctx context.Context, c *Client, req *Req, rpc func(*endpoint, context.Context, *connect.Request[Req]) (*connect.Response[Res], error)) (*Res, error) {
	k := partKey{}
	for attempt := 0; ; attempt++ {
		ep := c.route(k)
		actx, cancel := context.WithTimeout(ctx, c.opts.attemptTimeout)
		res, err := rpc(ep, actx, connect.NewRequest(req))
		cancel()
		if err == nil {
			return res.Msg, nil
		}
		if ctx.Err() != nil || !retryable(err) || connect.CodeOf(err) == connect.CodeAborted {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, adminError(err)
		}
		if over, err := c.sitOut(ctx, err, attempt); err != nil {
			return nil, err
		} else if over {
			continue
		}
		c.rotate(k, ep)
		if !sleep(ctx, c.backoff(attempt)) {
			return nil, fmt.Errorf("%w (last error: %w)", ctx.Err(), adminError(err))
		}
	}
}

// CreateTopic creates a topic, or confirms it exists with the same spec
// (created is then false).
func (c *Client) CreateTopic(ctx context.Context, name string, spec TopicSpec) (Topic, bool, error) {
	msg, err := call(ctx, c, &pipberryv1.CreateTopicRequest{
		Name: name, Partitions: spec.Partitions, CgSize: spec.CGSize, RetentionMs: spec.RetentionMs,
		RetentionBytes: spec.RetentionBytes, MaxRecordBytes: spec.MaxRecordBytes,
	}, func(ep *endpoint, ctx context.Context, r *connect.Request[pipberryv1.CreateTopicRequest]) (*connect.Response[pipberryv1.CreateTopicResponse], error) {
		return ep.api.CreateTopic(ctx, r)
	})
	if err != nil {
		return Topic{}, false, err
	}
	return topicOf(msg.Topic), msg.Created, nil
}

// AlterTopic applies a change; changed is false when nothing differed.
func (c *Client) AlterTopic(ctx context.Context, name string, ch TopicChange) (Topic, bool, error) {
	msg, err := call(ctx, c, &pipberryv1.AlterTopicRequest{
		Name: name, Partitions: ch.Partitions, RetentionMs: ch.RetentionMs, RetentionBytes: ch.RetentionBytes, MaxRecordBytes: ch.MaxRecordBytes, IfRevision: ch.IfRevision,
	}, func(ep *endpoint, ctx context.Context, r *connect.Request[pipberryv1.AlterTopicRequest]) (*connect.Response[pipberryv1.AlterTopicResponse], error) {
		return ep.api.AlterTopic(ctx, r)
	})
	if err != nil {
		return Topic{}, false, err
	}
	return topicOf(msg.Topic), msg.Changed, nil
}

func (c *Client) DescribeTopic(ctx context.Context, name string) (Topic, error) {
	msg, err := call(ctx, c, &pipberryv1.DescribeTopicRequest{Name: name},
		func(ep *endpoint, ctx context.Context, r *connect.Request[pipberryv1.DescribeTopicRequest]) (*connect.Response[pipberryv1.DescribeTopicResponse], error) {
			return ep.api.DescribeTopic(ctx, r)
		})
	if err != nil {
		return Topic{}, err
	}
	return topicOf(msg.Topic), nil
}

func (c *Client) ListTopics(ctx context.Context) ([]Topic, error) {
	msg, err := call(ctx, c, &pipberryv1.ListTopicsRequest{},
		func(ep *endpoint, ctx context.Context, r *connect.Request[pipberryv1.ListTopicsRequest]) (*connect.Response[pipberryv1.ListTopicsResponse], error) {
			return ep.api.ListTopics(ctx, r)
		})
	if err != nil {
		return nil, err
	}
	out := make([]Topic, len(msg.Topics))
	for i, t := range msg.Topics {
		out[i] = topicOf(t)
	}
	return out, nil
}

func (c *Client) DescribePartition(ctx context.Context, topic string, partition uint32) (PartitionInfo, error) {
	msg, err := call(ctx, c, &pipberryv1.DescribePartitionRequest{Topic: topic, Partition: partition},
		func(ep *endpoint, ctx context.Context, r *connect.Request[pipberryv1.DescribePartitionRequest]) (*connect.Response[pipberryv1.DescribePartitionResponse], error) {
			return ep.api.DescribePartition(ctx, r)
		})
	if err != nil {
		return PartitionInfo{}, err
	}
	return PartitionInfo{
		Topic: msg.Topic, Partition: msg.Partition, CommitGroup: msg.CommitGroup, Owner: msg.Owner, Epoch: msg.Epoch,
		Head: msg.HeadGeneration, NextOffset: msg.NextOffset, LogStart: msg.LogStart, Sealed: msg.Sealed, State: msg.State, Reason: msg.Reason,
		Successor: msg.Successor, Checkpoint: msg.CheckpointGeneration,
	}, nil
}

// TakeOverPartition makes agent claim the partition's commit group with an
// epoch change; it serves when this returns. agent is the ID of one of the
// client's endpoints or of one it learned about, or empty for the first. A takeover that loses its
// slot to another agent returns ErrNotOwner naming the winner.
func (c *Client) TakeOverPartition(ctx context.Context, agent, topic string, partition uint32) (Ownership, error) {
	ep, err := c.endpointOf(ctx, agent)
	if err != nil {
		return Ownership{}, err
	}
	res, err := ep.api.TakeOverPartition(ctx, connect.NewRequest(&pipberryv1.TakeOverPartitionRequest{Topic: topic, Partition: partition}))
	if err != nil {
		return Ownership{}, adminError(err)
	}
	m := res.Msg
	return ownership(m.Result, m.CommitGroup, m.Owner, m.Epoch, m.Reason)
}

// HandOffPartition asks the owner to commit what it accepted and seal the
// commit group for successor, following NOT_OWNER answers to the owner. force skips the minimum ownership dwell.
// It is sent once per agent: a seal that may have landed is never resent.
func (c *Client) HandOffPartition(ctx context.Context, topic string, partition uint32, successor string, force bool) (Ownership, error) {
	k := partKey{topic, partition}
	req := &pipberryv1.HandOffPartitionRequest{Topic: topic, Partition: partition, Successor: successor, Force: force}
	asked := map[*endpoint]bool{}
	for {
		ep := c.route(k)
		asked[ep] = true
		res, err := ep.api.HandOffPartition(ctx, connect.NewRequest(req))
		if err != nil {
			return Ownership{}, adminError(err)
		}
		m := res.Msg
		if m.Result != pipberryv1.Result_RESULT_NOT_OWNER || m.Owner == "" {
			return ownership(m.Result, m.CommitGroup, m.Owner, m.Epoch, m.Reason)
		}
		c.redirect(ctx, k, m.Owner, "", ep)
		if asked[c.route(k)] {
			return ownership(m.Result, m.CommitGroup, m.Owner, m.Epoch, m.Reason)
		}
	}
}

func (c *Client) endpointOf(ctx context.Context, agent string) (*endpoint, error) {
	if agent == "" {
		return c.eps[0], nil
	}
	for _, ep := range c.eps {
		if ep.agentID() == "" {
			_ = c.identify(ctx, ep)
		}
	}
	if ep := c.serving(agent); ep != nil {
		return ep, nil
	}
	return nil, fmt.Errorf("%w: no endpoint serves agent %q", ErrInvalid, agent)
}

func ownership(r pipberryv1.Result, cg, owner string, epoch uint64, reason string) (Ownership, error) {
	o := Ownership{CommitGroup: cg, Owner: owner, Epoch: epoch}
	switch r {
	case pipberryv1.Result_RESULT_OK:
		return o, nil
	case pipberryv1.Result_RESULT_NOT_OWNER:
		return o, fmt.Errorf("%w: owner is %s", ErrNotOwner, owner)
	case pipberryv1.Result_RESULT_TOPIC_NOT_FOUND:
		return o, fmt.Errorf("%w: %s", ErrTopicNotFound, reason)
	case pipberryv1.Result_RESULT_INVALID_REQUEST:
		return o, fmt.Errorf("%w: %s", ErrInvalid, reason)
	default:
		return o, fmt.Errorf("%w: %s", ErrUnavailable, reason)
	}
}

// Agents describes every agent the cluster knows and every endpoint of the
// client. Endpoints that do not answer carry no ID and are reported in the
// error, next to the rest.
func (c *Client) Agents(ctx context.Context) ([]AgentInfo, error) {
	var out []AgentInfo
	var errs []error
	var view *pipberryv1.DescribeClusterResponse
	for _, ep := range c.eps {
		actx, cancel := context.WithTimeout(ctx, c.opts.attemptTimeout)
		res, err := ep.api.DescribeAgent(actx, connect.NewRequest(&pipberryv1.DescribeAgentRequest{}))
		cancel()
		if err != nil {
			out = append(out, AgentInfo{State: "unreachable", URL: ep.url})
			errs = append(errs, fmt.Errorf("%s: %w", ep.url, err))
			continue
		}
		m := res.Msg
		out = append(out, AgentInfo{ID: m.AgentId, Cluster: m.Cluster, State: "live", Version: m.Version, Mode: m.Mode, URL: ep.url})
		if view == nil {
			view, _ = c.cluster(ctx, ep)
		}
	}
	for _, a := range view.GetAgents() {
		i := slices.IndexFunc(out, func(o AgentInfo) bool { return o.ID == a.AgentId })
		if i < 0 {
			i = len(out)
			out = append(out, AgentInfo{ID: a.AgentId, Cluster: view.Cluster, URL: a.Endpoint})
		}
		if name, ok := agentStates[a.State]; ok {
			out[i].State = name
		}
		for _, g := range a.OwnedGroups {
			out[i].Groups = append(out[i].Groups, g.CommitGroup)
		}
	}
	slices.SortStableFunc(out, func(a, b AgentInfo) int { return cmp.Compare(a.ID, b.ID) })
	return out, errors.Join(errs...)
}

var agentStates = map[pipberryv1.AgentState]string{
	pipberryv1.AgentState_AGENT_STATE_LIVE:    "live",
	pipberryv1.AgentState_AGENT_STATE_LEAVING: "leaving",
	pipberryv1.AgentState_AGENT_STATE_DEAD:    "dead",
}
