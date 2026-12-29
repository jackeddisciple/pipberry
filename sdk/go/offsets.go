package pipberry

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
)

// ErrOffsetConflict means another member committed for the partition since
// this one last looked: the two of them share it. The error is an
// *OffsetConflictError.
var ErrOffsetConflict = errors.New("pipberry: another member committed first")

type OffsetConflictError struct {
	// Current is the commit that stands.
	Current GroupOffset
}

func (e *OffsetConflictError) Error() string {
	c := e.Current
	return fmt.Sprintf("%v: %s put group %s at offset %d of %s/%d", ErrOffsetConflict, c.Member, c.Group, c.Offset, c.Topic, c.Partition)
}

func (e *OffsetConflictError) Unwrap() error { return ErrOffsetConflict }

// GroupOffset is where a consumer group is in a partition: everything before
// Offset is done.
type GroupOffset struct {
	Group     string `json:"group"`
	Topic     string `json:"topic"`
	Partition uint32 `json:"partition"`
	Offset    uint64 `json:"offset"`
	// Generation counts the group's commits for the partition.
	Generation uint64    `json:"generation"`
	Member     string    `json:"member"`
	Metadata   string    `json:"metadata,omitempty"`
	Agent      string    `json:"agent"`
	Committed  time.Time `json:"committed"`
}

type OffsetCommit struct {
	Group, Topic string
	Partition    uint32
	Offset       uint64
	Member       string
	Metadata     string
	// On is the generation this commit builds on, 0 for a group's first. If
	// someone committed since, the result is an *OffsetConflictError. Nil
	// commits whatever others did.
	On *uint64
}

// FetchOffset reads a group's offset for a partition. ok is false if it
// never committed one.
func (c *Client) FetchOffset(ctx context.Context, group, topic string, partition uint32) (at GroupOffset, ok bool, err error) {
	req := &pipberryv1.FetchOffsetRequest{Group: group, Topic: topic, Partition: partition}
	_, err = c.offsetCall(ctx, partKey{topic, partition}, func(ctx context.Context, ep *endpoint) (pipberryv1.Result, string, error) {
		res, err := ep.api.FetchOffset(ctx, connect.NewRequest(req))
		if err != nil {
			return 0, "", err
		}
		if w := res.Msg.Committed; w != nil {
			at, ok = groupOffset(group, topic, partition, w), true
		}
		return res.Msg.Result, res.Msg.Reason, nil
	})
	return at, ok && err == nil, err
}

// CommitOffset commits a group's offset for a partition and returns the
// commit, or the one that stands with an *OffsetConflictError. It retries
// until ctx ends. If the commit may have landed by then, the error matches
// ErrUnknownResult, and sending it again with the same On is safe.
func (c *Client) CommitOffset(ctx context.Context, oc OffsetCommit) (GroupOffset, error) {
	for {
		on := oc.On
		if on == nil {
			// A base of its own lets the agents recognize a retry.
			at, _, err := c.FetchOffset(ctx, oc.Group, oc.Topic, oc.Partition)
			if err != nil {
				return GroupOffset{}, err
			}
			on = &at.Generation
		}
		at, err := c.commitOn(ctx, oc, *on)
		if oc.On != nil || !errors.Is(err, ErrOffsetConflict) {
			return at, err
		}
	}
}

func (c *Client) commitOn(ctx context.Context, oc OffsetCommit, on uint64) (GroupOffset, error) {
	req := &pipberryv1.CommitOffsetRequest{
		Group: oc.Group, Topic: oc.Topic, Partition: oc.Partition, Offset: oc.Offset, Member: oc.Member, Metadata: oc.Metadata, OnGeneration: &on,
	}
	at := GroupOffset{Group: oc.Group, Topic: oc.Topic, Partition: oc.Partition}
	maybe, err := c.offsetCall(ctx, partKey{oc.Topic, oc.Partition}, func(ctx context.Context, ep *endpoint) (pipberryv1.Result, string, error) {
		res, err := ep.api.CommitOffset(ctx, connect.NewRequest(req))
		if err != nil {
			return 0, "", err
		}
		if w := res.Msg.Committed; w != nil {
			at = groupOffset(oc.Group, oc.Topic, oc.Partition, w)
		}
		return res.Msg.Result, res.Msg.Reason, nil
	})
	switch {
	case errors.Is(err, ErrOffsetConflict):
		return at, &OffsetConflictError{Current: at}
	case err != nil && maybe:
		return GroupOffset{}, fmt.Errorf("%w: %w", ErrUnknownResult, err)
	case err != nil:
		return GroupOffset{}, err
	}
	return at, nil
}

// offsetCall retries an offset request, on another agent each time, until it
// gets an answer that settles it. maybe is set if an attempt may have been
// carried out without one.
func (c *Client) offsetCall(ctx context.Context, k partKey, rpc func(context.Context, *endpoint) (pipberryv1.Result, string, error)) (maybe bool, err error) {
	for attempt := 0; ; attempt++ {
		ep := c.route(k)
		actx, cancel := context.WithTimeout(ctx, c.opts.attemptTimeout)
		res, why, err := rpc(actx, ep)
		cancel()
		switch {
		case err != nil && !retryable(err) && ctx.Err() == nil:
			return maybe, adminError(err)
		case comeBack(err) > 0:
			if _, err := c.sitOut(ctx, err, attempt); err != nil {
				return maybe, err
			}
			continue
		case err != nil:
			maybe, why = true, err.Error()
		case res == pipberryv1.Result_RESULT_OK:
			return false, nil
		case res == pipberryv1.Result_RESULT_OFFSET_CONFLICT:
			return false, ErrOffsetConflict
		case res == pipberryv1.Result_RESULT_OFFSET_OUT_OF_RANGE:
			return maybe, fmt.Errorf("%w: %s", ErrOffsetOutOfRange, why)
		case res == pipberryv1.Result_RESULT_TOPIC_NOT_FOUND:
			return maybe, fmt.Errorf("%w: %s", ErrTopicNotFound, why)
		case res == pipberryv1.Result_RESULT_INVALID_REQUEST:
			return maybe, fmt.Errorf("%w: %s", ErrInvalid, why)
		case res != pipberryv1.Result_RESULT_UNAVAILABLE:
			maybe = true
		}
		if ctx.Err() == nil {
			c.rotate(k, ep)
		}
		if !sleep(ctx, c.backoff(attempt)) {
			return maybe, fmt.Errorf("%w (last answer: %s)", ctx.Err(), why)
		}
	}
}

func groupOffset(group, topic string, partition uint32, w *pipberryv1.CommittedOffset) GroupOffset {
	return GroupOffset{
		Group: group, Topic: topic, Partition: partition, Offset: w.Offset, Generation: w.Generation, Member: w.Member,
		Metadata: w.Metadata, Agent: w.Agent, Committed: time.UnixMilli(w.CreatedMs).UTC(),
	}
}

// membership is a consumer's side of its group's offset.
type membership struct {
	group, member string
	loaded        bool
	// at is the newest commit seen, and doubt those of ours on top of it of
	// which one may have landed.
	at    GroupOffset
	doubt []OffsetCommit
}

// Group makes the consumer a member of a consumer group. It starts at the
// group's offset for the partition, if there is one, and otherwise where the
// other options say. Commit moves the offset. Partitions are not assigned:
// members agree among themselves who reads what, and one that commits for a
// partition another member also commits for gets ErrOffsetConflict.
func Group(name, member string) ConsumerOption {
	return func(o *consumerOptions) { o.group, o.member = name, member }
}

// join finds out where the group is, before the first fetch or commit.
func (c *Consumer) join(ctx context.Context) error {
	g := c.group
	if g == nil || g.loaded {
		return nil
	}
	at, ok, err := c.c.FetchOffset(ctx, g.group, c.key.topic, c.key.partition)
	if err != nil {
		return err
	}
	g.loaded, g.at = true, at
	if ok && !c.started {
		c.offset, c.opts.end, c.resumed = at.Offset, false, true
	}
	return nil
}

// Commit says that every record Next has returned so far is done, so the
// group resumes after them. It does nothing if the group is there already.
//
// ErrOffsetConflict means that another member commits for this partition
// too, and nothing was written. Stop, or call Commit again to go on from
// this consumer's position nevertheless. After ErrUnknownResult the commit
// may or may not stand; the next Commit settles it.
func (c *Consumer) Commit(ctx context.Context) error { return c.CommitWith(ctx, "") }

// CommitWith is Commit with a note, up to 4096 bytes, kept with the offset.
func (c *Consumer) CommitWith(ctx context.Context, metadata string) error {
	g := c.group
	if g == nil {
		return fmt.Errorf("%w: the consumer has no group", ErrInvalid)
	}
	if err := c.join(ctx); err != nil {
		return err
	}
	if !c.started || c.offset == g.at.Offset && metadata == g.at.Metadata && g.at.Generation > 0 && len(g.doubt) == 0 {
		return nil
	}
	on := g.at.Generation
	oc := OffsetCommit{Group: g.group, Topic: c.key.topic, Partition: c.key.partition, Offset: c.offset, Member: g.member, Metadata: metadata, On: &on}
	at, err := c.c.CommitOffset(ctx, oc)
	ours := func(d OffsetCommit) bool {
		return at.Generation == on+1 && at.Member == d.Member && at.Offset == d.Offset && at.Metadata == d.Metadata
	}
	if errors.Is(err, ErrOffsetConflict) && slices.ContainsFunc(g.doubt, ours) {
		g.at, g.doubt, on = at, nil, at.Generation
		at, err = c.c.CommitOffset(ctx, oc)
	}
	switch {
	case err == nil, errors.Is(err, ErrOffsetConflict):
		g.at, g.doubt = at, nil
	case errors.Is(err, ErrUnknownResult):
		g.doubt = append(g.doubt, oc)
	}
	return err
}
