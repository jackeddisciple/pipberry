package store

import (
	"context"
	"strings"
	"sync/atomic"
)

// Kind is what an object is for, going by its key.
type Kind uint8

const (
	KindOther Kind = iota
	KindSegment
	KindCommit
	KindCheckpoint
	KindHint
	KindHeartbeat
	KindTopic
	KindOffset
	KindCluster
)

var kindNames = [...]string{
	KindOther: "other", KindSegment: "segment", KindCommit: "commit", KindCheckpoint: "checkpoint", KindHint: "hint",
	KindHeartbeat: "heartbeat", KindTopic: "topic", KindOffset: "offset", KindCluster: "cluster",
}

func (k Kind) String() string { return kindNames[k] }

// KindOf takes a key or the prefix of a listing.
func KindOf(key string) Kind {
	dir, rest, nested := strings.Cut(key, "/")
	switch {
	case key == "cluster.json":
		return KindCluster
	case !nested:
		return KindOther
	}
	switch dir {
	case "seg":
		return KindSegment
	case "agents":
		return KindHeartbeat
	case "topics":
		return KindTopic
	case "groups":
		return KindOffset
	case "cg":
		_, file, _ := strings.Cut(rest, "/")
		switch {
		case strings.HasPrefix(file, "log/"):
			return KindCommit
		case strings.HasPrefix(file, "ckpt/"):
			return KindCheckpoint
		case file == "hint.json":
			return KindHint
		}
	}
	return KindOther
}

// Tally counts requests by what they asked for and how they ended. The zero
// value is ready, a nil Tally counts nothing.
type Tally struct {
	n     [OpDelete + 1][KindCluster + 1][Exhausted + 1]atomic.Uint64
	bytes [OpDelete + 1][KindCluster + 1]atomic.Uint64
}

func (t *Tally) Add(op Op, k Kind, o Outcome) {
	if t != nil && op.Valid() && o.Valid() {
		t.n[op][k][o].Add(1)
	}
}

// AddBytes counts the size of a body that was sent or received.
func (t *Tally) AddBytes(op Op, k Kind, n int64) {
	if t != nil && op.Valid() && n > 0 {
		t.bytes[op][k].Add(uint64(n))
	}
}

// EachBytes visits every size that is not zero, in a fixed order.
func (t *Tally) EachBytes(visit func(op Op, k Kind, n uint64)) {
	if t == nil {
		return
	}
	for _, op := range Ops() {
		for k := range t.bytes[op] {
			if n := t.bytes[op][k].Load(); n > 0 {
				visit(op, Kind(k), n)
			}
		}
	}
}

// Each visits every count that is not zero, in a fixed order.
func (t *Tally) Each(visit func(op Op, k Kind, o Outcome, n uint64)) {
	if t == nil {
		return
	}
	for _, op := range Ops() {
		for k := range t.n[op] {
			for o := range t.n[op][k] {
				if n := t.n[op][k][o].Load(); n > 0 {
					visit(op, Kind(k), Outcome(o), n)
				}
			}
		}
	}
}

func (t *Tally) Usage() Usage {
	var c Counter
	t.Each(func(op Op, _ Kind, _ Outcome, n uint64) { c.n[op].Add(n) })
	return c.Usage()
}

// Counted has t count the calls to s, for a store that sends no requests of
// its own that t could count.
func Counted(s Store, t *Tally) Store { return counted{s, t} }

type counted struct {
	inner Store
	t     *Tally
}

func (c counted) count(op Op, key string, r Result) Result {
	c.t.Add(op, KindOf(key), r.Outcome)
	return r
}

func (c counted) Put(ctx context.Context, req PutRequest) Result {
	c.t.AddBytes(OpPut, KindOf(req.Key), int64(len(req.Body)))
	return c.count(OpPut, req.Key, c.inner.Put(ctx, req))
}

func (c counted) Get(ctx context.Context, req GetRequest) Result {
	r := c.inner.Get(ctx, req)
	c.t.AddBytes(OpGet, KindOf(req.Key), int64(len(r.Body)))
	return c.count(OpGet, req.Key, r)
}

func (c counted) Head(ctx context.Context, key string) Result {
	return c.count(OpHead, key, c.inner.Head(ctx, key))
}

func (c counted) List(ctx context.Context, req ListRequest) Result {
	return c.count(OpList, req.Prefix, c.inner.List(ctx, req))
}

func (c counted) Delete(ctx context.Context, key string) Result {
	return c.count(OpDelete, key, c.inner.Delete(ctx, key))
}
