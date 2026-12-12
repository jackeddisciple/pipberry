package core

import (
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Machine is a protocol state machine. Handle consumes one event and returns
// the effects to perform, in order. Everything nondeterministic comes in
// through env or as an event; everything the machine wants done goes out as
// an effect. A driver executes effects and feeds their results back.
type Machine interface {
	Handle(ev Event, env env.Env) []Effect
}

// Event is the closed set of inputs a machine handles.
type Event interface{ isEvent() }

// Effect is the closed set of outputs a machine asks a driver to perform.
type Effect interface{ isEffect() }

// ClientRef names the caller of a Request. Drivers allocate it and route the
// matching Reply back.
type ClientRef uint64

// Start is the first event a driver delivers to every machine.
type Start struct{}

// Request is a client call. Every Request gets exactly one Reply.
type Request struct {
	From ClientRef
	Body any
}

// StoreResult answers the store effect with the same ID. Effects from one
// Handle call may complete in any order, so machines match by ID only.
type StoreResult struct {
	ID        uint64
	Outcome   store.Outcome
	ETag      string
	Body      []byte
	Size      int64
	Keys      []string
	Truncated bool
}

// TimerFired is delivered once for each SetTimer, never early. Machines
// ignore IDs they no longer wait for: drivers never cancel timers.
type TimerFired struct{ ID uint64 }

func (Start) isEvent()       {}
func (Request) isEvent()     {}
func (StoreResult) isEvent() {}
func (TimerFired) isEvent()  {}

// StorePut writes Key. Cond is IfAbsent unless set otherwise.
type StorePut struct {
	ID     uint64
	Key    string
	Body   []byte
	Cond   store.Condition
	SHA256 [32]byte
}

type StoreGet struct {
	ID    uint64
	Key   string
	Range *store.ByteRange
}

type StoreList struct {
	ID         uint64
	Prefix     string
	StartAfter string
	Max        int
}

type SetTimer struct {
	ID    uint64
	After time.Duration
}

// Reply answers the Request from To.
type Reply struct {
	To   ClientRef
	Body any
}

func (StorePut) isEffect()  {}
func (StoreGet) isEffect()  {}
func (StoreList) isEffect() {}
func (SetTimer) isEffect()  {}
func (Reply) isEffect()     {}

func (p StorePut) Request() store.PutRequest {
	return store.PutRequest{Key: p.Key, Body: p.Body, Cond: p.Cond, SHA256: p.SHA256}
}

func (g StoreGet) Request() store.GetRequest {
	return store.GetRequest{Key: g.Key, Range: g.Range}
}

func (l StoreList) Request() store.ListRequest {
	return store.ListRequest{Prefix: l.Prefix, StartAfter: l.StartAfter, Max: l.Max}
}

// ResultFor turns a store answer into the event a machine sees.
func ResultFor(id uint64, r store.Result) StoreResult {
	out := StoreResult{ID: id, Outcome: r.Outcome, ETag: r.ETag, Body: r.Body, Size: r.Size, Truncated: r.Truncated}
	if len(r.Objects) > 0 {
		out.Keys = r.Keys()
	}
	return out
}

// IDs hands out effect IDs. They are never reused within one machine, so a
// late result for an abandoned request can never be mistaken for a new one.
type IDs struct{ last uint64 }

func (g *IDs) Next() uint64 {
	g.last++
	return g.last
}
