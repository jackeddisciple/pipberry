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
	ID      uint64
	Outcome store.Outcome
	ETag    string
	Body    []byte
	Size    int64
	// Age is at least how old a Get found the object. See store.Result.
	Age time.Duration
	// Keys are a List page, Sizes their sizes in bytes.
	Keys      []string
	Sizes     []int64
	Truncated bool
}

// TimerFired is delivered once for each SetTimer, never early. Machines
// ignore IDs they no longer wait for: drivers never cancel timers.
type TimerFired struct{ ID uint64 }

// Answer is the reply to the Ask with the same ID.
type Answer struct {
	ID   uint64
	Body any
}

func (Start) isEvent()       {}
func (Request) isEvent()     {}
func (StoreResult) isEvent() {}
func (TimerFired) isEvent()  {}
func (Answer) isEvent()      {}

// StorePut writes Key. Cond is IfAbsent unless set otherwise.
type StorePut struct {
	ID     uint64
	Key    string
	Body   []byte
	Cond   store.Condition
	SHA256 [32]byte
	// Attempt is the commit the request is for, if any. It is for logs alone.
	Attempt string
}

type StoreGet struct {
	ID    uint64
	Key   string
	Range *store.ByteRange
	// Reserved: the read decides a write already sent (store.GetRequest).
	Reserved bool
	Attempt  string
}

type StoreList struct {
	ID         uint64
	Prefix     string
	StartAfter string
	Max        int
}

// StoreDelete removes Key for good. Only the collector may ask for it.
type StoreDelete struct {
	ID  uint64
	Key string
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

// Alert reports what an operator must look at: a halted group, a record
// that cannot be there, a store that broke its contract. Drivers log it. It
// asks for no work and its outcome is never fed back.
type Alert struct {
	Code   AlertCode
	Reason string
	// Objects are the stored bytes involved, for the verifier.
	Objects []Object
}

// Tell passes something the machine learned on to its host: a writer tells
// who owns its group (ownership.Holding), liveness what to do about it. The
// host may act on it or not, and nothing comes back.
type Tell struct {
	Body any
}

// Ask sends Body as a request to another machine of the same host, which
// knows by its type who takes it. The Answer comes unless one of the two is
// gone by then, so whoever asks needs a timer too.
type Ask struct {
	ID   uint64
	Body any
}

type Object struct {
	Key  string
	Body []byte
}

type AlertCode string

const (
	// AlertImpossible: the chain holds what the protocol cannot produce.
	AlertImpossible AlertCode = "impossible_state"
	// AlertReadAfterWrite: a 412 on a create, then a 404 reading it (C2).
	AlertReadAfterWrite AlertCode = "read_after_write_violated"
	// AlertStoreRefused: a configuration error such as 403 or a missing bucket.
	AlertStoreRefused AlertCode = "store_refused"
	// AlertCorruptChain: a stored record that is unreadable or breaks a rule.
	AlertCorruptChain AlertCode = "corrupt_chain"
	// AlertUncertain: a commit stayed ambiguous past its deadline.
	AlertUncertain AlertCode = "uncertain"
	// AlertBudget: the request budget refused a request; the group serves
	// no new work until the budget is raised.
	AlertBudget AlertCode = "budget_exhausted"
	// AlertCorruptCheckpoint: a checkpoint that fails its digest or does not
	// match its record. Recovery falls back to an older one.
	AlertCorruptCheckpoint AlertCode = "corrupt_checkpoint"
)

// AlertCodes lists them all.
func AlertCodes() []AlertCode {
	return []AlertCode{AlertImpossible, AlertReadAfterWrite, AlertStoreRefused, AlertCorruptChain, AlertUncertain, AlertBudget, AlertCorruptCheckpoint}
}

func (StorePut) isEffect()    {}
func (StoreGet) isEffect()    {}
func (StoreList) isEffect()   {}
func (StoreDelete) isEffect() {}
func (SetTimer) isEffect()    {}
func (Reply) isEffect()       {}
func (Alert) isEffect()       {}
func (Tell) isEffect()        {}
func (Ask) isEffect()         {}

// RefusedBy is the alert for a store call refused for good: a budget
// refusal, or a configuration error such as 403.
func RefusedBy(o store.Outcome) AlertCode {
	if o == store.Exhausted {
		return AlertBudget
	}
	return AlertStoreRefused
}

func (p StorePut) Request() store.PutRequest {
	return store.PutRequest{Key: p.Key, Body: p.Body, Cond: p.Cond, SHA256: p.SHA256, Attempt: p.Attempt}
}

func (g StoreGet) Request() store.GetRequest {
	return store.GetRequest{Key: g.Key, Range: g.Range, Reserved: g.Reserved, Attempt: g.Attempt}
}

func (l StoreList) Request() store.ListRequest {
	return store.ListRequest{Prefix: l.Prefix, StartAfter: l.StartAfter, Max: l.Max}
}

// ResultFor turns a store answer into the event a machine sees.
func ResultFor(id uint64, r store.Result) StoreResult {
	out := StoreResult{ID: id, Outcome: r.Outcome, ETag: r.ETag, Body: r.Body, Size: r.Size, Age: r.Age, Truncated: r.Truncated}
	if len(r.Objects) > 0 {
		out.Keys, out.Sizes = r.Keys(), make([]int64, len(r.Objects))
		for i, o := range r.Objects {
			out.Sizes[i] = o.Size
		}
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
