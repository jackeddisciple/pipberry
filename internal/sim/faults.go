package sim

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// FaultKind is what a store rule does to a request it hits.
type FaultKind uint8

const (
	_ FaultKind = iota
	// LostReply: applied, and the reply never arrives.
	LostReply
	// DelayedApply: a write lands after its caller timed out, up to
	// MaxApplyDelay later, with its precondition evaluated then.
	DelayedApply
	// ErrorBefore: a 500 or 503 for a request that was not applied.
	ErrorBefore
	// ErrorAfter: a 500 or 503 for a request that was applied.
	ErrorAfter
	// ConflictBefore: a 409 on a conditional write that was not applied.
	ConflictBefore
	// ConflictAfter: a 409 on a conditional write that was applied.
	ConflictAfter
	// Hang: never applied, never answered.
	Hang
	// Corrupt: one bit flipped in the body a read returns.
	Corrupt
)

var faultNames = [...]string{
	LostReply: "lost_reply", DelayedApply: "delayed_apply", ErrorBefore: "error_before", ErrorAfter: "error_after",
	ConflictBefore: "conflict_before", ConflictAfter: "conflict_after", Hang: "hang", Corrupt: "corrupt",
}

func (k FaultKind) String() string {
	if k > 0 && int(k) < len(faultNames) {
		return faultNames[k]
	}
	return "invalid"
}

func conditional(eff core.Effect) bool {
	p, ok := eff.(core.StorePut)
	if !ok {
		return false
	}
	_, ifMatch := p.Cond.ETag()
	return p.Cond.IsIfAbsent() || ifMatch
}

// fits reports whether k can happen to eff at all.
func (k FaultKind) fits(op store.Op, eff core.Effect) bool {
	switch k {
	case ConflictBefore, ConflictAfter:
		return conditional(eff)
	case DelayedApply:
		return op == store.OpPut
	case Corrupt:
		return op == store.OpGet
	default:
		return true
	}
}

// StoreRule injects Kind with probability P into each request it matches:
// Op, unless zero, and Match, a substring of the key, unless empty. The
// first rule that fires decides.
type StoreRule struct {
	Kind  FaultKind
	P     Prob
	Op    store.Op
	Match string
}

func (r *StoreRule) matches(q *request) bool {
	return (r.Op == 0 || r.Op == q.op) && strings.Contains(q.key, r.Match) && r.Kind.fits(q.op, q.eff)
}

type WindowKind uint8

const (
	_ WindowKind = iota
	// OutageFail: every request gets a 500 or 503 and changes nothing.
	OutageFail
	// OutageHang: every request vanishes and its caller times out.
	OutageHang
	// QuorumLoss: the store loses read quorum, which only the quorum-skip
	// profile mishandles.
	QuorumLoss
	// Spike: every operation sent takes Factor times as long.
	Spike
	// Burst: each prefix takes Rate requests a second, and the rest of
	// that second gets 503 Slow Down.
	Burst
)

func (k WindowKind) String() string {
	switch k {
	case OutageFail:
		return "outage_fail"
	case OutageHang:
		return "outage_hang"
	case QuorumLoss:
		return "quorum_loss"
	case Spike:
		return "spike"
	case Burst:
		return "burst"
	default:
		return "invalid"
	}
}

// Window is a period of virtual time, From inclusive and Until exclusive.
type Window struct {
	Kind        WindowKind
	From, Until time.Duration
	// Factor stretches latency in a Spike; Rate caps a Burst.
	Factor, Rate int
}

// spiked stretches lat by the largest spike open now. Overlapping spikes
// do not compound.
func (st *Store) spiked(lat Latency) Latency {
	now, f := st.s.Now(), 1
	for _, w := range st.faults.Windows {
		if w.Kind == Spike && now >= w.From && now < w.Until {
			f = max(f, w.Factor)
		}
	}
	d := time.Duration(f)
	lat.Min, lat.Typical, lat.Max = lat.Min*d, lat.Typical*d, lat.Max*d
	for i := range lat.Measured {
		lat.Measured[i] *= d
	}
	return lat
}

type StoreFaults struct {
	Rules   []StoreRule
	Windows []Window
	// ThrottleRate is how many requests one prefix takes in a second before
	// the rest of that second gets 503 Slow Down. Zero turns it off.
	ThrottleRate int
	// MaxApplyDelay bounds how long past its caller's timeout a delayed
	// write lands. Default 120 s.
	MaxApplyDelay time.Duration
}

const DefaultMaxApplyDelay = 120 * time.Second

// effect is what a fault does to one request.
type effect uint8

const (
	normal effect = iota
	refuse        // not applied, answered with an error
	drop          // not applied, never answered
	delay         // applied past the caller's timeout, never answered
	lose          // applied, never answered
	mask          // applied, answered with an error
	flip          // applied, one bit of the body flipped
)

type bucket struct {
	sec int64
	n   int
}

// SetFaults replaces the store's faults from now on. An empty value heals it.
func (st *Store) SetFaults(f StoreFaults) {
	if f.MaxApplyDelay <= 0 {
		f.MaxApplyDelay = DefaultMaxApplyDelay
	}
	st.faults = f
	st.version++
	st.buckets = map[string]*bucket{}
	st.degrade(false)
	v, now := st.version, st.s.Now()
	for _, w := range f.Windows {
		if w.Kind != QuorumLoss || w.Until <= now {
			continue
		}
		st.s.At(w.From, func() {
			if st.version == v {
				st.degrade(true)
			}
		})
		st.s.At(w.Until, func() {
			if st.version == v {
				st.degrade(false)
			}
		})
	}
}

func (st *Store) degrade(on bool) {
	if on == st.degraded {
		return
	}
	st.degraded = on
	state := "back"
	if on {
		state = "lost"
	}
	st.mem.SetDegraded(on)
	st.tr.Line("store", "quorum").S("state", state).End()
}

func (st *Store) errorOutcome() store.Outcome {
	if st.fs.IntN(2) == 0 {
		return store.Transient
	}
	return store.Throttled
}

// fault decides what happens to q as it reaches the store.
func (st *Store) fault(q *request) (string, effect, store.Outcome) {
	now := st.s.Now()
	for _, w := range st.faults.Windows {
		if now < w.From || now >= w.Until {
			continue
		}
		switch w.Kind {
		case OutageFail:
			return w.Kind.String(), refuse, st.errorOutcome()
		case OutageHang:
			return w.Kind.String(), drop, 0
		case Burst:
			if st.throttled(q.key, now, w.Rate) {
				return w.Kind.String(), refuse, store.Throttled
			}
		case QuorumLoss, Spike:
		}
	}
	if st.throttled(q.key, now, st.faults.ThrottleRate) {
		return "throttle", refuse, store.Throttled
	}
	for i := range st.faults.Rules {
		r := &st.faults.Rules[i]
		if !r.matches(q) || !st.fs.Decide("store."+r.Kind.String(), r.P) {
			continue
		}
		switch r.Kind {
		case LostReply:
			return r.Kind.String(), lose, 0
		case DelayedApply:
			return r.Kind.String(), delay, 0
		case ErrorBefore:
			return r.Kind.String(), refuse, st.errorOutcome()
		case ErrorAfter:
			return r.Kind.String(), mask, st.errorOutcome()
		case ConflictBefore:
			return r.Kind.String(), refuse, store.Conflict
		case ConflictAfter:
			return r.Kind.String(), mask, store.Conflict
		case Hang:
			return r.Kind.String(), drop, 0
		case Corrupt:
			return r.Kind.String(), flip, 0
		}
	}
	return "", normal, 0
}

// Prefix is the part of a key a store counts requests against.
func Prefix(key string) string {
	if i := strings.IndexByte(key, '/'); i >= 0 {
		if j := strings.IndexByte(key[i+1:], '/'); j >= 0 {
			return key[:i+j+2]
		}
	}
	return key
}

// throttled counts a request against its prefix's current second.
func (st *Store) throttled(key string, now time.Duration, rate int) bool {
	if rate <= 0 {
		return false
	}
	prefix := Prefix(key)
	b := st.buckets[prefix]
	if b == nil {
		b = &bucket{}
		st.buckets[prefix] = b
	}
	if sec := int64(now / time.Second); b.sec != sec {
		b.sec, b.n = sec, 0
	}
	b.n++
	return b.n > rate
}

func (st *Store) corrupt(r *store.Result) {
	if len(r.Body) == 0 {
		return
	}
	i := st.fs.IntN(len(r.Body) * 8)
	r.Body[i/8] ^= 1 << (i % 8)
}

func injected(o store.Outcome) store.Result {
	r := store.Result{Outcome: o, Err: errors.New("sim: injected " + o.String())}
	switch o {
	case store.Conflict:
		r.Status, r.Code = 409, "ConditionalRequestConflict"
	case store.Throttled:
		r.Status, r.Code = 503, "SlowDown"
	case store.Transient:
		r.Status, r.Code = 500, "InternalError"
	default:
	}
	return r
}

// Guard is one process's request budget. The production guard decides,
// before a request is sent, exactly as the runtime's executor does.
type Guard struct{ l *store.Limited }

func NewGuard(b store.Budget) *Guard { return &Guard{l: store.Limit(admit{}, b)} }

// Admit counts eff against the budget: OK to send it, or Exhausted.
func (g *Guard) Admit(eff core.Effect) store.Result {
	ctx := context.Background()
	switch e := eff.(type) {
	case core.StorePut:
		return g.l.Put(ctx, e.Request())
	case core.StoreGet:
		return g.l.Get(ctx, e.Request())
	case core.StoreList:
		return g.l.List(ctx, e.Request())
	case core.StoreDelete:
		return g.l.Delete(ctx, e.Key)
	default:
		panic("sim: not a store effect")
	}
}

func (g *Guard) Spent() (classA, classB uint64) { return g.l.Spent() }

// Open is what is left for new work.
func (g *Guard) Open() (classA, classB uint64) { return g.l.Open() }

// admit stands in for the store behind a guard: whatever passes is sent.
type admit struct{}

func (admit) Put(context.Context, store.PutRequest) store.Result {
	return store.Result{Outcome: store.OK}
}
func (admit) Get(context.Context, store.GetRequest) store.Result {
	return store.Result{Outcome: store.OK}
}
func (admit) Head(context.Context, string) store.Result { return store.Result{Outcome: store.OK} }
func (admit) List(context.Context, store.ListRequest) store.Result {
	return store.Result{Outcome: store.OK}
}
func (admit) Delete(context.Context, string) store.Result { return store.Result{Outcome: store.OK} }
