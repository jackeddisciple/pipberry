package memory

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// Call is a request as it reaches the store.
type Call struct {
	// Seq numbers every request that reached the store, from 1.
	Seq uint64
	Op  store.Op
	// Key is the object key, or the prefix for List.
	Key string
	// Cond is meaningful for puts only.
	Cond store.Condition
	At   time.Duration
}

// Fault is what happens to one call. The zero Fault changes nothing, and a
// Fault sets at most one field.
type Fault struct {
	// Reject returns this outcome and applies nothing.
	Reject store.Outcome
	// Mask applies the request, then returns this outcome in place of the
	// real one: Ambiguous is a lost response, Transient a 500 after the write.
	Mask store.Outcome
	// Delay lands a write this long after the call, which itself returns
	// Ambiguous as a client timeout would. Preconditions are evaluated when
	// the write lands. A delayed read just times out.
	Delay time.Duration
	// Corrupt flips one bit of the body a Get returns. Stored bytes are untouched.
	Corrupt bool
}

func (f Fault) validate() error {
	effects := 0
	if f.Reject != 0 {
		effects++
		if !f.Reject.Valid() || f.Reject == store.OK {
			return fmt.Errorf("memory: cannot reject with %v", f.Reject)
		}
	}
	if f.Mask != 0 {
		effects++
		if !f.Mask.Valid() || f.Mask == store.OK {
			return fmt.Errorf("memory: cannot mask with %v", f.Mask)
		}
	}
	if f.Delay != 0 {
		effects++
		if f.Delay < 0 {
			return errors.New("memory: negative delay")
		}
	}
	if f.Corrupt {
		effects++
	}
	if effects > 1 {
		return fmt.Errorf("memory: fault %+v has more than one effect", f)
	}
	return nil
}

func (f Fault) preempt() (store.Result, bool) {
	switch {
	case f.Reject != 0:
		return injected(f.Reject), true
	case f.Delay > 0:
		return injected(store.Ambiguous), true
	default:
		return store.Result{}, false
	}
}

func (f Fault) mask(r store.Result) store.Result {
	if f.Mask != 0 {
		return injected(f.Mask)
	}
	return r
}

// Rule faults the calls it matches. Empty fields match anything.
type Rule struct {
	Op     store.Op
	Key    string
	Prefix string
	// After lets this many matching calls through before faulting.
	After int
	// Times limits how many calls are faulted; zero means all of them.
	Times int
	// Until stops the rule at this clock time; zero means never.
	Until time.Duration
	Fault Fault
}

type rule struct {
	Rule
	seen, fired int
}

func (r *rule) matches(c Call) bool {
	return (r.Op == 0 || r.Op == c.Op) &&
		(r.Key == "" || r.Key == c.Key) &&
		strings.HasPrefix(c.Key, r.Prefix) &&
		(r.Until == 0 || c.At < r.Until)
}

// Hook decides faults per call and runs before the rules. It is called with
// the store locked and must not call back into the store.
type Hook func(Call) Fault

type delayed struct {
	due     time.Duration
	seq     uint64
	op      store.Op
	key     string
	body    []byte
	cond    store.Condition
	damaged bool
}

// Inject appends rules. The first active rule matching a call decides its
// fault. An invalid fault panics: it is a bug in the test.
func (s *Store) Inject(rules ...Rule) {
	for _, r := range rules {
		if err := r.Fault.validate(); err != nil {
			panic(err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range rules {
		s.rules = append(s.rules, &rule{Rule: r})
	}
}

func (s *Store) SetHook(h Hook) {
	s.mu.Lock()
	s.hook = h
	s.mu.Unlock()
}

// ClearFaults drops every rule and the hook. Delayed writes stay in flight.
func (s *Store) ClearFaults() {
	s.mu.Lock()
	s.rules, s.hook = nil, nil
	s.mu.Unlock()
}

// Pending is the number of delayed writes still in flight.
func (s *Store) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.landDue(s.clock.Now())
	return len(s.pending)
}

// Flush lands every delayed write now, in the order they were due.
func (s *Store) Flush() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	all := s.pending
	s.pending = nil
	sortDelayed(all)
	for _, d := range all {
		s.land(d, now)
	}
	return len(all)
}

func (s *Store) fault(c Call) Fault {
	if s.hook != nil {
		if f := s.hook(c); f != (Fault{}) {
			if err := f.validate(); err != nil {
				panic(err)
			}
			return f
		}
	}
	for _, r := range s.rules {
		if !r.matches(c) {
			continue
		}
		r.seen++
		if r.seen <= r.After || (r.Times > 0 && r.fired >= r.Times) {
			continue
		}
		r.fired++
		return r.Fault
	}
	return Fault{}
}

func (s *Store) hold(d delayed) {
	d.seq = s.seq
	s.pending = append(s.pending, d)
}

// landDue applies delayed writes whose time has come, at the time they were
// due, before anything at or after that time observes the store.
func (s *Store) landDue(now time.Duration) {
	if len(s.pending) == 0 {
		return
	}
	var due, rest []delayed
	for _, d := range s.pending {
		if d.due <= now {
			due = append(due, d)
		} else {
			rest = append(rest, d)
		}
	}
	s.pending = rest
	sortDelayed(due)
	for _, d := range due {
		s.land(d, d.due)
	}
}

func (s *Store) land(d delayed, at time.Duration) {
	switch d.op {
	case store.OpPut:
		if !d.damaged {
			s.put(at, d.key, d.body, d.cond)
		}
	case store.OpDelete:
		s.delete(at, d.key)
	default:
	}
}

func sortDelayed(ds []delayed) {
	slices.SortFunc(ds, func(a, b delayed) int { return cmp.Or(cmp.Compare(a.due, b.due), cmp.Compare(a.seq, b.seq)) })
}

func injected(o store.Outcome) store.Result {
	r := store.Result{Outcome: o, Err: errors.New("memory: injected " + o.String())}
	switch o {
	case store.PreconditionFailed:
		r.Status, r.Code = 412, "PreconditionFailed"
	case store.Conflict:
		r.Status, r.Code = 409, "ConditionalRequestConflict"
	case store.NotFound:
		r.Status, r.Code = 404, "NoSuchKey"
	case store.Throttled:
		r.Status, r.Code = 503, "SlowDown"
	case store.Transient:
		r.Status, r.Code = 500, "InternalError"
	case store.Fatal:
		r.Status, r.Code = 403, "AccessDenied"
	default:
	}
	return r
}
