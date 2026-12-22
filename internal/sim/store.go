package sim

import (
	"context"
	"errors"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// Latency is one operation's service time: uniform between Min and Typical,
// and with probability Tail between Typical and Max. If Measured is set it
// is drawn from that instead.
type Latency struct {
	Min, Typical, Max time.Duration
	Tail              Prob
	Measured          Quantiles
}

func (l Latency) measured() bool { return l.Measured != (Quantiles{}) }

func (l Latency) Draw(s *Stream) time.Duration {
	if l.measured() {
		return l.Measured.at(int64(s.Between(0, time.Duration(Points[len(Points)-1])*scale)))
	}
	if s.Hit(l.Tail) && l.Max > l.Typical {
		return s.Between(l.Typical, l.Max)
	}
	return s.Between(l.Min, max(l.Typical, l.Min))
}

type StoreConfig struct {
	// Profile picks the semantics, correct or deliberately broken.
	Profile memory.Profile
	// MaxLag bounds the lag of list-lag and stale-get.
	MaxLag         time.Duration
	Get, Put, List Latency
	// PerMiB is transfer time added for each MiB of body sent or received.
	PerMiB time.Duration
	// Timeout is the caller's per-request timeout: with no reply by then it
	// hears Ambiguous, while the request may still land.
	Timeout time.Duration
	Faults  StoreFaults
}

// DefaultStoreConfig is an uncalibrated s3-strong store.
func DefaultStoreConfig() StoreConfig {
	return StoreConfig{
		Get:     Latency{Min: 5 * time.Millisecond, Typical: 25 * time.Millisecond, Max: 250 * time.Millisecond, Tail: Percent(2)},
		Put:     Latency{Min: 10 * time.Millisecond, Typical: 50 * time.Millisecond, Max: 400 * time.Millisecond, Tail: Percent(2)},
		List:    Latency{Min: 10 * time.Millisecond, Typical: 60 * time.Millisecond, Max: 500 * time.Millisecond, Tail: Percent(2)},
		PerMiB:  10 * time.Millisecond,
		Timeout: 5 * time.Second,
	}
}

// Store is the object store as a scheduled component. A request travels to
// the store, is applied there at a later virtual time with the memory
// store's semantics, and its reply travels back. Requests are applied
// whether or not their caller is still waiting or even alive.
type Store struct {
	cfg      StoreConfig
	s        *Scheduler
	mem      *memory.Store
	lat, fs  *Stream
	tr       *Trace
	inflight int
	n        uint64
	injected uint64
	// created holds every key a put created; the core never deletes.
	created map[string]bool
	// newest is the latest request whose write landed at each overwritten key.
	newest map[string]uint64
	late   map[string]bool

	faults   StoreFaults
	version  uint64
	buckets  map[string]*bucket
	degraded bool
	// OnLand sees each object as a put stores it, OnDelete each key just
	// before a delete removes it, and OnSend each request as it leaves its
	// caller.
	OnLand   func(key string, body []byte)
	OnDelete func(key string)
	OnSend   func(lane, op, key string)
}

func NewStore(s *Scheduler, e *Entropy, tr *Trace, cfg StoreConfig) *Store {
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultStoreConfig().Timeout
	}
	mem := memory.New(memory.Config{Profile: cfg.Profile, Clock: s, Seed: e.Stream("store/semantics").Uint64(), MaxLag: cfg.MaxLag})
	st := &Store{cfg: cfg, s: s, mem: mem, lat: e.Stream("store/latency"), fs: e.Stream("store/faults"), tr: tr, created: map[string]bool{}, newest: map[string]uint64{}, late: map[string]bool{}}
	st.SetFaults(cfg.Faults)
	return st
}

// Memory is the store's true contents.
func (st *Store) Memory() *memory.Store { return st.mem }

// InFlight counts requests sent but not yet applied.
func (st *Store) InFlight() int { return st.inflight }

// Ops counts requests sent.
func (st *Store) Ops() uint64 { return st.n }

// Has reports whether a put created key.
func (st *Store) Has(key string) bool { return st.created[key] }

// Late reports whether what key holds was sent before something it replaced.
func (st *Store) Late(key string) bool { return st.late[key] }

// Faults counts requests a fault changed.
func (st *Store) Faults() uint64 { return st.injected }

var errTimeout = errors.New("sim: request timed out")

type request struct {
	n        uint64
	lane     string
	op       store.Op
	key      string
	eff      core.Effect
	done     func(store.Result)
	answered bool
	// back is the way back if one draw covers both ways.
	back time.Duration
}

func (st *Store) transfer(bytes int) time.Duration {
	return time.Duration(int64(st.cfg.PerMiB) * int64(bytes) >> 20)
}

// Do sends eff, a store effect, for lane. done gets exactly one result: the
// store's reply, or Ambiguous at the timeout.
func (st *Store) Do(lane string, eff core.Effect, done func(store.Result)) {
	st.n++
	q := &request{n: st.n, lane: lane, eff: eff, done: done}
	var lat Latency
	var up int
	switch e := eff.(type) {
	case core.StorePut:
		q.op, q.key, lat, up = store.OpPut, e.Key, st.cfg.Put, len(e.Body)
	case core.StoreGet:
		q.op, q.key, lat = store.OpGet, e.Key, st.cfg.Get
	case core.StoreList:
		q.op, q.key, lat = store.OpList, e.Prefix, st.cfg.List
	default:
		panic("sim: not a store effect")
	}
	st.send(q, lat, up)
}

// Delete sends a delete for lane. Machines never delete, so this is not an
// effect: only the simulated GC calls it.
func (st *Store) Delete(lane, key string, done func(store.Result)) {
	st.n++
	st.send(&request{n: st.n, lane: lane, op: store.OpDelete, key: key, done: done}, st.cfg.Put, 0)
}

func (st *Store) send(q *request, lat Latency, up int) {
	st.tr.Line(q.lane, "store.send").S("op", q.op.String()).S("key", q.key).U("n", q.n).End()
	lat = st.spiked(lat)
	st.inflight++
	there := lat.Draw(st.lat) / 2
	if lat.measured() {
		// Two draws of half a round trip would lose half of its tail.
		q.back = there
	}
	st.s.After(there+st.transfer(up), func() { st.arrive(q, lat) })
	if st.OnSend != nil {
		st.OnSend(q.lane, q.op.String(), q.key)
	}
	st.s.After(st.cfg.Timeout, func() {
		if !q.answered {
			st.tr.Line(q.lane, "store.timeout").U("n", q.n).End()
			st.answer(q, store.Result{Outcome: store.Ambiguous, Err: errTimeout})
		}
	})
}

// arrive decides q's fault, if any, as it reaches the store.
func (st *Store) arrive(q *request, lat Latency) {
	name, e, out := st.fault(q)
	if e != normal {
		st.injected++
		st.tr.Line("store", "fault").S("kind", name).U("n", q.n).End()
	}
	switch e {
	case refuse:
		st.inflight--
		st.reply(q, lat, injected(out))
	case drop:
		st.inflight--
	case delay:
		st.s.After(st.cfg.Timeout+st.fs.Choose(siteApplyDelay, 0, st.faults.MaxApplyDelay), func() { st.apply(q, lat, e, out) })
	default:
		st.apply(q, lat, e, out)
	}
}

func (st *Store) apply(q *request, lat Latency, e effect, out store.Outcome) {
	st.inflight--
	ctx := context.Background()
	var r store.Result
	var landed []byte
	switch eff := q.eff.(type) {
	case core.StorePut:
		if r = st.mem.Put(ctx, eff.Request()); r.Outcome == store.OK {
			st.created[q.key] = true
			landed = eff.Body
			st.late[q.key] = q.n < st.newest[q.key]
			st.newest[q.key] = max(q.n, st.newest[q.key])
		}
	case core.StoreGet:
		r = st.mem.Get(ctx, eff.Request())
	case core.StoreList:
		r = st.mem.List(ctx, eff.Request())
	case nil:
		if st.OnDelete != nil {
			st.OnDelete(q.key)
		}
		r = st.mem.Delete(ctx, q.key)
	}
	st.tr.Line("store", "apply").S("op", q.op.String()).S("key", q.key).U("n", q.n).S("outcome", r.Outcome.String()).End()
	if landed != nil && st.OnLand != nil {
		st.OnLand(q.key, landed)
	}
	switch e {
	case lose, delay:
		return
	case mask:
		r = injected(out)
	case flip:
		st.corrupt(&r)
	case normal, refuse, drop:
	}
	st.reply(q, lat, r)
}

func (st *Store) reply(q *request, lat Latency, r store.Result) {
	back := q.back
	if !lat.measured() {
		back = lat.Draw(st.lat) / 2
	}
	st.s.After(back+st.transfer(len(r.Body)), func() {
		if !q.answered {
			st.tr.Line(q.lane, "store.reply").U("n", q.n).S("outcome", r.Outcome.String()).End()
			st.answer(q, r)
		}
	})
}

func (st *Store) answer(q *request, r store.Result) {
	q.answered = true
	q.done(r)
}
