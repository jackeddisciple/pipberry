package memory

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
)

type Config struct {
	Profile Profile
	// Clock drives every delay. Nil means real time; tests and the simulator
	// pass a manual clock so behavior depends only on the sequence of calls.
	Clock env.Clock
	// Seed drives lag draws and fault randomness.
	Seed uint64
	// MaxLag bounds the delays drawn by list-lag and stale-get.
	MaxLag time.Duration
	// RaceWindow is how close together creates must be to race under
	// nonatomic-create. With a manual clock, "concurrent" means same instant.
	RaceWindow time.Duration
}

const (
	DefaultMaxLag     = 2 * time.Second
	DefaultRaceWindow = 10 * time.Millisecond
)

// Store is safe for concurrent use. Given the same Config and the same
// sequence of calls it returns the same results.
type Store struct {
	mu       sync.Mutex
	cfg      Config
	clock    env.Clock
	rand     *rand.Rand
	entries  map[string]*entry
	index    []string
	version  uint64
	degraded bool
	usage    store.Counter
	seq      uint64
	rules    []*rule
	hook     Hook
	pending  []delayed
}

// entry is a key in the index. A deleted key whose removal LIST has not
// caught up with stays as a tombstone (obj == nil) until listUntil.
type entry struct {
	obj       *object
	listFrom  time.Duration
	listUntil time.Duration
	last      store.ObjectInfo
}

type object struct {
	body    []byte
	etag    string
	version uint64
	written time.Duration
	visible time.Duration
}

var _ store.Store = (*Store)(nil)

func New(cfg Config) *Store {
	if cfg.MaxLag <= 0 {
		cfg.MaxLag = DefaultMaxLag
	}
	if cfg.RaceWindow <= 0 {
		cfg.RaceWindow = DefaultRaceWindow
	}
	clock := cfg.Clock
	if clock == nil {
		clock = env.NewSystem()
	}
	return &Store{
		cfg:     cfg,
		clock:   clock,
		rand:    rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x6a09e667f3bcc909)),
		entries: map[string]*entry{},
	}
}

func (s *Store) Put(ctx context.Context, req store.PutRequest) store.Result {
	if err := req.Validate(); err != nil {
		return store.Invalid(err)
	}
	if err := ctx.Err(); err != nil {
		return unsent(err)
	}
	body := bytes.Clone(req.Body)
	if body == nil {
		body = []byte{}
	}
	damaged := req.SHA256 != [32]byte{} && sha256.Sum256(body) != req.SHA256
	s.mu.Lock()
	defer s.mu.Unlock()
	now, f := s.begin(store.OpPut, req.Key, req.Cond)
	switch {
	case f.Reject != 0:
		return injected(f.Reject)
	case f.Delay > 0:
		s.hold(delayed{due: now + f.Delay, op: store.OpPut, key: req.Key, body: body, cond: req.Cond, damaged: damaged})
		return injected(store.Ambiguous)
	case damaged:
		return failure(store.Transient, 400, "BadDigest", "sha256 does not match the body")
	}
	return f.mask(s.put(now, req.Key, body, req.Cond))
}

func (s *Store) Get(ctx context.Context, req store.GetRequest) store.Result {
	if err := req.Validate(); err != nil {
		return store.Invalid(err)
	}
	if err := ctx.Err(); err != nil {
		return unsent(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now, f := s.begin(store.OpGet, req.Key, store.Condition{})
	if r, ok := f.preempt(); ok {
		return r
	}
	r := s.get(now, req)
	if f.Corrupt && len(r.Body) > 0 {
		i := s.rand.IntN(len(r.Body) * 8)
		r.Body[i/8] ^= 1 << (i % 8)
	}
	return f.mask(r)
}

func (s *Store) Head(ctx context.Context, key string) store.Result {
	if err := store.ValidateKey(key); err != nil {
		return store.Invalid(err)
	}
	if err := ctx.Err(); err != nil {
		return unsent(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now, f := s.begin(store.OpHead, key, store.Condition{})
	if r, ok := f.preempt(); ok {
		return r
	}
	obj := s.readable(now, key)
	if obj == nil {
		return f.mask(failure(store.NotFound, 404, "NotFound", "no such key"))
	}
	return f.mask(store.Result{Outcome: store.OK, Status: 200, ETag: obj.etag, Size: int64(len(obj.body))})
}

func (s *Store) List(ctx context.Context, req store.ListRequest) store.Result {
	if err := req.Validate(); err != nil {
		return store.Invalid(err)
	}
	if err := ctx.Err(); err != nil {
		return unsent(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now, f := s.begin(store.OpList, req.Prefix, store.Condition{})
	if r, ok := f.preempt(); ok {
		return r
	}
	return f.mask(s.list(now, req))
}

func (s *Store) Delete(ctx context.Context, key string) store.Result {
	if err := store.ValidateKey(key); err != nil {
		return store.Invalid(err)
	}
	if err := ctx.Err(); err != nil {
		return unsent(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now, f := s.begin(store.OpDelete, key, store.Condition{})
	switch {
	case f.Reject != 0:
		return injected(f.Reject)
	case f.Delay > 0:
		s.hold(delayed{due: now + f.Delay, op: store.OpDelete, key: key})
		return injected(store.Ambiguous)
	}
	return f.mask(s.delete(now, key))
}

// Usage counts every request that reached the store, faulted or not.
func (s *Store) Usage() store.Usage { return s.usage.Usage() }

// Snapshot copies the true contents, ignoring any lagging views. Delayed
// writes that are due land first.
func (s *Store) Snapshot() map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.landDue(s.clock.Now())
	out := make(map[string][]byte, len(s.entries))
	for k, e := range s.entries {
		if e.obj != nil {
			out[k] = bytes.Clone(e.obj.body)
		}
	}
	return out
}

// Len is the number of live objects.
func (s *Store) Len() int { return len(s.Snapshot()) }

func (s *Store) Profile() Profile { return s.cfg.Profile }

// ConvergeAfter is how long every lagging view takes to catch up and every
// race window to close. Advancing the clock by it settles the store.
func (s *Store) ConvergeAfter() time.Duration { return s.cfg.MaxLag + s.cfg.RaceWindow }

// SetDegraded simulates read-quorum loss. Only QuorumSkip misbehaves.
func (s *Store) SetDegraded(on bool) {
	s.mu.Lock()
	s.degraded = on
	s.mu.Unlock()
}

// begin counts the request, lands delayed writes that are due, and asks the
// fault rules what happens to this call.
func (s *Store) begin(op store.Op, key string, cond store.Condition) (time.Duration, Fault) {
	s.usage.Add(op)
	s.seq++
	now := s.clock.Now()
	s.landDue(now)
	return now, s.fault(Call{Seq: s.seq, Op: op, Key: key, Cond: cond, At: now})
}

func (s *Store) lag() time.Duration {
	return 1 + time.Duration(s.rand.Int64N(int64(s.cfg.MaxLag)))
}

func (s *Store) put(now time.Duration, key string, body []byte, cond store.Condition) store.Result {
	e := s.entries[key]
	var cur *object
	if e != nil {
		cur = e.obj
	}
	if r, refused := s.precondition(now, cur, cond); refused {
		return r
	}
	s.version++
	obj := &object{body: body, etag: etagOf(body), version: s.version, written: now, visible: now}
	if cur == nil && s.cfg.Profile == StaleGet {
		obj.visible = now + s.lag()
	}
	switch {
	case e == nil:
		e = &entry{listFrom: now}
		if s.cfg.Profile == ListLag {
			e.listFrom = now + s.lag()
		}
		s.entries[key] = e
		s.indexInsert(key)
	case cur == nil:
		e.listUntil = 0
	}
	e.obj = obj
	return store.Result{Outcome: store.OK, Status: 200, ETag: obj.etag}
}

func (s *Store) precondition(now time.Duration, cur *object, cond store.Condition) (store.Result, bool) {
	if s.degraded && s.cfg.Profile == QuorumSkip {
		return store.Result{}, false
	}
	if etag, ok := cond.ETag(); ok {
		if cur == nil {
			return failure(store.NotFound, 404, "NoSuchKey", "if-match on an absent key"), true
		}
		return preconditionFailed(), cur.etag != etag
	}
	return preconditionFailed(), cond.IsIfAbsent() && cur != nil && !s.racing(now, cur)
}

func (s *Store) racing(now time.Duration, cur *object) bool {
	return s.cfg.Profile == NonatomicCreate && now-cur.written < s.cfg.RaceWindow
}

func (s *Store) get(now time.Duration, req store.GetRequest) store.Result {
	obj := s.readable(now, req.Key)
	if obj == nil {
		return failure(store.NotFound, 404, "NoSuchKey", "no such key")
	}
	size := int64(len(obj.body))
	body, status := obj.body, 200
	if r := req.Range; r != nil {
		if r.Off >= size {
			return failure(store.Fatal, 416, "InvalidRange", "range starts past the end of the object")
		}
		body, status = body[r.Off:min(r.Off+r.Len, size)], 206
	}
	// No finer than what the headers of a real store say.
	age := now.Truncate(time.Second) - obj.written.Truncate(time.Second) - time.Second
	return store.Result{Outcome: store.OK, Status: status, ETag: obj.etag, Body: bytes.Clone(body), Size: size, Age: max(0, age)}
}

func (s *Store) list(now time.Duration, req store.ListRequest) store.Result {
	start, _ := slices.BinarySearch(s.index, req.Prefix)
	if req.StartAfter >= req.Prefix {
		i, found := slices.BinarySearch(s.index, req.StartAfter)
		if found {
			i++
		}
		start = max(start, i)
	}
	limit := req.Limit()
	r := store.Result{Outcome: store.OK, Status: 200}
	var expired []string
	for _, key := range s.index[start:] {
		if !strings.HasPrefix(key, req.Prefix) {
			break
		}
		e := s.entries[key]
		if e.obj == nil && now >= e.listUntil {
			expired = append(expired, key)
			continue
		}
		if now < e.listFrom {
			continue
		}
		if len(r.Objects) == limit {
			r.Truncated = true
			break
		}
		info := e.last
		if e.obj != nil {
			info = store.ObjectInfo{Key: key, Size: int64(len(e.obj.body)), ETag: e.obj.etag}
		}
		r.Objects = append(r.Objects, info)
	}
	for _, key := range expired {
		delete(s.entries, key)
		s.indexRemove(key)
	}
	return r
}

func (s *Store) delete(now time.Duration, key string) store.Result {
	e := s.entries[key]
	if e == nil || e.obj == nil {
		return store.Result{Outcome: store.OK, Status: 204}
	}
	if s.cfg.Profile == ListLag && now >= e.listFrom {
		e.last = store.ObjectInfo{Key: key, Size: int64(len(e.obj.body)), ETag: e.obj.etag}
		e.obj, e.listUntil = nil, now+s.lag()
	} else {
		delete(s.entries, key)
		s.indexRemove(key)
	}
	return store.Result{Outcome: store.OK, Status: 204}
}

// readable is what GET and HEAD see, which lags the truth under stale-get.
func (s *Store) readable(now time.Duration, key string) *object {
	if e := s.entries[key]; e != nil && e.obj != nil && now >= e.obj.visible {
		return e.obj
	}
	return nil
}

func (s *Store) indexInsert(key string) {
	if i, found := slices.BinarySearch(s.index, key); !found {
		s.index = slices.Insert(s.index, i, key)
	}
}

func (s *Store) indexRemove(key string) {
	if i, found := slices.BinarySearch(s.index, key); found {
		s.index = slices.Delete(s.index, i, i+1)
	}
}

// etagOf matches S3 single-part uploads: the quoted hex MD5 of the body.
func etagOf(body []byte) string {
	sum := md5.Sum(body)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func preconditionFailed() store.Result {
	return failure(store.PreconditionFailed, 412, "PreconditionFailed", "condition did not hold")
}

func failure(o store.Outcome, status int, code, msg string) store.Result {
	return store.Result{Outcome: o, Status: status, Code: code, Err: errors.New("memory: " + msg)}
}

// unsent is the result for a call whose context ended before it was sent:
// the caller cannot tell, so it is ambiguous, but nothing was applied.
func unsent(err error) store.Result {
	return store.Result{Outcome: store.Ambiguous, Err: err}
}
