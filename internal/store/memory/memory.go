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
}

// Store is safe for concurrent use. Given the same Config and the same
// sequence of calls it returns the same results.
type Store struct {
	mu      sync.Mutex
	cfg     Config
	clock   env.Clock
	rand    *rand.Rand
	entries map[string]*entry
	index   []string
	version uint64
	usage   store.Counter
}

type entry struct {
	obj *object
}

type object struct {
	body    []byte
	etag    string
	version uint64
}

var _ store.Store = (*Store)(nil)

func New(cfg Config) *Store {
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
	s.begin(store.OpPut)
	if damaged {
		return failure(store.Transient, 400, "BadDigest", "sha256 does not match the body")
	}
	return s.put(req.Key, body, req.Cond)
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
	s.begin(store.OpGet)
	return s.get(req)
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
	s.begin(store.OpHead)
	obj := s.live(key)
	if obj == nil {
		return failure(store.NotFound, 404, "NotFound", "no such key")
	}
	return store.Result{Outcome: store.OK, Status: 200, ETag: obj.etag, Size: int64(len(obj.body))}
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
	s.begin(store.OpList)
	return s.list(req)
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
	s.begin(store.OpDelete)
	return s.delete(key)
}

// Usage counts every request that reached the store, faulted or not.
func (s *Store) Usage() store.Usage { return s.usage.Usage() }

// Snapshot copies the true contents, ignoring any lagging views.
func (s *Store) Snapshot() map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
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

func (s *Store) begin(op store.Op) {
	s.usage.Add(op)
}

func (s *Store) put(key string, body []byte, cond store.Condition) store.Result {
	e := s.entries[key]
	var cur *object
	if e != nil {
		cur = e.obj
	}
	if etag, ok := cond.ETag(); ok {
		if cur == nil {
			return failure(store.NotFound, 404, "NoSuchKey", "if-match on an absent key")
		}
		if cur.etag != etag {
			return preconditionFailed()
		}
	} else if cond.IsIfAbsent() && cur != nil {
		return preconditionFailed()
	}
	s.version++
	obj := &object{body: body, etag: etagOf(body), version: s.version}
	if e == nil {
		e = &entry{}
		s.entries[key] = e
		s.indexInsert(key)
	}
	e.obj = obj
	return store.Result{Outcome: store.OK, Status: 200, ETag: obj.etag}
}

func (s *Store) get(req store.GetRequest) store.Result {
	obj := s.live(req.Key)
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
	return store.Result{Outcome: store.OK, Status: status, ETag: obj.etag, Body: bytes.Clone(body), Size: size}
}

func (s *Store) list(req store.ListRequest) store.Result {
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
	for _, key := range s.index[start:] {
		if !strings.HasPrefix(key, req.Prefix) {
			break
		}
		obj := s.entries[key].obj
		if obj == nil {
			continue
		}
		if len(r.Objects) == limit {
			r.Truncated = true
			break
		}
		r.Objects = append(r.Objects, store.ObjectInfo{Key: key, Size: int64(len(obj.body)), ETag: obj.etag})
	}
	return r
}

func (s *Store) delete(key string) store.Result {
	if e := s.entries[key]; e != nil && e.obj != nil {
		delete(s.entries, key)
		s.indexRemove(key)
	}
	return store.Result{Outcome: store.OK, Status: 204}
}

func (s *Store) live(key string) *object {
	if e := s.entries[key]; e != nil {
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
