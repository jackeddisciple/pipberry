package memory

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/store"
)

var ctx = context.Background()

func newStrong() *Store {
	return New(Config{Clock: env.NewManual(1), Seed: 1})
}

func put(s *Store, key, body string, cond store.Condition) store.Result {
	return s.Put(ctx, store.PutRequest{Key: key, Body: []byte(body), Cond: cond})
}

func expect(t *testing.T, r store.Result, want store.Outcome, status int, code string) {
	t.Helper()
	if r.Outcome != want || r.Status != status || r.Code != code {
		t.Fatalf("got %v (status %d code %q), want %v (status %d code %q)", r, r.Status, r.Code, want, status, code)
	}
}

func TestPutGetHeadDelete(t *testing.T) {
	s := newStrong()
	r := put(s, "a/b", "hello", store.IfAbsent())
	expect(t, r, store.OK, 200, "")
	sum := md5.Sum([]byte("hello"))
	if want := `"` + hex.EncodeToString(sum[:]) + `"`; r.ETag != want {
		t.Fatalf("etag %s, want quoted md5 %s", r.ETag, want)
	}
	g := s.Get(ctx, store.GetRequest{Key: "a/b"})
	expect(t, g, store.OK, 200, "")
	if string(g.Body) != "hello" || g.ETag != r.ETag || g.Size != 5 {
		t.Fatalf("get %q %v", g.Body, g)
	}
	h := s.Head(ctx, "a/b")
	expect(t, h, store.OK, 200, "")
	if h.ETag != r.ETag || h.Size != 5 || h.Body != nil {
		t.Fatalf("head %v", h)
	}
	expect(t, s.Delete(ctx, "a/b"), store.OK, 204, "")
	expect(t, s.Get(ctx, store.GetRequest{Key: "a/b"}), store.NotFound, 404, "NoSuchKey")
	expect(t, s.Head(ctx, "a/b"), store.NotFound, 404, "NotFound")
	expect(t, s.Delete(ctx, "a/b"), store.OK, 204, "")
	if s.Len() != 0 {
		t.Fatalf("len %d", s.Len())
	}
}

func TestConditionalPuts(t *testing.T) {
	s := newStrong()
	first := put(s, "k", "v1", store.IfAbsent())
	expect(t, put(s, "k", "v1", store.IfAbsent()), store.PreconditionFailed, 412, "PreconditionFailed")
	expect(t, put(s, "k", "other", store.IfAbsent()), store.PreconditionFailed, 412, "PreconditionFailed")
	expect(t, put(s, "missing", "x", store.IfMatch(first.ETag)), store.NotFound, 404, "NoSuchKey")
	expect(t, put(s, "k", "x", store.IfMatch(`"stale"`)), store.PreconditionFailed, 412, "PreconditionFailed")
	second := put(s, "k", "v2", store.IfMatch(first.ETag))
	expect(t, second, store.OK, 200, "")
	expect(t, put(s, "k", "v3", store.IfMatch(first.ETag)), store.PreconditionFailed, 412, "PreconditionFailed")
	expect(t, put(s, "k", "v4", store.Unconditional()), store.OK, 200, "")
	if got := s.Get(ctx, store.GetRequest{Key: "k"}); string(got.Body) != "v4" {
		t.Fatalf("body %q", got.Body)
	}
	if _, ok := s.Snapshot()["missing"]; ok {
		t.Fatal("failed if-match created the key")
	}
}

func TestChecksumIsVerified(t *testing.T) {
	s := newStrong()
	body := []byte("payload")
	bad := s.Put(ctx, store.PutRequest{Key: "k", Body: body, SHA256: sha256.Sum256([]byte("other"))})
	expect(t, bad, store.Transient, 400, "BadDigest")
	if s.Len() != 0 {
		t.Fatal("damaged upload stored")
	}
	expect(t, s.Put(ctx, store.PutRequest{Key: "k", Body: body, SHA256: sha256.Sum256(body)}), store.OK, 200, "")
}

func TestRangedGet(t *testing.T) {
	s := newStrong()
	put(s, "k", "0123456789", store.IfAbsent())
	put(s, "empty", "", store.IfAbsent())
	get := func(key string, off, n int64) store.Result {
		return s.Get(ctx, store.GetRequest{Key: key, Range: &store.ByteRange{Off: off, Len: n}})
	}
	if r := get("k", 2, 3); r.Outcome != store.OK || r.Status != 206 || string(r.Body) != "234" || r.Size != 10 {
		t.Fatalf("middle %v %q", r, r.Body)
	}
	if r := get("k", 7, 100); string(r.Body) != "789" || r.Size != 10 {
		t.Fatalf("clipped %v %q", r, r.Body)
	}
	if r := get("k", 9, 1); string(r.Body) != "9" {
		t.Fatalf("last byte %q", r.Body)
	}
	expect(t, get("k", 10, 1), store.Fatal, 416, "InvalidRange")
	expect(t, get("empty", 0, 1), store.Fatal, 416, "InvalidRange")
	expect(t, get("nope", 0, 1), store.NotFound, 404, "NoSuchKey")
	if r := s.Get(ctx, store.GetRequest{Key: "empty"}); r.Outcome != store.OK || r.Body == nil || len(r.Body) != 0 {
		t.Fatalf("empty object %v %#v", r, r.Body)
	}
}

func TestBodiesAreCopiedInAndOut(t *testing.T) {
	s := newStrong()
	in := []byte("abc")
	s.Put(ctx, store.PutRequest{Key: "k", Body: in})
	in[0] = 'X'
	out := s.Get(ctx, store.GetRequest{Key: "k"}).Body
	out[1] = 'Y'
	if got := s.Get(ctx, store.GetRequest{Key: "k"}).Body; string(got) != "abc" {
		t.Fatalf("stored bytes aliased: %q", got)
	}
}

func TestListPagesInKeyOrder(t *testing.T) {
	s := newStrong()
	for _, k := range []string{"log/3", "log/1", "log/10", "log/2", "logx", "a", "log/0/deep"} {
		put(s, k, k, store.IfAbsent())
	}
	r := s.List(ctx, store.ListRequest{Prefix: "log/"})
	expect(t, r, store.OK, 200, "")
	if want := []string{"log/0/deep", "log/1", "log/10", "log/2", "log/3"}; !slices.Equal(r.Keys(), want) || r.Truncated {
		t.Fatalf("keys %v truncated %v", r.Keys(), r.Truncated)
	}
	if r.Objects[1].Size != 5 || r.Objects[1].ETag == "" {
		t.Fatalf("info %+v", r.Objects[1])
	}
	r = s.List(ctx, store.ListRequest{Prefix: "log/", StartAfter: "log/10", Max: 1})
	if !slices.Equal(r.Keys(), []string{"log/2"}) || !r.Truncated {
		t.Fatalf("page %v truncated %v", r.Keys(), r.Truncated)
	}
	r = s.List(ctx, store.ListRequest{Prefix: "log/", StartAfter: "log/3", Max: 1})
	if len(r.Objects) != 0 || r.Truncated {
		t.Fatalf("past the end %v", r.Keys())
	}
	if r := s.List(ctx, store.ListRequest{StartAfter: "b"}); !slices.Equal(r.Keys(), []string{"log/0/deep", "log/1", "log/10", "log/2", "log/3", "logx"}) {
		t.Fatalf("start after only %v", r.Keys())
	}
}

func TestCountsOnlyRequestsThatWereSent(t *testing.T) {
	s := newStrong()
	put(s, "k", "v", store.IfAbsent())
	put(s, "k", "v", store.IfAbsent())
	s.Get(ctx, store.GetRequest{Key: "k"})
	s.Head(ctx, "k")
	s.List(ctx, store.ListRequest{})
	s.Delete(ctx, "k")
	expect(t, put(s, "", "v", store.IfAbsent()), store.Fatal, 0, "InvalidRequest")
	expect(t, s.Get(ctx, store.GetRequest{Key: "k", Range: &store.ByteRange{}}), store.Fatal, 0, "InvalidRequest")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	r := s.Put(canceled, store.PutRequest{Key: "late", Body: []byte("v")})
	if r.Outcome != store.Ambiguous || r.Err == nil {
		t.Fatalf("canceled put %v", r)
	}
	if want := (store.Usage{Put: 2, Get: 1, Head: 1, List: 1, Delete: 1}); s.Usage() != want {
		t.Fatalf("usage %v, want %v", s.Usage(), want)
	}
	if s.Len() != 0 {
		t.Fatal("canceled put was applied")
	}
}

// The sorted index and every operation agree with a plain map, for any
// sequence of operations on a strong store.
func TestStrongStoreMatchesAMapModel(t *testing.T) {
	keys := []string{"a", "a/1", "a/2", "a/10", "b/1", "b/1/x", "c"}
	rapid.Check(t, func(t *rapid.T) {
		s := newStrong()
		model := map[string][]byte{}
		for i := range rapid.IntRange(1, 60).Draw(t, "ops") {
			key := rapid.SampledFrom(keys).Draw(t, "key")
			body := []byte(fmt.Sprintf("v%d", i))
			switch rapid.IntRange(0, 5).Draw(t, "op") {
			case 0:
				r := s.Put(ctx, store.PutRequest{Key: key, Body: body})
				_, exists := model[key]
				if (r.Outcome == store.OK) == exists {
					t.Fatalf("if-absent put %s: %v with exists=%v", key, r, exists)
				}
				if !exists {
					model[key] = body
				}
			case 1:
				s.Put(ctx, store.PutRequest{Key: key, Body: body, Cond: store.Unconditional()})
				model[key] = body
			case 2:
				etag := s.Head(ctx, key).ETag
				if r := s.Put(ctx, store.PutRequest{Key: key, Body: body, Cond: store.IfMatch(etag + "x")}); r.Outcome == store.OK {
					t.Fatalf("wrong etag accepted: %v", r)
				}
				if etag != "" {
					s.Put(ctx, store.PutRequest{Key: key, Body: body, Cond: store.IfMatch(etag)})
					model[key] = body
				}
			case 3:
				s.Delete(ctx, key)
				delete(model, key)
			case 4:
				r := s.Get(ctx, store.GetRequest{Key: key})
				want, ok := model[key]
				if ok != (r.Outcome == store.OK) || !bytes.Equal(r.Body, want) {
					t.Fatalf("get %s: %v %q, model %q", key, r, r.Body, want)
				}
			case 5:
				prefix := rapid.SampledFrom([]string{"", "a", "a/", "b/1", "z"}).Draw(t, "prefix")
				after := rapid.SampledFrom(append([]string{""}, keys...)).Draw(t, "after")
				limit := rapid.IntRange(1, 4).Draw(t, "max")
				r := s.List(ctx, store.ListRequest{Prefix: prefix, StartAfter: after, Max: limit})
				var want []string
				for k := range model {
					if strings.HasPrefix(k, prefix) && k > after {
						want = append(want, k)
					}
				}
				slices.Sort(want)
				truncated := len(want) > limit
				want = want[:min(limit, len(want))]
				if !slices.Equal(r.Keys(), want) || r.Truncated != truncated {
					t.Fatalf("list %q after %q max %d: %v truncated=%v, want %v truncated=%v", prefix, after, limit, r.Keys(), r.Truncated, want, truncated)
				}
			}
		}
		snap := s.Snapshot()
		if len(snap) != len(model) {
			t.Fatalf("snapshot %d keys, model %d", len(snap), len(model))
		}
		for k, v := range model {
			if !bytes.Equal(snap[k], v) {
				t.Fatalf("snapshot %s = %q, model %q", k, snap[k], v)
			}
		}
	})
}

// The simulator's store is as vague about ages as a real one.
func TestAgesAreNeverTooHigh(t *testing.T) {
	clock := env.NewManual(1)
	s := New(Config{Clock: clock, Seed: 1})
	clock.Advance(1700 * time.Millisecond)
	s.Put(t.Context(), store.PutRequest{Key: "agents/a.json", Body: []byte("x")})
	written, most := clock.Now(), time.Duration(0)
	for range 100 {
		clock.Advance(130 * time.Millisecond)
		age, is := s.Get(t.Context(), store.GetRequest{Key: "agents/a.json"}).Age, clock.Now()-written
		if age > is || age < is-2*time.Second || age < 0 {
			t.Fatalf("age %v after %v", age, is)
		}
		most = max(most, age)
	}
	if most < 11*time.Second {
		t.Fatalf("no older than %v after 13s", most)
	}
}
