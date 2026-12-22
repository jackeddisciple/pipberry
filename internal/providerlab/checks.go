package providerlab

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/store"
)

func (t *trial) fact(what, format string, args ...any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.res.Facts == nil {
		t.res.Facts = map[string]string{}
	}
	t.res.Facts[what] = fmt.Sprintf(format, args...)
}

// recorded ends the suite without a verdict on the provider.
func (t *trial) recorded(what, format string, args ...any) {
	t.fact(what, format, args...)
	t.mu.Lock()
	t.res.Status = Recorded
	t.mu.Unlock()
}

// upload stores body as the single part of a new upload of key.
func (t *trial) upload(s Client, key string, body []byte) (id, etag string) {
	t.settle("start an upload of "+key, func() store.Result {
		var r store.Result
		id, r = s.CreateUpload(t.ctx, key)
		return t.accepted("start an upload", r)
	})
	part, _ := t.settle("upload a part of "+key, func() store.Result {
		return t.accepted("upload a part", s.UploadPart(t.ctx, key, id, 1, body))
	})
	return id, part.ETag
}

func (t *trial) accepted(what string, r store.Result) store.Result {
	if r.Outcome != store.OK && !r.Outcome.Retryable() && r.Outcome != store.Exhausted {
		t.stop("%s: %v", what, r)
	}
	return r
}

var multipartRace = Suite{
	ID: "PL-09", Name: "multipart completion race", Criterion: "one winner, loser aborted",
	Project: func(p Params) store.Usage {
		n := uint64(p.part(20))
		return store.Usage{Put: 6 * n, Get: n, Delete: n}
	},
	run: func(t *trial) {
		clients := t.clients(2)
		t.each(t.p.part(20), races, func(i int) {
			key := fmt.Sprintf("parts/%06d.bin", i)
			var ids, etags [2]string
			entries := make([]entry, 2)
			for w := range 2 {
				entries[w].body = body("PL-09", i, w)
				ids[w], etags[w] = t.upload(clients[w], key, entries[w].body)
			}
			var got [2]store.Result
			t.race(2, func(w int) {
				var doubt bool
				got[w], doubt = t.settle("complete "+key, func() store.Result { return clients[w].CompleteUpload(t.ctx, key, ids[w], etags[w:w+1]) })
				if doubt && got[w].Outcome != store.OK {
					held := t.get(clients[w], key)
					entries[w].won = string(held.Body) == string(entries[w].body)
					return
				}
				entries[w].won = got[w].Outcome == store.OK
			})
			for w := range 2 {
				t.count("complete_"+got[w].Outcome.String(), 1)
				if got[w].Outcome == store.Fatal {
					t.recorded("conditional_completion", "unsupported: %d %s", got[w].Status, got[w].Code)
				}
				if !entries[w].won {
					clients[w].AbortUpload(t.ctx, key, ids[w])
				}
			}
			if got[0].Outcome == store.Fatal || got[1].Outcome == store.Fatal {
				t.tried()
				return
			}
			t.judge(key, entries, clients[i%2])
		})
	},
}

var deleteRace = Suite{
	ID: "PL-10", Name: "delete versus conditional create", Criterion: "409 or a consistent outcome",
	Project: func(p Params) store.Usage {
		n := uint64(p.part(10))
		return store.Usage{Put: 2 * n, Get: n, Delete: n}
	},
	run: func(t *trial) {
		creator, deleter := t.client(ClientConfig{}), t.client(ClientConfig{})
		t.each(t.p.part(10), races, func(i int) {
			key := fmt.Sprintf("reused/%06d.json", i)
			before, after := body("PL-10", i, 0), body("PL-10", i, 1)
			t.mustPut(creator, store.PutRequest{Key: key, Body: before})
			var created, deleted store.Result
			t.race(2, func(w int) {
				if w == 0 {
					first := true
					created = t.put(creator, store.PutRequest{Key: key, Body: after}, func(r store.Result) {
						if first {
							t.count("create_"+r.Outcome.String(), 1)
						}
						first = false
					})
					return
				}
				deleted = deleter.Delete(t.ctx, key)
				t.count("delete_"+deleted.Outcome.String(), 1)
			})
			got := t.get(deleter, key)
			t.tried()
			holds := string(got.Body)
			switch {
			case created.Outcome == store.OK && holds != string(after):
				t.violated("%s: created after a delete, and holds %q", key, holds)
			case created.Outcome != store.OK && deleted.Outcome == store.OK && got.Outcome != store.NotFound:
				t.violated("%s: the create was refused and the delete done, and it holds %q", key, holds)
			case got.Outcome == store.OK && holds != string(after) && holds != string(before):
				t.violated("%s: holds %q, which nobody wrote", key, holds)
			}
		})
	},
}

var checksums = Suite{
	ID: "PL-12", Name: "checksum enforcement", Criterion: "a PUT with a wrong SHA-256 is rejected and leaves the key free",
	Project: func(p Params) store.Usage {
		n := uint64(p.part(50))
		return store.Usage{Put: 2 * n, Get: 2 * n}
	},
	run: func(t *trial) {
		s := t.client(ClientConfig{})
		for i := range t.p.part(50) {
			key, good := fmt.Sprintf("summed/%04d.json", i), body("PL-12", i, 0)
			r, _ := t.once("put "+key, func() store.Result {
				return t.refusal(s.Put(t.ctx, store.PutRequest{Key: key, Body: good, SHA256: [32]byte{1, 2, 3}}))
			})
			got := t.get(s, key)
			if r.Outcome == store.OK {
				t.recorded("wrong_checksum", "accepted, so damage on the way is not noticed")
				continue
			}
			t.fact("wrong_checksum", "rejected: %d %s", r.Status, r.Code)
			if got.Outcome != store.NotFound {
				t.violated("%s: a rejected PUT stored %q", key, got.Body)
				continue
			}
			t.mustPut(s, store.PutRequest{Key: key, Body: good})
			if got := t.get(s, key); string(got.Body) != string(good) {
				t.violated("%s: the correct PUT after it stored %q", key, got.Body)
			}
		}
	},
}

// refusal turns the 400 that a wrong checksum deserves into an answer that
// decides something, as it would for a caller whose bytes really are wrong.
func (t *trial) refusal(r store.Result) store.Result {
	if r.Status == 400 {
		r.Outcome = store.PreconditionFailed
	}
	return r
}

var etags = Suite{
	ID: "PL-13", Name: "ETag behavior", Criterion: "recorded, and stable enough for If-Match",
	Project: func(p Params) store.Usage {
		n := uint64(p.part(200))
		return store.Usage{Put: 7 * n, Get: n, Head: n, List: n}
	},
	run: func(t *trial) {
		s := t.client(ClientConfig{})
		for i := range t.p.part(200) {
			key, a, b := fmt.Sprintf("tagged/%04d.json", i), body("PL-13", i, 0), body("PL-13", i, 1)
			put := func(b []byte, c store.Condition) store.Result {
				return t.put(s, store.PutRequest{Key: key, Body: b, Cond: c})
			}
			first := t.mustPut(s, store.PutRequest{Key: key, Body: a}).ETag
			sum := md5.Sum(a)
			t.fact("single_part", "%s", map[bool]string{true: "MD5 of the body", false: "opaque"}[strings.Trim(first, `"`) == hex.EncodeToString(sum[:])])

			seen := map[string]string{"GET": t.get(s, key).ETag}
			head, _ := t.settle("head "+key, func() store.Result { return s.Head(t.ctx, key) })
			seen["HEAD"] = head.ETag
			list, _ := t.settle("list "+key, func() store.Result { return s.List(t.ctx, store.ListRequest{Prefix: key}) })
			if len(list.Objects) == 1 {
				seen["LIST"] = list.Objects[0].ETag
			}
			t.tried()
			for how, e := range seen {
				if e != first {
					t.violated("%s: PUT says %s, %s says %s", key, first, how, e)
				}
			}
			again := put(a, store.Unconditional()).ETag
			t.fact("same_bytes_again", "%s", map[bool]string{true: "same ETag", false: "new ETag"}[again == first])
			other := put(b, store.IfMatch(again))
			if other.Outcome != store.OK || other.ETag == again {
				t.violated("%s: other bytes on top of %s: %v", key, again, other)
			}
			if r := put(a, store.IfMatch(again)); r.Outcome != store.PreconditionFailed {
				t.violated("%s: If-Match with an old ETag: %v", key, r)
			}
			id, part := t.upload(s, key+".parts", a)
			whole, _ := t.settle("complete "+key, func() store.Result { return s.CompleteUpload(t.ctx, key+".parts", id, []string{part}) })
			switch tag := strings.Trim(whole.ETag, `"`); {
			case whole.Outcome != store.OK:
				t.fact("multipart", "conditional completion unsupported: %d %s", whole.Status, whole.Code)
			case strings.HasSuffix(tag, "-1"):
				t.fact("multipart", "a hash with the number of parts")
			case tag == hex.EncodeToString(sum[:]):
				t.fact("multipart", "MD5 of the body")
			default:
				t.fact("multipart", "opaque")
			}
			if whole.Outcome != store.OK {
				s.AbortUpload(t.ctx, key+".parts", id)
			}
		}
	},
}
