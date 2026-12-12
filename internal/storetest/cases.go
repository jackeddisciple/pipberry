package storetest

import (
	"crypto/sha256"
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Cases lists every conformance case in a fixed order.
func Cases() []Case {
	return slices.Concat(basicCases(), createCases(), readCases(), guardCases(), listCases(), ifMatchCases(), checksumCases(), rangeCases())
}

func basicCases() []Case {
	return []Case{
		{"basic/get-missing", Basic, "GET of an absent key is not found", func(t T, fx Fixture, _ options) {
			expect(t, "get", fx.Store.Get(t.Context(), store.GetRequest{Key: "missing"}), store.NotFound)
		}},
		{"basic/head-missing", Basic, "HEAD of an absent key is not found", func(t T, fx Fixture, _ options) {
			expect(t, "head", fx.Store.Head(t.Context(), "missing"), store.NotFound)
		}},
		{"basic/put-get-round-trip", Basic, "an object reads back byte for byte with its etag", func(t T, fx Fixture, _ options) {
			b := data(1500, 1)
			r := mustPut(t, fx.Store, "a/b/c.json", b, store.Unconditional())
			settle(fx)
			expectBody(t, fx.Store, "a/b/c.json", b, r.ETag)
		}},
		{"basic/overwrite-replaces", Basic, "an unconditional put replaces the object and its etag", func(t T, fx Fixture, _ options) {
			r1 := mustPut(t, fx.Store, "k", data(64, 1), store.Unconditional())
			settle(fx)
			r2 := mustPut(t, fx.Store, "k", data(64, 2), store.Unconditional())
			if r1.ETag == r2.ETag {
				t.Fatalf("etag %s unchanged by an overwrite with new bytes", r1.ETag)
			}
			settle(fx)
			expectBody(t, fx.Store, "k", data(64, 2), r2.ETag)
		}},
		{"basic/head-reports-size-and-etag", Basic, "HEAD reports the size and a stable etag", func(t T, fx Fixture, _ options) {
			r := mustPut(t, fx.Store, "k", data(100, 3), store.IfAbsent())
			settle(fx)
			for range 2 {
				h := fx.Store.Head(t.Context(), "k")
				expect(t, "head", h, store.OK)
				if h.Size != 100 || h.ETag != r.ETag {
					t.Fatalf("head: size %d etag %s, want 100 %s", h.Size, h.ETag, r.ETag)
				}
			}
		}},
		{"basic/empty-object", Basic, "a zero-length object round-trips", func(t T, fx Fixture, _ options) {
			mustPut(t, fx.Store, "empty", nil, store.IfAbsent())
			settle(fx)
			expectBody(t, fx.Store, "empty", []byte{}, "")
			if h := fx.Store.Head(t.Context(), "empty"); h.Outcome != store.OK || h.Size != 0 {
				t.Fatalf("head: %v", h)
			}
		}},
		{"basic/large-object", Basic, "a multi-megabyte object round-trips", func(t T, fx Fixture, _ options) {
			b := data(3<<20+7, 4)
			r := mustPut(t, fx.Store, "big.seg", b, store.IfAbsent())
			settle(fx)
			expectBody(t, fx.Store, "big.seg", b, r.ETag)
		}},
		{"basic/delete-removes", Basic, "a deleted object is gone", func(t T, fx Fixture, _ options) {
			mustPut(t, fx.Store, "k", data(10, 5), store.IfAbsent())
			settle(fx)
			expect(t, "delete", fx.Store.Delete(t.Context(), "k"), store.OK)
			settle(fx)
			expectAbsent(t, fx.Store, "k")
		}},
		{"basic/delete-missing-is-ok", Basic, "deleting an absent key succeeds", func(t T, fx Fixture, _ options) {
			expect(t, "delete", fx.Store.Delete(t.Context(), "never/written"), store.OK)
		}},
		{"basic/invalid-keys-rejected", Basic, "keys that differ across providers are refused before sending", func(t T, fx Fixture, _ options) {
			for _, k := range []string{"", "/lead", "a//b", "a/../b", "trail/"} {
				expect(t, fmt.Sprintf("put %q", k), fx.Store.Put(t.Context(), store.PutRequest{Key: k, Body: []byte("x")}), store.Fatal)
				expect(t, fmt.Sprintf("get %q", k), fx.Store.Get(t.Context(), store.GetRequest{Key: k}), store.Fatal)
			}
			settle(fx)
			expectKeys(t, "list", list(t, fx.Store, store.ListRequest{}), nil)
		}},
	}
}

func createCases() []Case {
	return []Case{
		{"c1/create-absent", C1, "create-if-absent of a new key succeeds", func(t T, fx Fixture, _ options) {
			r := mustPut(t, fx.Store, "log/1", data(200, 1), store.IfAbsent())
			settle(fx)
			expectBody(t, fx.Store, "log/1", data(200, 1), r.ETag)
		}},
		{"c1/create-existing-fails", C1, "create-if-absent of an existing key is 412 and changes nothing", func(t T, fx Fixture, _ options) {
			r := mustPut(t, fx.Store, "log/1", data(200, 1), store.IfAbsent())
			settle(fx)
			expect(t, "second create", fx.Store.Put(t.Context(), store.PutRequest{Key: "log/1", Body: data(200, 2)}), store.PreconditionFailed)
			settle(fx)
			expectBody(t, fx.Store, "log/1", data(200, 1), r.ETag)
		}},
		{"c1/identical-retry-fails", C1, "an identical retry is 412 and the read-back is ours", func(t T, fx Fixture, _ options) {
			b := data(300, 7)
			mustPut(t, fx.Store, "log/1", b, store.IfAbsent())
			settle(fx)
			expect(t, "retry", fx.Store.Put(t.Context(), store.PutRequest{Key: "log/1", Body: b}), store.PreconditionFailed)
			expectBody(t, fx.Store, "log/1", b, "")
		}},
		{"c1/race-one-winner", C1, "of concurrent creates exactly one wins and its bytes are stored", func(t T, fx Fixture, o options) {
			for trial := range o.trials {
				key := fmt.Sprintf("race/%d", trial)
				rs := race(o.writers, func(w int) store.Result {
					return fx.Store.Put(t.Context(), store.PutRequest{Key: key, Body: data(64, byte(w))})
				})
				won := winners(t, rs, true)
				if len(won) != 1 {
					t.Fatalf("trial %d: %d winners, want exactly 1", trial, len(won))
				}
				settle(fx)
				expectBody(t, fx.Store, key, data(64, byte(won[0])), rs[won[0]].ETag)
			}
		}},
		{"c1/create-after-delete", C1, "a deleted key can be created again", func(t T, fx Fixture, _ options) {
			mustPut(t, fx.Store, "k", data(10, 1), store.IfAbsent())
			settle(fx)
			expect(t, "delete", fx.Store.Delete(t.Context(), "k"), store.OK)
			settle(fx)
			r := mustPut(t, fx.Store, "k", data(10, 2), store.IfAbsent())
			settle(fx)
			expectBody(t, fx.Store, "k", data(10, 2), r.ETag)
		}},
		{"c1/quorum-loss/create-existing-fails", C1, "under quorum loss a create over an existing key still fails", func(t T, fx Fixture, _ options) {
			needDegrade(t, fx)
			r := mustPut(t, fx.Store, "log/1", data(50, 1), store.IfAbsent())
			settle(fx)
			fx.Degrade(true)
			got := fx.Store.Put(t.Context(), store.PutRequest{Key: "log/1", Body: data(50, 2)})
			fx.Degrade(false)
			expectNot(t, "create under quorum loss", got, store.OK)
			settle(fx)
			expectBody(t, fx.Store, "log/1", data(50, 1), r.ETag)
		}},
		{"c1/quorum-loss/race-at-most-one-winner", C1, "under quorum loss at most one concurrent create wins", func(t T, fx Fixture, o options) {
			needDegrade(t, fx)
			fx.Degrade(true)
			defer fx.Degrade(false)
			for trial := range o.trials {
				key := fmt.Sprintf("race/%d", trial)
				rs := race(o.writers, func(w int) store.Result {
					return fx.Store.Put(t.Context(), store.PutRequest{Key: key, Body: data(64, byte(w))})
				})
				if won := winners(t, rs, false); len(won) > 1 {
					t.Fatalf("trial %d: %d winners under quorum loss", trial, len(won))
				}
			}
		}},
	}
}

func readCases() []Case {
	return []Case{
		{"c2/read-after-create", C2, "a GET right after a create returns it", func(t T, fx Fixture, _ options) {
			r := mustPut(t, fx.Store, "log/1", data(80, 1), store.IfAbsent())
			expectBody(t, fx.Store, "log/1", data(80, 1), r.ETag)
		}},
		{"c2/head-after-create", C2, "a HEAD right after a create finds it", func(t T, fx Fixture, _ options) {
			r := mustPut(t, fx.Store, "log/1", data(80, 1), store.IfAbsent())
			h := fx.Store.Head(t.Context(), "log/1")
			expect(t, "head", h, store.OK)
			if h.Size != 80 || h.ETag != r.ETag {
				t.Fatalf("head: size %d etag %s", h.Size, h.ETag)
			}
		}},
		{"c2/missing-then-create-then-read", C2, "a key read as missing is visible right after it is created", func(t T, fx Fixture, _ options) {
			expect(t, "first get", fx.Store.Get(t.Context(), store.GetRequest{Key: "log/1"}), store.NotFound)
			mustPut(t, fx.Store, "log/1", data(80, 2), store.IfAbsent())
			expectBody(t, fx.Store, "log/1", data(80, 2), "")
		}},
		{"c2/read-after-overwrite", C2, "a GET right after an overwrite returns the new bytes", func(t T, fx Fixture, _ options) {
			mustPut(t, fx.Store, "hint.json", data(40, 1), store.Unconditional())
			settle(fx)
			r := mustPut(t, fx.Store, "hint.json", data(40, 2), store.Unconditional())
			expectBody(t, fx.Store, "hint.json", data(40, 2), r.ETag)
		}},
	}
}

func guardCases() []Case {
	return []Case{
		{"c3/guard-blocks-overwrite", C3, "through the guard a commit record can be created but never replaced", func(t T, fx Fixture, _ options) {
			g := store.Protect(fx.Store, store.RoleAgent)
			key := format.LogKey("orders.g0", 1)
			r := mustPut(t, g, key, data(90, 1), store.IfAbsent())
			settle(fx)
			for _, cond := range []store.Condition{store.Unconditional(), store.IfMatch(r.ETag)} {
				got := g.Put(t.Context(), store.PutRequest{Key: key, Body: data(90, 2), Cond: cond})
				if got.Outcome != store.Fatal || got.Code != "GuardRefused" {
					t.Fatalf("%v put of a commit record: %v", cond, got)
				}
			}
			settle(fx)
			expectBody(t, fx.Store, key, data(90, 1), r.ETag)
		}},
		{"c3/guard-blocks-delete", C3, "only the collector role can delete authoritative keys", func(t T, fx Fixture, _ options) {
			key := format.LogKey("orders.g0", 1)
			mustPut(t, fx.Store, key, data(90, 1), store.IfAbsent())
			settle(fx)
			if got := store.Protect(fx.Store, store.RoleAgent).Delete(t.Context(), key); got.Outcome != store.Fatal || got.Code != "GuardRefused" {
				t.Fatalf("agent delete: %v", got)
			}
			settle(fx)
			expectBody(t, fx.Store, key, data(90, 1), "")
			expect(t, "collector delete", store.Protect(fx.Store, store.RoleCollector).Delete(t.Context(), key), store.OK)
			settle(fx)
			expectAbsent(t, fx.Store, key)
		}},
	}
}

func listCases() []Case {
	return []Case{
		{"c4/list-after-create", C4, "a LIST right after a create includes it", func(t T, fx Fixture, _ options) {
			mustPut(t, fx.Store, "l/k", data(10, 1), store.IfAbsent())
			expectKeys(t, "list", list(t, fx.Store, store.ListRequest{Prefix: "l/"}), []string{"l/k"})
		}},
		{"c4/list-after-delete", C4, "a LIST right after a delete omits it", func(t T, fx Fixture, _ options) {
			mustPut(t, fx.Store, "l/k", data(10, 1), store.IfAbsent())
			settle(fx)
			expect(t, "delete", fx.Store.Delete(t.Context(), "l/k"), store.OK)
			expectKeys(t, "list", list(t, fx.Store, store.ListRequest{Prefix: "l/"}), nil)
		}},
		{"c4/list-order-and-prefix", C4, "LIST returns only the prefix, in byte order", func(t T, fx Fixture, _ options) {
			// No key here is the directory of another ("p" next to "p/a"):
			// MinIO accepts such pairs but then drops keys from LIST.
			for _, k := range []string{"p/b", "p/a0", "p/a", "q/a", "p/a-1", "p/c", "pa", "p.x"} {
				mustPut(t, fx.Store, k, []byte(k), store.IfAbsent())
			}
			settle(fx)
			expectKeys(t, "list", list(t, fx.Store, store.ListRequest{Prefix: "p/"}), []string{"p/a", "p/a-1", "p/a0", "p/b", "p/c"})
		}},
		{"c4/list-start-after", C4, "LIST starts strictly after StartAfter, present or not", func(t T, fx Fixture, _ options) {
			for _, k := range []string{"p/a", "p/b", "p/c", "p/d", "p/e"} {
				mustPut(t, fx.Store, k, []byte(k), store.IfAbsent())
			}
			settle(fx)
			for after, want := range map[string][]string{
				"p/b": {"p/c", "p/d", "p/e"}, "p/bb": {"p/c", "p/d", "p/e"}, "p/e": nil, "a": {"p/a", "p/b", "p/c", "p/d", "p/e"},
			} {
				expectKeys(t, "after "+after, list(t, fx.Store, store.ListRequest{Prefix: "p/", StartAfter: after}), want)
			}
		}},
		{"c4/list-pagination", C4, "pages of Max keys chain through StartAfter without gaps", func(t T, fx Fixture, _ options) {
			var all []string
			for i := range 7 {
				k := fmt.Sprintf("p/%02d", i)
				all = append(all, k)
				mustPut(t, fx.Store, k, nil, store.IfAbsent())
			}
			settle(fx)
			var got []string
			after := ""
			for page := 0; ; page++ {
				r := fx.Store.List(t.Context(), store.ListRequest{Prefix: "p/", StartAfter: after, Max: 3})
				expect(t, "page", r, store.OK)
				if len(r.Objects) > 3 || page > 3 {
					t.Fatalf("page %d has %d keys", page, len(r.Objects))
				}
				got = append(got, r.Keys()...)
				if !r.Truncated {
					break
				}
				after = r.Objects[len(r.Objects)-1].Key
			}
			expectKeys(t, "pages", got, all)
			r := store.ListAll(t.Context(), fx.Store, store.ListRequest{Prefix: "p/", Max: 2})
			expect(t, "list all", r, store.OK)
			expectKeys(t, "list all", r.Keys(), all)
		}},
		{"c4/list-generation-keys", C4, "padded generation keys list in numeric order from any point", func(t T, fx Fixture, _ options) {
			for _, g := range []uint64{1000, 2, 11, 1, 123456789, 99, 3, 10, 100, 9} {
				mustPut(t, fx.Store, format.LogKey("orders.g0", g), nil, store.IfAbsent())
			}
			settle(fx)
			r := store.ListAll(t.Context(), fx.Store, store.ListRequest{Prefix: "cg/orders.g0/log/", StartAfter: format.LogKey("orders.g0", 10)})
			expect(t, "list", r, store.OK)
			var gens []uint64
			for _, k := range r.Keys() {
				_, g, err := format.ParseLogKey(k)
				if err != nil {
					t.Fatalf("listed key %q: %v", k, err)
				}
				gens = append(gens, g)
			}
			if !slices.Equal(gens, []uint64{11, 99, 100, 1000, 123456789}) {
				t.Fatalf("generations %v", gens)
			}
		}},
		{"c4/list-reports-size-and-etag", C4, "LIST reports each object's size and etag", func(t T, fx Fixture, _ options) {
			want := map[string]store.Result{}
			for i, n := range []int{0, 5, 1000} {
				k := fmt.Sprintf("p/%d", i)
				want[k] = mustPut(t, fx.Store, k, data(n, byte(i)), store.IfAbsent())
				want[k] = store.Result{ETag: want[k].ETag, Size: int64(n)}
			}
			settle(fx)
			r := fx.Store.List(t.Context(), store.ListRequest{Prefix: "p/"})
			expect(t, "list", r, store.OK)
			if len(r.Objects) != 3 {
				t.Fatalf("listed %v", r.Keys())
			}
			for _, o := range r.Objects {
				if w := want[o.Key]; o.Size != w.Size || o.ETag != w.ETag {
					t.Fatalf("%s: size %d etag %s, want %d %s", o.Key, o.Size, o.ETag, w.Size, w.ETag)
				}
			}
		}},
		{"c4/list-empty-prefix", C4, "LIST of an unused prefix is empty and not truncated", func(t T, fx Fixture, _ options) {
			mustPut(t, fx.Store, "other/k", nil, store.IfAbsent())
			settle(fx)
			r := fx.Store.List(t.Context(), store.ListRequest{Prefix: "nothing/here/"})
			expect(t, "list", r, store.OK)
			if len(r.Objects) != 0 || r.Truncated {
				t.Fatalf("list: %v truncated=%v", r.Keys(), r.Truncated)
			}
		}},
	}
}

func ifMatchCases() []Case {
	return []Case{
		{"c5/if-match-current", C5, "If-Match with the current etag replaces the object", func(t T, fx Fixture, _ options) {
			r1 := mustPut(t, fx.Store, "hint.json", data(30, 1), store.IfAbsent())
			settle(fx)
			r2 := mustPut(t, fx.Store, "hint.json", data(30, 2), store.IfMatch(r1.ETag))
			if r2.ETag == r1.ETag {
				t.Fatalf("etag unchanged by a swap")
			}
			settle(fx)
			expectBody(t, fx.Store, "hint.json", data(30, 2), r2.ETag)
		}},
		{"c5/if-match-stale-fails", C5, "If-Match with a stale etag is 412 and changes nothing", func(t T, fx Fixture, _ options) {
			r1 := mustPut(t, fx.Store, "hint.json", data(30, 1), store.IfAbsent())
			settle(fx)
			r2 := mustPut(t, fx.Store, "hint.json", data(30, 2), store.IfMatch(r1.ETag))
			settle(fx)
			expect(t, "stale cas", fx.Store.Put(t.Context(), store.PutRequest{Key: "hint.json", Body: data(30, 3), Cond: store.IfMatch(r1.ETag)}), store.PreconditionFailed)
			settle(fx)
			expectBody(t, fx.Store, "hint.json", data(30, 2), r2.ETag)
		}},
		{"c5/if-match-missing-fails", C5, "If-Match on an absent key fails and creates nothing", func(t T, fx Fixture, _ options) {
			got := fx.Store.Put(t.Context(), store.PutRequest{Key: "hint.json", Body: data(30, 1), Cond: store.IfMatch(`"0123456789abcdef0123456789abcdef"`)})
			expect(t, "cas on absent key", got, store.NotFound, store.PreconditionFailed)
			settle(fx)
			expectAbsent(t, fx.Store, "hint.json")
		}},
		{"c5/if-match-race-one-winner", C5, "of concurrent swaps from one etag exactly one wins", func(t T, fx Fixture, o options) {
			for trial := range o.trials {
				key := fmt.Sprintf("hint/%d", trial)
				base := mustPut(t, fx.Store, key, data(20, 0xff), store.IfAbsent())
				settle(fx)
				rs := race(o.writers, func(w int) store.Result {
					return fx.Store.Put(t.Context(), store.PutRequest{Key: key, Body: data(20, byte(w)), Cond: store.IfMatch(base.ETag)})
				})
				won := winners(t, rs, true)
				if len(won) != 1 {
					t.Fatalf("trial %d: %d winners, want exactly 1", trial, len(won))
				}
				settle(fx)
				expectBody(t, fx.Store, key, data(20, byte(won[0])), rs[won[0]].ETag)
			}
		}},
		{"c5/quorum-loss/if-match-stale-fails", C5, "under quorum loss a stale If-Match still fails", func(t T, fx Fixture, _ options) {
			needDegrade(t, fx)
			r1 := mustPut(t, fx.Store, "hint.json", data(30, 1), store.IfAbsent())
			settle(fx)
			r2 := mustPut(t, fx.Store, "hint.json", data(30, 2), store.IfMatch(r1.ETag))
			settle(fx)
			fx.Degrade(true)
			got := fx.Store.Put(t.Context(), store.PutRequest{Key: "hint.json", Body: data(30, 3), Cond: store.IfMatch(r1.ETag)})
			fx.Degrade(false)
			expectNot(t, "stale cas under quorum loss", got, store.OK)
			settle(fx)
			expectBody(t, fx.Store, "hint.json", data(30, 2), r2.ETag)
		}},
	}
}

func checksumCases() []Case {
	return []Case{
		{"c6/correct-checksum-accepted", C6, "a put with the right SHA-256 is stored", func(t T, fx Fixture, _ options) {
			b := data(4096, 1)
			r := fx.Store.Put(t.Context(), store.PutRequest{Key: "seg", Body: b, SHA256: sha256.Sum256(b)})
			expect(t, "put", r, store.OK)
			settle(fx)
			expectBody(t, fx.Store, "seg", b, r.ETag)
		}},
		{"c6/wrong-checksum-rejected", C6, "a put whose SHA-256 does not match is rejected", func(t T, fx Fixture, _ options) {
			b := data(4096, 1)
			r := fx.Store.Put(t.Context(), store.PutRequest{Key: "seg", Body: b, SHA256: sha256.Sum256(data(4096, 2)), Cond: store.Unconditional()})
			expectNot(t, "damaged put", r, store.OK)
			settle(fx)
			expectAbsent(t, fx.Store, "seg")
		}},
		{"c6/wrong-checksum-does-not-take-slot", C6, "a damaged create leaves the slot free for the real one", func(t T, fx Fixture, _ options) {
			b := data(512, 9)
			bad := fx.Store.Put(t.Context(), store.PutRequest{Key: "log/1", Body: b, SHA256: sha256.Sum256(data(512, 8))})
			expectNot(t, "damaged create", bad, store.OK)
			r := fx.Store.Put(t.Context(), store.PutRequest{Key: "log/1", Body: b, SHA256: sha256.Sum256(b)})
			expect(t, "real create", r, store.OK)
			settle(fx)
			expectBody(t, fx.Store, "log/1", b, r.ETag)
		}},
	}
}

func rangeCases() []Case {
	ranged := func(name, doc string, off, n int64, lo, hi int) Case {
		return Case{"c7/" + name, C7, doc, func(t T, fx Fixture, _ options) {
			b := data(1000, 3)
			r := mustPut(t, fx.Store, "seg", b, store.IfAbsent())
			settle(fx)
			g := fx.Store.Get(t.Context(), store.GetRequest{Key: "seg", Range: &store.ByteRange{Off: off, Len: n}})
			expect(t, "ranged get", g, store.OK)
			if string(g.Body) != string(b[lo:hi]) || g.Size != 1000 || g.ETag != r.ETag {
				t.Fatalf("range [%d,+%d): %d bytes, size %d, etag %s; want bytes [%d,%d) of 1000", off, n, len(g.Body), g.Size, g.ETag, lo, hi)
			}
		}}
	}
	return []Case{
		ranged("range-middle", "a range inside the object returns exactly those bytes", 100, 50, 100, 150),
		ranged("range-clipped-at-end", "a range running past the end returns the tail", 990, 50, 990, 1000),
		ranged("range-whole-object", "a range covering the object returns all of it", 0, 1000, 0, 1000),
		ranged("range-last-byte", "a one-byte range at the end works", 999, 1, 999, 1000),
		{"c7/range-past-end-rejected", C7, "a range starting past the end is refused", func(t T, fx Fixture, _ options) {
			mustPut(t, fx.Store, "seg", data(1000, 3), store.IfAbsent())
			settle(fx)
			g := fx.Store.Get(t.Context(), store.GetRequest{Key: "seg", Range: &store.ByteRange{Off: 1000, Len: 1}})
			expectNot(t, "range past the end", g, store.OK, store.NotFound)
		}},
	}
}
