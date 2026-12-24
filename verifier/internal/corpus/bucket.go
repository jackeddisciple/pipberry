// Package corpus damages snapshots in every way the verifier claims to
// notice.
package corpus

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/jackeddisciple/pipberry/verifier"
	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// object is a decoded JSON object. Numbers stay as written.
type object = map[string]any

// bucket is a snapshot that is being damaged.
type bucket struct {
	verifier.Files
	*rand.Rand
}

func (b *bucket) load(key string) object {
	d := json.NewDecoder(bytes.NewReader(b.Files[key]))
	d.UseNumber()
	var o object
	if err := d.Decode(&o); err != nil {
		panic(fmt.Sprintf("%s: %v", key, err))
	}
	return o
}

func (b *bucket) store(key string, o object) { b.Files[key] = canonical(nil, o) }

// canonical writes the one form records are hashed in.
func canonical(out []byte, v any) []byte {
	switch v := v.(type) {
	case object:
		out = append(out, '{')
		for i, name := range slices.Sorted(maps.Keys(v)) {
			if i > 0 {
				out = append(out, ',')
			}
			out = canonical(append(canonical(out, name), ':'), v[name])
		}
		return append(out, '}')
	case []any:
		out = append(out, '[')
		for i, item := range v {
			if i > 0 {
				out = append(out, ',')
			}
			out = canonical(out, item)
		}
		return append(out, ']')
	case string:
		out = append(out, '"')
		for _, r := range v {
			switch {
			case r == '"' || r == '\\':
				out = append(out, '\\', byte(r))
			case r < 0x20:
				i := strings.IndexRune("\b\f\n\r\t", r)
				if i >= 0 {
					out = append(out, '\\', "bfnrt"[i])
				} else {
					out = fmt.Appendf(out, `\u%04x`, r)
				}
			default:
				out = utf8.AppendRune(out, r)
			}
		}
		return append(out, '"')
	case json.Number:
		return append(out, v...)
	case uint64:
		return strconv.AppendUint(out, v, 10)
	case bool:
		return strconv.AppendBool(out, v)
	}
	panic(fmt.Sprintf("cannot write a %T", v))
}

func num(v any) uint64 {
	switch v := v.(type) {
	case uint64:
		return v
	case json.Number:
		n, err := strconv.ParseUint(v.String(), 10, 64)
		if err != nil {
			panic(err)
		}
		return n
	}
	panic(fmt.Sprintf("%T is not a number", v))
}

func objects(v any) []object {
	list, _ := v.([]any)
	out := make([]object, len(list))
	for i, item := range list {
		out[i] = item.(object)
	}
	return out
}

// keys lists the keys of one kind, in order.
func (b *bucket) keys(kind wire.KeyKind) []string {
	var out []string
	for _, key := range slices.Sorted(maps.Keys(b.Files)) {
		if wire.ParseKey(key).Kind == kind {
			out = append(out, key)
		}
	}
	return out
}

// pick returns one of the items that qualify.
func pick[T any](b *bucket, items []T, ok func(T) bool) (T, bool) {
	var fit []T
	for _, item := range items {
		if ok(item) {
			fit = append(fit, item)
		}
	}
	if len(fit) == 0 {
		var zero T
		return zero, false
	}
	return fit[b.IntN(len(fit))], true
}

func record(cg string, gen uint64) string { return wire.CommitName(cg, gen) }

func checkpoint(cg string, gen uint64) string {
	return wire.Key{Kind: wire.CheckpointKey, CG: cg, Gen: gen}.String()
}

func (b *bucket) has(key string) bool { _, ok := b.Files[key]; return ok }

func (b *bucket) head(cg string) uint64 {
	gen := uint64(0)
	for b.has(record(cg, gen+1)) {
		gen++
	}
	return gen
}

// relink rewrites everything after a changed record so that it hangs
// together again, as if a writer had really gone on from there: links,
// checkpoint anchors and the entries manifests repeat.
func (b *bucket) relink(cg string, from uint64) {
	for gen := from; b.has(record(cg, gen)); gen++ {
		sum := wire.Sum(b.Files[record(cg, gen)]).String()
		if key := checkpoint(cg, gen); b.has(key) {
			ck := b.load(key)
			ck["sha256"] = sum
			for _, m := range objects(ck["manifest"].(object)["commits"]) {
				if at := num(m["gen"]); at >= from {
					m["entries"] = named(b.load(record(cg, at)))
				}
			}
			b.seal(key, ck)
		}
		if key := record(cg, gen+1); b.has(key) {
			next := b.load(key)
			next["prev"].(object)["sha256"] = sum
			b.store(key, next)
		}
	}
}

// named is a record's entries as a manifest repeats them.
func named(c object) any {
	for _, e := range objects(c["entries"]) {
		for _, r := range objects(e["blocks"]) {
			if data := dataOf(r); data != nil {
				delete(r, "data")
				r["inline"] = uint64(len(data))
			}
		}
	}
	return c["entries"]
}

// dataOf is the block a reference holds itself, or nil.
func dataOf(ref object) []byte {
	s, ok := ref["data"].(string)
	if !ok {
		return nil
	}
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

// seal stores a checkpoint with the digest it should have, and tells the
// next checkpoint.
func (b *bucket) seal(key string, ck object) {
	if ck["format"] = uint64(2); hasInline(ck) {
		ck["format"] = uint64(3)
	}
	ck["digest"] = wire.Hash{}.String()
	ck["digest"] = wire.Sum(canonical(nil, ck)).String()
	b.store(key, ck)
	k := wire.ParseKey(key)
	for _, other := range b.keys(wire.CheckpointKey) {
		o := wire.ParseKey(other)
		if o.CG != k.CG || o.Gen <= k.Gen {
			continue
		}
		next := b.load(other)
		if prev, ok := next["prev"].(object); ok && num(prev["gen"]) == k.Gen {
			prev["sha256"] = wire.Sum(b.Files[key]).String()
			b.seal(other, next)
		}
	}
}

// tip is a group's state at its head.
type tip struct {
	cg, owner string
	head      uint64
	epoch     uint64
	sealed    bool
	next      map[wire.Partition]uint64
	logStart  map[wire.Partition]uint64
	last      object
}

func partitionOf(o object) wire.Partition {
	return wire.Partition{Topic: o["topic"].(string), Index: uint32(num(o["partition"]))}
}

func (b *bucket) tip(cg string) tip {
	t := tip{cg: cg, head: b.head(cg), next: map[wire.Partition]uint64{}, logStart: map[wire.Partition]uint64{}}
	for gen := uint64(1); gen <= t.head; gen++ {
		c := b.load(record(cg, gen))
		t.last, t.epoch = c, num(c["epoch"])
		switch c["kind"] {
		case "genesis":
			t.owner = c["genesis"].(object)["owner"].(string)
			for _, p := range objects(c["genesis"].(object)["partitions"]) {
				t.next[partitionOf(p)] = 0
			}
		case "epoch_change":
			t.owner, t.sealed = c["change"].(object)["owner"].(string), false
		case "seal":
			t.sealed = true
		case "append":
			for _, e := range objects(c["entries"]) {
				t.next[partitionOf(e)] = num(e["offsets"].(object)["last"]) + 1
			}
		case "trim":
			for _, e := range objects(c["trims"]) {
				t.logStart[partitionOf(e)] = num(e["log_start"])
			}
		}
	}
	return t
}

// add commits a record after the head, valid but for what is in the body.
func (b *bucket) add(t *tip, epoch uint64, kind, body string, v any) {
	o := object{
		"format": uint64(1), "cluster": t.last["cluster"], "cg": t.cg, "gen": t.head + 1, "kind": kind, "epoch": epoch,
		"writer": t.last["writer"], "created_ms": t.last["created_ms"], body: v,
		"prev": object{"gen": t.head, "sha256": wire.Sum(b.Files[record(t.cg, t.head)]).String()},
	}
	o["writer"] = object{"agent": t.owner, "attempt": t.last["writer"].(object)["attempt"]}
	t.head++
	t.last = o
	b.store(record(t.cg, t.head), o)
}

// batch is one block reference in the chain. segment is empty if the record
// holds the block.
type batch struct {
	cg          string
	gen         uint64
	entry, at   int
	part        wire.Partition
	first, last uint64
	ref         object
	segment     string
	live        bool
}

func (b *bucket) batches() []batch {
	var out []batch
	for _, cg := range b.groups() {
		t := b.tip(cg)
		for gen := uint64(1); gen <= t.head; gen++ {
			for i, e := range objects(b.load(record(cg, gen))["entries"]) {
				first := num(e["offsets"].(object)["first"])
				for j, r := range objects(e["blocks"]) {
					last := first + num(r["records"]) - 1
					p := partitionOf(e)
					segment, _ := r["segment"].(string)
					out = append(out, batch{cg, gen, i, j, p, first, last, r, segment, last >= t.logStart[p]})
					first = last + 1
				}
			}
		}
	}
	return out
}

func (b *bucket) groups() []string {
	var out []string
	for _, key := range b.keys(wire.CommitKey) {
		if cg := wire.ParseKey(key).CG; !slices.Contains(out, cg) {
			out = append(out, cg)
		}
	}
	return out
}

// edit changes a batch's reference, or its entry, and relinks the chain.
func (b *bucket) edit(x batch, change func(entry, ref object)) {
	key := record(x.cg, x.gen)
	c := b.load(key)
	e := objects(c["entries"])[x.entry]
	change(e, objects(e["blocks"])[x.at])
	b.store(key, c)
	b.relink(x.cg, x.gen)
}
