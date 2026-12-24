package corpus

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"slices"

	"github.com/jackeddisciple/pipberry/verifier"
	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// Class is one way a bucket goes bad.
type Class struct {
	Name, About string
	// Codes are what a deep audit must report, and Also what it may report
	// on top, depending on where the damage lands. Nothing else may appear.
	Codes, Also []verifier.Code
	// apply damages a bucket, or returns false if it has nothing to damage
	// in this way.
	apply func(b *bucket) bool
}

// Apply returns a damaged copy of a snapshot. The seed picks the place.
func (c Class) Apply(files verifier.Files, seed uint64) (verifier.Files, bool) {
	b := &bucket{Files: verifier.Files{}, Rand: rand.New(rand.NewPCG(seed, 11))}
	for key, v := range files {
		b.Files[key] = bytes.Clone(v)
	}
	if !c.apply(b) {
		return nil, false
	}
	return b.Files, true
}

type codes = []verifier.Code

// Classes lists every class, by what it damages.
func Classes() []Class {
	return slices.Concat(segmentClasses, inlineClasses, chainClasses, checkpointClasses, prunedClasses, otherClasses)
}

func isLive(x batch) bool    { return x.live }
func inSegment(x batch) bool { return x.live && x.segment != "" }
func inRecord(x batch) bool  { return x.segment == "" }

func resum(b []byte) {
	binary.BigEndian.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], crc32.MakeTable(crc32.Castagnoli)))
}

// onSegment damages the bytes of a segment with live data in it.
func onSegment(change func(b *bucket, seg []byte, x batch, header *wire.Header) []byte) func(*bucket) bool {
	return func(b *bucket) bool {
		x, ok := pick(b, b.batches(), inSegment)
		if !ok {
			return false
		}
		seg := b.Files[x.segment]
		h, err := wire.DecodeHeader(seg)
		if err != nil {
			return false
		}
		b.Files[x.segment] = change(b, seg, x, h)
		return true
	}
}

// oneMore raises a block's record count.
func oneMore(block []byte, p wire.Partition) {
	count := 8 + 2 + len(p.Topic) + 4 + 16 + 8
	binary.BigEndian.PutUint32(block[count:], binary.BigEndian.Uint32(block[count:])+1)
	resum(block)
}

func rangeOf(ref object) (offset, length int) {
	r := ref["range"].([]any)
	return int(num(r[0])), int(num(r[1]))
}

var segmentClasses = []Class{
	{"flip-block-byte", "one bit of a committed block flips", codes{"V-10"}, nil, onSegment(func(b *bucket, seg []byte, x batch, _ *wire.Header) []byte {
		at, n := rangeOf(x.ref)
		seg[at+b.IntN(n)] ^= 1 << b.IntN(8)
		return seg
	})},
	{"flip-header-byte", "one bit of a segment header flips", codes{"V-11"}, codes{"V-22"}, onSegment(func(b *bucket, seg []byte, _ batch, h *wire.Header) []byte {
		seg[b.IntN(int(h.Length))] ^= 1 << b.IntN(8)
		return seg
	})},
	{"flip-footer-byte", "one bit of a segment footer flips", codes{"V-11"}, nil, onSegment(func(b *bucket, seg []byte, _ batch, _ *wire.Header) []byte {
		n, _ := wire.FooterLength(seg[len(seg)-wire.TrailerSize:])
		seg[len(seg)-1-b.IntN(int(n))] ^= 1 << b.IntN(8)
		return seg
	})},
	{"truncate-segment", "a segment ends in the middle of a committed block", codes{"V-10", "V-11"}, nil, onSegment(func(b *bucket, seg []byte, x batch, _ *wire.Header) []byte {
		at, n := rangeOf(x.ref)
		return seg[:at+b.IntN(n)]
	})},
	{"cut-footer", "a segment loses its last bytes", codes{"V-11"}, nil, onSegment(func(b *bucket, seg []byte, _ batch, _ *wire.Header) []byte {
		return seg[:len(seg)-1-b.IntN(wire.TrailerSize)]
	})},
	{"empty-segment", "a segment is there and holds nothing", codes{"V-10", "V-11"}, nil, onSegment(func(*bucket, []byte, batch, *wire.Header) []byte {
		return nil
	})},
	{"delete-segment", "a segment with committed data is deleted", codes{"V-20"}, nil, func(b *bucket) bool {
		x, ok := pick(b, b.batches(), inSegment)
		delete(b.Files, x.segment)
		return ok
	}},
	{"wrong-segment", "a segment holds the bytes of another", codes{"V-10", "V-12"}, nil, func(b *bucket) bool {
		all := b.batches()
		x, ok := pick(b, all, inSegment)
		y, ok2 := pick(b, all, func(y batch) bool {
			return b.has(y.segment) && (y.cg != x.cg || y.gen != x.gen) && !slices.Equal(b.Files[y.segment], b.Files[x.segment])
		})
		if !ok || !ok2 {
			return false
		}
		h, err := wire.DecodeHeader(b.Files[y.segment])
		if err != nil || slices.ContainsFunc(all, func(z batch) bool {
			return z.segment == x.segment && slices.Contains(h.Intents, wire.Slot{CG: z.cg, Gen: z.gen})
		}) {
			return false
		}
		b.Files[x.segment] = b.Files[y.segment]
		return true
	}},
	{"slot-not-listed", "a commit references a segment that does not list its slot", codes{"V-12"}, nil, onSegment(func(_ *bucket, seg []byte, x batch, h *wire.Header) []byte {
		// The last intent ends at the header's CRC with its generation.
		at := int(h.Length) - 4
		for i := len(h.Intents) - 1; i >= 0; i-- {
			if h.Intents[i] == (wire.Slot{CG: x.cg, Gen: x.gen}) {
				binary.BigEndian.PutUint64(seg[at-8:], x.gen+1_000_000)
			}
			at -= 2 + len(h.Intents[i].CG) + 8
		}
		resum(seg[:h.Length])
		return seg
	})},
	{"block-count", "a block says it holds one record more, and every hash agrees", codes{"V-11"}, nil, func(b *bucket) bool {
		x, ok := pick(b, b.batches(), inSegment)
		if !ok {
			return false
		}
		seg := b.Files[x.segment]
		at, n := rangeOf(x.ref)
		block := seg[at : at+n]
		oneMore(block, x.part)
		old, sum := num(x.ref["records"]), wire.Sum(block)
		footer, _ := wire.FooterLength(seg[len(seg)-wire.TrailerSize:])
		index := seg[len(seg)-int(footer):]
		for i := 0; i+44 <= len(index)-wire.TrailerSize; i += 44 {
			if binary.BigEndian.Uint64(index[i:]) == uint64(at) {
				copy(index[i+12:], sum[:])
			}
		}
		resum(index[:len(index)-8])
		b.edit(x, func(_, ref object) { ref["sha256"], ref["records"] = sum.String(), old })
		return true
	}},
	{"reference-count", "a reference says its block holds one record more", codes{"V-08", "V-11"}, nil, func(b *bucket) bool {
		x, ok := pick(b, b.batches(), isLive)
		if ok {
			b.edit(x, func(_, ref object) { ref["records"] = num(ref["records"]) + 1 })
		}
		return ok
	}},
	{"range-past-end", "a reference points past the end of its segment", codes{"V-10"}, nil, func(b *bucket) bool {
		x, ok := pick(b, b.batches(), inSegment)
		if ok {
			b.edit(x, func(_, ref object) { ref["range"].([]any)[0] = uint64(len(b.Files[x.segment])) })
		}
		return ok
	}},
}

// onInline changes a block that its record holds. The chain is hashed anew,
// as if it had been written that way.
func onInline(change func(b *bucket, x batch, block []byte) (out []byte, rehash bool)) func(*bucket) bool {
	return func(b *bucket) bool {
		x, ok := pick(b, b.batches(), inRecord)
		if !ok {
			return false
		}
		block, rehash := change(b, x, dataOf(x.ref))
		if block == nil {
			return false
		}
		b.edit(x, func(_, ref object) {
			ref["data"] = base64.StdEncoding.EncodeToString(block)
			if rehash {
				ref["sha256"] = wire.Sum(block).String()
			}
		})
		return true
	}
}

var inlineClasses = []Class{
	{"inline-byte", "one bit is wrong in a block that its record holds", codes{"V-10"}, nil, onInline(func(b *bucket, _ batch, block []byte) ([]byte, bool) {
		block[b.IntN(len(block))] ^= 1 << b.IntN(8)
		return block, false
	})},
	{"inline-cut", "a record holds only part of a block", codes{"V-10"}, nil, onInline(func(b *bucket, _ batch, block []byte) ([]byte, bool) {
		return block[:1+b.IntN(len(block)-1)], false
	})},
	{"inline-other", "a record holds the block of another batch, and every hash agrees", codes{"V-11"}, nil, onInline(func(b *bucket, x batch, _ []byte) ([]byte, bool) {
		y, _ := pick(b, b.batches(), func(y batch) bool {
			return inRecord(y) && (y.cg != x.cg || y.gen != x.gen || y.entry != x.entry || y.at != x.at)
		})
		return dataOf(y.ref), true
	})},
	{"inline-count", "a block in a record says it holds one record more, and every hash agrees", codes{"V-11"}, nil, onInline(func(_ *bucket, x batch, block []byte) ([]byte, bool) {
		oneMore(block, x.part)
		return block, true
	})},
	{"inline-manifest", "a checkpoint names another length for a block that a record holds", codes{"V-14"}, nil, onCheckpoint(hasInline, func(b *bucket, ck object) {
		ref, _ := pick(b, manifestRefs(ck), isNamed)
		ref["inline"] = num(ref["inline"]) + 1
	})},
}

func manifestRefs(ck object) []object {
	var out []object
	for _, m := range objects(ck["manifest"].(object)["commits"]) {
		for _, e := range objects(m["entries"]) {
			out = append(out, objects(e["blocks"])...)
		}
	}
	return out
}

func isNamed(ref object) bool  { return ref["inline"] != nil }
func hasInline(ck object) bool { return slices.ContainsFunc(manifestRefs(ck), isNamed) }

// onRecord damages one record that has others after it.
func onRecord(after uint64, kind string, change func(b *bucket, cg string, gen uint64) bool) func(*bucket) bool {
	type place struct {
		cg  string
		gen uint64
	}
	return func(b *bucket) bool {
		var all []place
		for _, cg := range b.groups() {
			for gen, head := uint64(2), b.head(cg); gen+after <= head; gen++ {
				if kind == "" || b.load(record(cg, gen))["kind"] == kind {
					all = append(all, place{cg, gen})
				}
			}
		}
		p, ok := pick(b, all, func(p place) bool {
			return kind != "" || !b.has(checkpoint(p.cg, p.gen)) && !b.has(checkpoint(p.cg, p.gen+1))
		})
		return ok && change(b, p.cg, p.gen)
	}
}

// rewrite changes a field of one record and relinks the chain behind it.
func rewrite(kind string, change func(b *bucket, c object)) func(*bucket) bool {
	return onRecord(0, kind, func(b *bucket, cg string, gen uint64) bool {
		c := b.load(record(cg, gen))
		change(b, c)
		b.store(record(cg, gen), c)
		b.relink(cg, gen)
		return true
	})
}

// atTip adds records to a group its owner has not sealed.
func atTip(add func(b *bucket, t *tip, p wire.Partition) bool) func(*bucket) bool {
	return func(b *bucket) bool {
		cg, ok := pick(b, b.groups(), func(cg string) bool { return !b.tip(cg).sealed })
		if !ok {
			return false
		}
		t := b.tip(cg)
		var parts []wire.Partition
		for p := range t.next {
			parts = append(parts, p)
		}
		slices.SortFunc(parts, func(a, b wire.Partition) int { return int(a.Index) - int(b.Index) })
		p, ok := pick(b, parts, func(p wire.Partition) bool { return t.next[p] > 0 })
		return ok && add(b, &t, p)
	}
}

func trimTo(p wire.Partition, start uint64) []any {
	return []any{object{"topic": p.Topic, "partition": uint64(p.Index), "log_start": start}}
}

func shift(e object, by uint64) {
	o := e["offsets"].(object)
	o["first"], o["last"] = num(o["first"])+by, num(o["last"])+by
}

var chainClasses = []Class{
	{"edit-record", "the time in an old record changes", codes{"V-05"}, codes{"V-14"}, onRecord(1, "", func(b *bucket, cg string, gen uint64) bool {
		c := b.load(record(cg, gen))
		c["created_ms"] = num(c["created_ms"]) + 1
		b.store(record(cg, gen), c)
		return true
	})},
	{"change-link", "a record links to a hash that is not the one before", codes{"V-05"}, nil, rewrite("", func(_ *bucket, c object) {
		c["prev"].(object)["sha256"] = wire.Sum(nil).String()
	})},
	{"reorder-keys", "a record's keys are in another order", codes{"V-05"}, nil, onRecord(1, "", func(b *bucket, cg string, gen uint64) bool {
		key := record(cg, gen)
		format := fmt.Appendf(nil, `"format":%d,`, num(b.load(key)["format"]))
		raw := bytes.Replace(b.Files[key], format, nil, 1)
		b.Files[key] = slices.Concat([]byte("{"), format, raw[1:])
		return true
	})},
	{"add-whitespace", "a record gains a newline at its end", codes{"V-05"}, nil, onRecord(0, "", func(b *bucket, cg string, gen uint64) bool {
		b.Files[record(cg, gen)] = append(b.Files[record(cg, gen)], '\n')
		return true
	})},
	{"cut-record", "a record loses its second half", codes{"V-22"}, codes{"V-05"}, onRecord(0, "", func(b *bucket, cg string, gen uint64) bool {
		key := record(cg, gen)
		b.Files[key] = b.Files[key][:len(b.Files[key])/2]
		return true
	})},
	{"swap-records", "two neighbors in a chain trade places", codes{"V-03", "V-05"}, nil, onRecord(2, "", func(b *bucket, cg string, gen uint64) bool {
		x, y := record(cg, gen), record(cg, gen+1)
		b.Files[x], b.Files[y] = b.Files[y], b.Files[x]
		return true
	})},
	{"delete-record", "a record in the middle of a chain is deleted", codes{"V-03"}, nil, onRecord(1, "", func(b *bucket, cg string, gen uint64) bool {
		delete(b.Files, record(cg, gen))
		return true
	})},
	{"delete-genesis", "a chain loses its first record and has no checkpoint", codes{"V-03"}, nil, func(b *bucket) bool {
		cg, ok := pick(b, b.groups(), func(cg string) bool { return b.head(cg) > 1 })
		if !ok {
			return false
		}
		delete(b.Files, record(cg, 1))
		for _, key := range b.keys(wire.CheckpointKey) {
			if wire.ParseKey(key).CG == cg {
				delete(b.Files, key)
			}
		}
		return true
	}},
	{"genesis-epoch", "a chain starts at epoch 2", codes{"V-04"}, nil, func(b *bucket) bool {
		cg, ok := pick(b, b.groups(), func(string) bool { return true })
		if !ok {
			return false
		}
		c := b.load(record(cg, 1))
		c["epoch"] = uint64(2)
		b.store(record(cg, 1), c)
		b.relink(cg, 1)
		return true
	}},
	{"wrong-epoch", "a record after the head links well and is of a later epoch", codes{"V-06"}, nil, atTip(func(b *bucket, t *tip, p wire.Partition) bool {
		b.add(t, t.epoch+1, "trim", "trims", trimTo(p, t.logStart[p]))
		return true
	})},
	{"stale-epoch", "a fenced owner commits at the epoch it lost", codes{"V-06"}, nil, atTip(func(b *bucket, t *tip, p wire.Partition) bool {
		if t.epoch < 2 {
			return false
		}
		b.add(t, t.epoch-1, "trim", "trims", trimTo(p, t.logStart[p]))
		return true
	})},
	{"epoch-skipped", "an epoch change goes up by two", codes{"V-06"}, nil, atTip(func(b *bucket, t *tip, _ wire.Partition) bool {
		b.add(t, t.epoch+2, "epoch_change", "change", object{"from": t.epoch, "owner": t.owner, "reason": "takeover"})
		return true
	})},
	{"not-the-owner", "an append is written by an agent that does not own the group", codes{"V-06"}, nil, rewrite("append", func(_ *bucket, c object) {
		c["writer"].(object)["agent"] = "stranger"
	})},
	{"after-seal", "an owner commits after its own seal", codes{"V-07"}, nil, atTip(func(b *bucket, t *tip, p wire.Partition) bool {
		b.add(t, t.epoch, "seal", "seal", object{})
		b.add(t, t.epoch, "trim", "trims", trimTo(p, t.logStart[p]))
		return true
	})},
	{"skip-offset", "an append leaves an offset out", codes{"V-08"}, nil, rewrite("append", func(_ *bucket, c object) {
		shift(objects(c["entries"])[0], 1)
	})},
	{"reuse-offset", "an append gives out an offset again", codes{"V-08"}, nil, func(b *bucket) bool {
		x, ok := pick(b, b.batches(), func(x batch) bool { return x.at == 0 && x.first > 0 })
		if ok {
			b.edit(x, func(e, _ object) { shift(e, ^uint64(0)) })
		}
		return ok
	}},
	{"overlap-blocks", "two blocks of an append share an offset", codes{"V-08"}, nil, func(b *bucket) bool {
		x, ok := pick(b, b.batches(), func(x batch) bool { return x.at > 0 })
		if ok {
			b.edit(x, func(e, _ object) { e["offsets"].(object)["last"] = num(e["offsets"].(object)["last"]) - 1 })
		}
		return ok
	}},
	{"wrong-partition", "an append goes to a partition its group does not have", codes{"V-08"}, codes{"V-11", "V-13", "V-15"}, rewrite("append", func(_ *bucket, c object) {
		objects(c["entries"])[0]["partition"] = uint64(60_000)
	})},
	{"trim-past-end", "a trim drops offsets that were never committed", codes{"V-09"}, nil, atTip(func(b *bucket, t *tip, p wire.Partition) bool {
		b.add(t, t.epoch, "trim", "trims", trimTo(p, t.next[p]+1))
		return true
	})},
	{"trim-backwards", "a trim brings dropped offsets back", codes{"V-09"}, nil, atTip(func(b *bucket, t *tip, p wire.Partition) bool {
		b.add(t, t.epoch, "trim", "trims", trimTo(p, t.next[p]))
		b.add(t, t.epoch, "trim", "trims", trimTo(p, t.next[p]-1))
		return true
	})},
	{"batch-twice", "a batch that is committed is committed again", codes{"V-12", "V-13"}, nil, atTip(func(b *bucket, t *tip, p wire.Partition) bool {
		x, ok := pick(b, b.batches(), func(x batch) bool { return x.cg == t.cg && x.part == p && inSegment(x) })
		if !ok {
			return false
		}
		n := num(x.ref["records"])
		b.add(t, t.epoch, "append", "entries", []any{object{"topic": p.Topic, "partition": uint64(p.Index), "blocks": []any{x.ref}, "offsets": object{"first": t.next[p], "last": t.next[p] + n - 1}}})
		return true
	})},
	{"sequence-repeated", "a reference carries the sequence of the batch before", codes{"V-13"}, codes{"V-11"}, func(b *bucket) bool {
		x, ok := pick(b, b.batches(), func(x batch) bool { return num(x.ref["producer"].(object)["seq"]) > 0 })
		if ok {
			b.edit(x, func(_, ref object) { p := ref["producer"].(object); p["seq"] = num(p["seq"]) - 1 })
		}
		return ok
	}},
	{"sequence-skipped", "a reference carries a sequence too far ahead", codes{"V-13"}, codes{"V-11"}, func(b *bucket) bool {
		x, ok := pick(b, b.batches(), func(batch) bool { return true })
		if ok {
			b.edit(x, func(_, ref object) { p := ref["producer"].(object); p["seq"] = num(p["seq"]) + 1 })
		}
		return ok
	}},
	{"unknown-format", "a record is of a format from the future", codes{"V-22"}, nil, rewrite("", func(_ *bucket, c object) {
		c["format"] = uint64(3)
	})},
	{"foreign-cluster", "a record belongs to another cluster", codes{"V-22"}, nil, rewrite("", func(_ *bucket, c object) {
		c["cluster"] = "another"
	})},
}

// onCheckpoint changes a checkpoint. Its digest is made to fit.
func onCheckpoint(ok func(ck object) bool, change func(b *bucket, ck object)) func(*bucket) bool {
	return func(b *bucket) bool {
		key, found := pick(b, b.keys(wire.CheckpointKey), func(key string) bool { return ok(b.load(key)) })
		if !found {
			return false
		}
		ck := b.load(key)
		change(b, ck)
		b.seal(key, ck)
		return true
	}
}

func always(object) bool { return true }

func hasProducers(ck object) bool {
	return slices.ContainsFunc(objects(ck["partitions"]), func(p object) bool { return p["producers"] != nil })
}

func hasCommits(ck object) bool { return ck["manifest"].(object)["commits"] != nil }

var checkpointClasses = []Class{
	{"checkpoint-offset", "a checkpoint says a partition ends one offset later", codes{"V-14"}, nil, onCheckpoint(always, func(_ *bucket, ck object) {
		p := objects(ck["partitions"])[0]
		p["next"] = num(p["next"]) + 1
	})},
	{"checkpoint-producer", "a checkpoint forgets a producer", codes{"V-14"}, nil, onCheckpoint(hasProducers, func(_ *bucket, ck object) {
		for _, p := range objects(ck["partitions"]) {
			if list, ok := p["producers"].([]any); ok {
				if p["producers"] = list[1:]; len(list) == 1 {
					delete(p, "producers")
				}
				return
			}
		}
	})},
	{"checkpoint-anchor", "a checkpoint names another hash for its record", codes{"V-14"}, nil, onCheckpoint(always, func(_ *bucket, ck object) {
		ck["sha256"] = wire.Sum(nil).String()
	})},
	{"checkpoint-owner", "a checkpoint names another owner", codes{"V-14"}, nil, onCheckpoint(always, func(_ *bucket, ck object) {
		ck["owner"] = "stranger"
	})},
	{"checkpoint-manifest", "a checkpoint leaves an append out of its manifest", codes{"V-14"}, nil, onCheckpoint(hasCommits, func(_ *bucket, ck object) {
		m := ck["manifest"].(object)
		if list := m["commits"].([]any); len(list) > 1 {
			m["commits"] = list[1:]
		} else {
			delete(m, "commits")
		}
	})},
	{"checkpoint-digest", "one digit in a checkpoint changes", codes{"V-14"}, nil, func(b *bucket) bool {
		key, ok := pick(b, b.keys(wire.CheckpointKey), func(string) bool { return true })
		if ok {
			ck := b.load(key)
			ck["created_ms"] = num(ck["created_ms"]) + 1
			b.store(key, ck)
		}
		return ok
	}},
	{"checkpoint-past-head", "a checkpoint is of a record that is not there", codes{"V-14"}, nil, func(b *bucket) bool {
		key, ok := pick(b, b.keys(wire.CheckpointKey), func(string) bool { return true })
		if ok {
			k := wire.ParseKey(key)
			b.Files[checkpoint(k.CG, b.head(k.CG)+5)] = b.Files[key]
		}
		return ok
	}},
}

func onConsumer(least uint64, change func(b *bucket, id wire.Key)) func(*bucket) bool {
	return func(b *bucket) bool {
		key, ok := pick(b, b.keys(wire.OffsetKey), func(key string) bool {
			k := wire.ParseKey(key)
			k.Gen++
			return k.Gen > least && b.has(k.String())
		})
		if ok {
			change(b, wire.ParseKey(key))
		}
		return ok
	}
}

func onRevision(change func(prev, next object)) func(*bucket) bool {
	return func(b *bucket) bool {
		key, ok := pick(b, b.keys(wire.TopicKey), func(key string) bool {
			k := wire.ParseKey(key)
			k.Gen++
			return !b.has(k.String()) && num(b.load(key)["partitions"]) > 1
		})
		if !ok {
			return false
		}
		k, prev, next := wire.ParseKey(key), b.load(key), b.load(key)
		k.Gen++
		next["rev"], next["prev"] = k.Gen, object{"rev": k.Gen - 1, "sha256": wire.Sum(b.Files[key]).String()}
		change(prev, next)
		b.store(k.String(), next)
		return true
	}
}

var otherClasses = []Class{
	{"no-cluster", "cluster.json is gone", codes{"V-01"}, nil, func(b *bucket) bool {
		delete(b.Files, "cluster.json")
		return true
	}},
	{"broken-cluster", "cluster.json is not a cluster record", codes{"V-01"}, nil, func(b *bucket) bool {
		b.Files["cluster.json"] = []byte(`{"cluster":7}`)
		return true
	}},
	{"fewer-partitions", "a topic revision takes a partition away", codes{"V-02"}, nil, onRevision(func(prev, next object) {
		next["partitions"] = num(prev["partitions"]) - 1
	})},
	{"new-topic-id", "a topic revision changes the topic's ID", codes{"V-02"}, nil, onRevision(func(_, next object) {
		next["topic_id"] = "01KC5BA60RXR00000000000001"
	})},
	{"missing-revision", "a topic loses its first revision", codes{"V-02"}, nil, func(b *bucket) bool {
		key, ok := pick(b, b.keys(wire.TopicKey), func(key string) bool {
			k := wire.ParseKey(key)
			k.Gen++
			return k.Gen == 2 && b.has(k.String())
		})
		delete(b.Files, key)
		return ok
	}},
	{"consumer-hole", "a consumer's offset chain loses a record", codes{"V-15"}, nil, onConsumer(1, func(b *bucket, id wire.Key) {
		delete(b.Files, id.String())
	})},
	{"consumer-edit", "an old consumer offset changes", codes{"V-15"}, nil, onConsumer(1, func(b *bucket, id wire.Key) {
		o := b.load(id.String())
		o["created_ms"] = num(o["created_ms"]) + 1
		b.store(id.String(), o)
	})},
	{"consumer-past-end", "a consumer is past the end of the log", codes{"V-15"}, nil, func(b *bucket) bool {
		key, ok := pick(b, b.keys(wire.OffsetKey), func(key string) bool {
			k := wire.ParseKey(key)
			k.Gen++
			return !b.has(k.String())
		})
		if ok {
			o := b.load(key)
			o["offset"] = uint64(1 << 40)
			b.store(key, o)
		}
		return ok
	}},
	{"hint-ahead", "a hint names a record that does not exist", codes{"V-16"}, nil, func(b *bucket) bool {
		key, ok := pick(b, b.keys(wire.HintKey), func(key string) bool { return b.head(wire.ParseKey(key).CG) > 0 })
		if ok {
			h := b.load(key)
			h["head_at_least"] = b.head(wire.ParseKey(key).CG) + 2
			b.store(key, h)
		}
		return ok
	}},
	{"unknown-key", "something else is stored under the prefix", codes{"V-19"}, nil, func(b *bucket) bool {
		b.Files["cg/backup.tar"] = []byte("x")
		return true
	}},
}

// Found lists the codes of a report that are more than information.
func Found(r *verifier.Report) []verifier.Code {
	var out []verifier.Code
	for _, f := range r.Findings {
		if f.Severity != verifier.Info {
			out = append(out, f.Code)
		}
	}
	return slices.Compact(slices.Sorted(slices.Values(out)))
}

// Explains is whether a deep audit reported this class and nothing else.
func (c Class) Explains(r *verifier.Report) bool {
	found := Found(r)
	for _, code := range c.Codes {
		if !slices.Contains(found, code) {
			return false
		}
	}
	return !slices.ContainsFunc(found, func(code verifier.Code) bool {
		return !slices.Contains(c.Codes, code) && !slices.Contains(c.Also, code)
	})
}
