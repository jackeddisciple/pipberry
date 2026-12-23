package corpus

import (
	"maps"
	"slices"

	"github.com/jackeddisciple/pipberry/verifier"
	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// stride is short, so that small histories have something to prune.
const stride = 4

// cut is a chain that lost records to pruning.
type cut struct {
	cg string
	// floor is where the whole log starts. gone are the generations that
	// were deleted, and kept the others below floor.
	floor      uint64
	gone, kept []uint64
	newest     []uint64 // three checkpoints, oldest first
	lost       map[string][]byte
	// named are live batches that only manifests still name.
	named []batch
}

// Prune returns a snapshot as it would be had the cluster been created with
// pruning on and every chain been pruned as far as that goes, or false if
// there is nothing to prune.
func Prune(files verifier.Files) (verifier.Files, bool) {
	b := &bucket{Files: maps.Clone(files)}
	cuts := b.prune()
	return b.Files, len(cuts) > 0
}

func (b *bucket) prune() []cut {
	o := b.load("cluster.json")
	o["format"], o["prune_stride"] = uint64(2), uint64(stride)
	b.store("cluster.json", o)
	var out []cut
	for _, cg := range b.groups() {
		var gens []uint64
		for _, key := range b.keys(wire.CheckpointKey) {
			if k := wire.ParseKey(key); k.CG == cg {
				gens = append(gens, k.Gen)
			}
		}
		slices.Sort(gens)
		if len(gens) < 3 {
			continue
		}
		c := cut{cg: cg, newest: gens[len(gens)-3:], lost: map[string][]byte{}}
		c.floor = c.newest[0] - c.newest[0]%stride
		for gen := uint64(1); gen < c.floor; gen++ {
			key := record(cg, gen)
			if gen == 1 || gen%stride == 0 || b.load(key)["kind"] == "epoch_change" {
				c.kept = append(c.kept, gen)
				continue
			}
			c.gone = append(c.gone, gen)
			c.lost[key] = b.Files[key]
			delete(b.Files, key)
		}
		if len(c.gone) > 0 {
			out = append(out, c)
		}
	}
	return out
}

// onPruned prunes a bucket and then damages one of the chains.
func onPruned(change func(b *bucket, c cut) bool) func(*bucket) bool {
	return func(b *bucket) bool {
		all := b.batches()
		c, ok := pick(b, b.prune(), func(cut) bool { return true })
		for _, x := range all {
			if x.cg == c.cg && x.live && slices.Contains(c.gone, x.gen) {
				c.named = append(c.named, x)
			}
		}
		return ok && change(b, c)
	}
}

func (b *bucket) lose(c cut, ok func(gen uint64) bool) bool {
	gen, found := pick(b, c.kept, ok)
	delete(b.Files, record(c.cg, gen))
	return found
}

// epochAt is the epoch in effect right after gen.
func (b *bucket) epochAt(c cut, gen uint64) uint64 {
	epoch := uint64(1)
	for _, g := range c.kept {
		if g <= gen {
			epoch = num(b.load(record(c.cg, g))["epoch"])
		}
	}
	return epoch
}

var prunedClasses = []Class{
	{"zombie-record", "a late create lands where the log was pruned", codes{"V-18"}, nil, onPruned(func(b *bucket, c cut) bool {
		gen, ok := pick(b, c.gone, func(uint64) bool { return true })
		b.Files[record(c.cg, gen)] = c.lost[record(c.cg, gen)]
		o := b.load(record(c.cg, gen))
		o["created_ms"] = num(o["created_ms"]) + 1
		b.store(record(c.cg, gen), o)
		return ok
	})},
	{"zombie-takeover", "an agent that slept takes over where the log was pruned", codes{"V-18"}, nil, onPruned(func(b *bucket, c cut) bool {
		gen, ok := pick(b, c.gone, func(uint64) bool { return true })
		b.Files[record(c.cg, gen)] = c.lost[record(c.cg, gen)]
		o, epoch := b.load(record(c.cg, gen)), b.epochAt(c, gen)
		delete(o, "entries")
		delete(o, "trims")
		delete(o, "seal")
		o["kind"], o["epoch"] = "epoch_change", epoch+1
		o["change"] = object{"from": epoch, "owner": o["writer"].(object)["agent"], "reason": "takeover"}
		b.store(record(c.cg, gen), o)
		return ok
	})},
	{"pruned-genesis", "pruning takes genesis too", codes{"V-03"}, nil, onPruned(func(b *bucket, c cut) bool {
		return b.lose(c, func(gen uint64) bool { return gen == 1 })
	})},
	{"pruned-milestone", "pruning takes a milestone", codes{"V-03"}, nil, onPruned(func(b *bucket, c cut) bool {
		return b.lose(c, func(gen uint64) bool { return gen%stride == 0 })
	})},
	{"pruned-takeover", "pruning takes an epoch change", codes{"V-03"}, nil, onPruned(func(b *bucket, c cut) bool {
		return b.lose(c, func(gen uint64) bool { return gen > 1 && gen%stride != 0 })
	})},
	{"pruned-too-far", "pruning goes past the third newest checkpoint", codes{"V-03"}, codes{"V-14"}, onPruned(func(b *bucket, c cut) bool {
		for gen := c.floor; gen < c.newest[1]; gen++ {
			if gen%stride != 0 {
				delete(b.Files, record(c.cg, gen))
			}
		}
		return c.newest[1] > c.floor+1
	})},
	{"pruned-anyway", "a chain is pruned in a cluster that does not allow it", codes{"V-03"}, nil, onPruned(func(b *bucket, _ cut) bool {
		o := b.load("cluster.json")
		o["format"] = uint64(1)
		delete(o, "prune_stride")
		b.store("cluster.json", o)
		return true
	})},
	{"pruned-checkpoint", "pruning takes a checkpoint that manifests still lead to", codes{"V-14"}, nil, onPruned(func(b *bucket, c cut) bool {
		from := num(b.load(checkpoint(c.cg, c.newest[0]))["manifest"].(object)["from"])
		if !b.has(checkpoint(c.cg, from)) {
			return false
		}
		delete(b.Files, checkpoint(c.cg, from))
		return true
	})},
	{"pruned-segment", "a segment goes that only a manifest still names", codes{"V-20"}, nil, onPruned(func(b *bucket, c cut) bool {
		x, ok := pick(b, c.named, isLive)
		delete(b.Files, x.segment)
		return ok
	})},
	{"pruned-block", "a bit flips in a block that only a manifest still names", codes{"V-10"}, nil, onPruned(func(b *bucket, c cut) bool {
		x, ok := pick(b, c.named, isLive)
		if ok {
			at, n := rangeOf(x.ref)
			b.Files[x.segment][at+b.IntN(n)] ^= 1 << b.IntN(8)
		}
		return ok
	})},
	{"pruned-manifest", "a manifest changes an append that is still there", codes{"V-14"}, codes{"V-10"}, onPruned(func(b *bucket, c cut) bool {
		for _, key := range b.keys(wire.CheckpointKey) {
			k := wire.ParseKey(key)
			if k.CG != c.cg || k.Gen >= c.floor {
				continue
			}
			ck := b.load(key)
			for _, m := range objects(ck["manifest"].(object)["commits"]) {
				if slices.Contains(c.kept, num(m["gen"])) {
					ref := objects(objects(m["entries"])[0]["blocks"])[0]
					ref["sha256"] = wire.Sum(nil).String()
					b.seal(key, ck)
					return true
				}
			}
		}
		return false
	})},
}
