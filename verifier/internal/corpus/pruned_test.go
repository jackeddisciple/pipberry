package corpus

import (
	"context"
	"encoding/base64"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier"
)

// prunable returns histories that have something to prune, as they were
// before and as they are after.
func prunable(t *testing.T) map[string][2]verifier.Files {
	t.Helper()
	out := map[string][2]verifier.Files{}
	for name, files := range histories(t) {
		if less, ok := Prune(files); ok {
			full := maps.Clone(files)
			full["cluster.json"] = less["cluster.json"]
			out[name] = [2]verifier.Files{full, less}
		}
	}
	if len(out) < 2 {
		t.Fatalf("%d histories can be pruned", len(out))
	}
	return out
}

func deep(t *testing.T, src verifier.Source) *verifier.Report {
	t.Helper()
	return verifier.Run(t.Context(), src, verifier.Options{Mode: verifier.Deep, Parallel: 2})
}

// shrinking is pruned after so many requests.
type shrinking struct {
	before, after verifier.Files
	left          atomic.Int64
}

func (s *shrinking) now() verifier.Files {
	if s.left.Add(-1) >= 0 {
		return s.before
	}
	return s.after
}

func (s *shrinking) Get(ctx context.Context, key string, offset, size int64) ([]byte, error) {
	return s.now().Get(ctx, key, offset, size)
}

func (s *shrinking) List(ctx context.Context, prefix, after string, visit func(verifier.Object) bool) error {
	return s.now().List(ctx, prefix, after, visit)
}

func TestAChainMayBePrunedDuringTheAudit(t *testing.T) {
	for name, b := range prunable(t) {
		for _, mode := range []verifier.Mode{verifier.Quick, verifier.Standard} {
			for n := int64(0); n < int64(len(b[0])); n += 3 {
				src := &shrinking{before: b[0], after: b[1]}
				src.left.Store(n)
				r := verifier.Run(t.Context(), src, verifier.Options{Mode: mode, Parallel: 2})
				if len(Found(r)) > 0 || !r.Complete {
					t.Fatalf("%s, %s, pruned after %d requests: %s %+v", name, mode, n, r.Reason, r.Findings)
				}
			}
		}
	}
}

func TestPruningHidesNothingFromAnAudit(t *testing.T) {
	for name, b := range prunable(t) {
		full, less := deep(t, b[0]), deep(t, b[1])
		if full.Summary.Records <= less.Summary.Records || full.Summary.Segments != less.Summary.Segments {
			t.Errorf("%s: %+v and pruned %+v", name, full.Summary, less.Summary)
		}
		// The same segments hold live data, by what is said of the others.
		if !slices.EqualFunc(full.Findings, less.Findings, func(a, b verifier.Finding) bool { return a.Message == b.Message }) {
			t.Errorf("%s: %+v and pruned %+v", name, full.Findings, less.Findings)
		}
	}
}

func TestAStateOutlivesPruning(t *testing.T) {
	for name, b := range prunable(t) {
		path := filepath.Join(t.TempDir(), "state.json")
		audit := func(files verifier.Files) *verifier.Report {
			s, err := verifier.OpenState(path, "x")
			if err != nil {
				t.Fatal(err)
			}
			return verifier.Run(t.Context(), files, verifier.Options{State: s})
		}
		for i, files := range []verifier.Files{b[0], b[1], b[1]} {
			if r := audit(files); len(Found(r)) > 0 || i > 0 && r.Summary.Records > 5 {
				t.Errorf("%s, audit %d: %+v %+v", name, i, r.Summary, r.Findings)
			}
		}
		d := &bucket{Files: maps.Clone(b[0]), Rand: rand.New(rand.NewPCG(1, 1))}
		c := d.prune()[0]
		delete(d.Files, record(c.cg, 1))
		if r := audit(d.Files); !slices.Equal(Found(r), codes{"V-03"}) {
			t.Errorf("%s without a genesis: %+v", name, r.Findings)
		}
	}
}

// With every pruned slot filled again a chain looks whole, and only its
// links tell.
func TestAPrunedChainThatWasRefilled(t *testing.T) {
	for name, files := range histories(t) {
		b := &bucket{Files: maps.Clone(files), Rand: rand.New(rand.NewPCG(1, 1))}
		cuts := b.prune()
		if len(cuts) == 0 {
			continue
		}
		path := filepath.Join(t.TempDir(), "state.json")
		full := maps.Clone(b.Files)
		for _, c := range cuts {
			for key, raw := range c.lost {
				full[key] = raw
			}
		}
		audit := func(files verifier.Files) *verifier.Report {
			s, err := verifier.OpenState(path, "x")
			if err != nil {
				t.Fatal(err)
			}
			return verifier.Run(t.Context(), files, verifier.Options{State: s})
		}
		if r := audit(full); len(Found(r)) > 0 {
			t.Fatalf("%s: %+v", name, r.Findings)
		}
		for _, gen := range cuts[0].gone {
			key := record(cuts[0].cg, gen)
			d := &bucket{Files: maps.Clone(full)}
			o := d.load(key)
			o["created_ms"] = num(o["created_ms"]) + 1
			d.store(key, o)
			if r := deep(t, d.Files); !slices.Equal(Found(r), codes{"V-18"}) {
				t.Errorf("%s at %d: %+v", name, gen, r.Findings)
			}
			if r := audit(d.Files); len(Found(r)) > 0 && !slices.Equal(Found(r), codes{"V-18"}) {
				t.Errorf("%s at %d, from a state: %+v", name, gen, r.Findings)
			}
		}
	}
}

// unlink takes out what a checkpoint says of the one before it.
func unlink(b *bucket, cg string, gen uint64) {
	ck := b.load(checkpoint(cg, gen))
	delete(ck, "prev")
	b.seal(checkpoint(cg, gen), ck)
}

// The writer of a checkpoint may not know the one before it, which says no
// less for that: readers go on there if its appends end where these begin.
func TestAManifestNeedsNoLinkToTheOneBefore(t *testing.T) {
	tried := 0
	for name, files := range histories(t) {
		b := &bucket{Files: maps.Clone(files), Rand: rand.New(rand.NewPCG(1, 1))}
		cuts := b.prune()
		before := deep(t, b.Files)
		for _, c := range cuts {
			d := &bucket{Files: maps.Clone(b.Files)}
			for _, gen := range c.newest {
				unlink(d, c.cg, gen)
			}
			tried++
			r := deep(t, d.Files)
			if len(Found(r)) > 0 || !slices.EqualFunc(before.Findings, r.Findings, func(a, b verifier.Finding) bool { return a.Message == b.Message }) {
				t.Errorf("%s, %s: %+v, before %+v", name, c.cg, r.Findings, before.Findings)
			}
		}
	}
	if tried == 0 {
		t.Error("never tried")
	}
}

func TestAManifestThatStartsAtItsOwnEndLeadsNowhere(t *testing.T) {
	tried := 0
	for name, files := range histories(t) {
		b := &bucket{Files: maps.Clone(files), Rand: rand.New(rand.NewPCG(1, 1))}
		for _, c := range b.prune() {
			d := &bucket{Files: maps.Clone(b.Files)}
			gen := c.newest[2]
			ck := d.load(checkpoint(c.cg, gen))
			ck["manifest"] = object{"from": gen}
			delete(ck, "prev")
			d.seal(checkpoint(c.cg, gen), ck)
			tried++
			if r := deep(t, d.Files); !slices.Equal(Found(r), codes{"V-14"}) {
				t.Errorf("%s, %s: %+v", name, c.cg, r.Findings)
			}
		}
	}
	if tried == 0 {
		t.Error("never tried")
	}
}

// After too many appends a manifest starts late and links to nothing. That
// is no damage while an older checkpoint still leads readers on.
func TestAManifestMayNotKnowWhatCameBefore(t *testing.T) {
	forget := func(b *bucket, cg string, gen uint64) bool {
		ck := b.load(checkpoint(cg, gen))
		m := ck["manifest"].(object)
		commits, _ := m["commits"].([]any)
		if len(commits) == 0 || num(commits[0].(object)["gen"]) == gen {
			return false
		}
		m["from"], m["commits"] = commits[0].(object)["gen"], commits[1:]
		if len(commits) == 1 {
			delete(m, "commits")
		}
		delete(ck, "prev")
		b.seal(checkpoint(cg, gen), ck)
		return true
	}
	one, all := 0, 0
	for name, files := range histories(t) {
		b := &bucket{Files: maps.Clone(files), Rand: rand.New(rand.NewPCG(1, 1))}
		batches := b.batches()
		cuts := b.prune()
		before := deep(t, b.Files)
		for _, c := range cuts {
			d := &bucket{Files: maps.Clone(b.Files)}
			if late := forget(d, c.cg, c.newest[2]); forget(d, c.cg, c.newest[1]) || late {
				one++
			}
			r := deep(t, d.Files)
			if len(Found(r)) > 0 || !slices.EqualFunc(before.Findings, r.Findings, func(a, b verifier.Finding) bool { return a.Message == b.Message }) {
				t.Errorf("%s, %s: %+v, before %+v", name, c.cg, r.Findings, before.Findings)
			}
			from := num(d.load(checkpoint(c.cg, c.newest[0]))["manifest"].(object)["from"])
			if !slices.ContainsFunc(batches, func(x batch) bool { return x.cg == c.cg && x.live && x.gen <= from }) || from+1 >= c.floor {
				continue
			}
			if !forget(d, c.cg, c.newest[0]) {
				continue
			}
			all++
			if r := deep(t, d.Files); !slices.Equal(Found(r), codes{"V-14"}) {
				t.Errorf("%s, %s with no way back: %+v", name, c.cg, r.Findings)
			}
		}
	}
	if one == 0 || all == 0 {
		t.Errorf("tried %d and %d", one, all)
	}
}

// Nothing links to what is older than a missing record, and readers still
// find the data in there, by the manifests that name it.
func TestOnlyTheMissingRecordTakesItsData(t *testing.T) {
	tried := 0
	for name, files := range histories(t) {
		b := &bucket{Files: maps.Clone(files), Rand: rand.New(rand.NewPCG(1, 1))}
		low := map[string][]uint64{}
		for _, x := range b.batches() {
			if n := b.newest(x.cg); x.live && inRecord(x) && x.gen%stride != 0 && n != nil && x.gen < milestone(n) {
				low[x.cg] = append(low[x.cg], x.gen)
			}
		}
		b.prune()
		for cg, gens := range low {
			last := slices.Max(gens)
			if slices.Min(gens) == last {
				continue
			}
			tried++
			d := &bucket{Files: maps.Clone(b.Files)}
			delete(d.Files, record(cg, last))
			var gone []string
			for _, f := range deep(t, d.Files).Findings {
				if f.Code == verifier.DataMissing {
					gone = append(gone, f.Keys...)
				}
			}
			if !slices.Equal(gone, []string{record(cg, last)}) {
				t.Errorf("%s without generation %d of %s: %v are gone", name, last, cg, gone)
			}
		}
	}
	if tried == 0 {
		t.Error("no history holds data in two old records")
	}
}

// What stays below the checkpoint a replay starts from is still judged.
func TestWhatPruningLeftHasToFitTogether(t *testing.T) {
	kept := func(kind string) func(b *bucket, c cut) (uint64, bool) {
		return func(b *bucket, c cut) (uint64, bool) {
			return pick(b, c.kept, func(gen uint64) bool {
				// With the record above gone, no link gives an edit away.
				return b.load(record(c.cg, gen))["kind"] == kind && slices.Contains(c.gone, gen+1)
			})
		}
	}
	for name, c := range map[string]struct {
		find   func(b *bucket, c cut) (uint64, bool)
		change func(o object)
		want   codes // any of them
	}{
		"an epoch from later":        {kept("append"), func(o object) { o["epoch"] = num(o["epoch"]) + 1 }, codes{"V-06"}},
		"a takeover that skips one":  {kept("epoch_change"), func(o object) { o["epoch"] = num(o["epoch"]) + 1 }, codes{"V-03", "V-06"}},
		"a stranger takes over":      {kept("epoch_change"), func(o object) { o["change"].(object)["owner"] = "stranger" }, codes{"V-06"}},
		"a genesis at another epoch": {kept("genesis"), func(o object) { o["epoch"] = uint64(2) }, codes{"V-04"}},
		"a bit in dead data": {func(b *bucket, c cut) (uint64, bool) {
			return pick(b, c.kept, func(gen uint64) bool {
				return num(b.load(record(c.cg, gen))["format"]) == 2 && slices.Contains(c.gone, gen+1)
			})
		}, func(o object) {
			ref := objects(objects(o["entries"])[0]["blocks"])[0]
			block := dataOf(ref)
			block[len(block)/2] ^= 1
			ref["data"] = base64.StdEncoding.EncodeToString(block)
		}, codes{"V-10"}},
		"another group's":    {kept("append"), func(o object) { o["cg"] = "another.g0" }, codes{"V-22"}},
		"another generation": {kept("append"), func(o object) { o["gen"] = num(o["gen"]) + 1 }, codes{"V-03"}},
	} {
		tried := 0
		for history, files := range histories(t) {
			for seed := range uint64(5) {
				b := &bucket{Files: maps.Clone(files), Rand: rand.New(rand.NewPCG(seed, 1))}
				var gen uint64
				cuts := b.prune()
				i := slices.IndexFunc(cuts, func(at cut) (ok bool) {
					gen, ok = c.find(b, at)
					return ok
				})
				if i < 0 {
					continue
				}
				tried++
				key := record(cuts[i].cg, gen)
				o := b.load(key)
				c.change(o)
				b.store(key, o)
				if r := deep(t, b.Files); !slices.ContainsFunc(Found(r), func(code verifier.Code) bool { return slices.Contains(c.want, code) }) {
					t.Errorf("%s in %s at %d: %+v", name, history, gen, r.Findings)
				}
			}
		}
		if tried == 0 {
			t.Errorf("%s: never tried", name)
		}
	}
}
