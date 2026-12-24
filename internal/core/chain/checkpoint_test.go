package chain

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/check/refmodel"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

const snapshotDir = "../../../testdata/formats/snapshot"

func readGolden(t *testing.T, key string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(snapshotDir, filepath.FromSlash(key)))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The checkpoints in the golden snapshot are exactly what the chain state
// builds after replaying the golden records.
func TestCheckpointsOfTheGoldenChain(t *testing.T) {
	s := New(producer.Config{})
	var d Delta
	var prev *format.PrevLink
	for gen := uint64(1); gen <= 6; gen++ {
		c, err := s.ApplyBytes(readGolden(t, format.LogKey("orders.g0", gen)))
		if err != nil {
			t.Fatal(err)
		}
		d.Add(c)
		if gen != 2 && gen != 6 {
			continue
		}
		key := format.CheckpointKey("orders.g0", gen)
		got, err := format.EncodeCheckpoint(s.Checkpoint(d.Manifest(gen), prev))
		if err != nil {
			t.Fatal(err)
		}
		if want := readGolden(t, key); !bytes.Equal(got, want) {
			t.Fatalf("%s:\n got %s\nwant %s", key, got, want)
		}
		ck, err := format.DecodeCheckpoint(got)
		if err != nil {
			t.Fatal(err)
		}
		back, err := FromCheckpoint(ck, producer.Config{})
		if err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(snapshot(s), snapshot(back)); diff != "" {
			t.Fatalf("restored state differs at %d:\n%s", gen, diff)
		}
		prev = &format.PrevLink{Gen: gen, SHA256: format.SumSHA256(got)}
		d.Advance(gen)
	}
}

// INV-12: a checkpoint taken anywhere in a random chain equals the reference
// model's state at its generation, its manifest lists exactly the appends
// since the previous checkpoint, and replaying the rest of the chain from it
// gives the same state as replaying from genesis after every record.
func TestCheckpointsEqualReplay(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		window := rapid.IntRange(1, 5).Draw(t, "window")
		expiry := rapid.Int64Range(500, 5000).Draw(t, "expiry")
		cfg := producer.Config{Window: window, ExpiryMs: expiry}
		s := New(cfg)
		m := refmodel.New(refmodel.Config{DedupWindow: window, ProducerExpiryMs: expiry}, nil)
		g := &gen{t: t, s: s, ms: 1000, wrong: func(string) bool { return false }}
		raw := mustEncodeRapid(t, genesis())
		if _, err := s.ApplyBytes(raw); err != nil {
			t.Fatal(err)
		}
		if err := m.ApplyBytes(raw); err != nil {
			t.Fatal(err)
		}
		var d Delta
		var prev *format.PrevLink
		var appends []format.ManifestCommit
		var restored []*State
		for range rapid.IntRange(1, 60).Draw(t, "records") {
			g.ms += rapid.SampledFrom([]int64{0, 1, 50, 400, 3000}).Draw(t, "time step")
			raw := mustEncodeRapid(t, g.next())
			c, err := s.ApplyBytes(raw)
			if errModel := m.ApplyBytes(raw); (err == nil) != (errModel == nil) {
				t.Fatalf("chain says %v, model says %v", err, errModel)
			}
			if err != nil {
				continue
			}
			d.Add(c)
			if c.Kind == format.KindAppend {
				appends = append(appends, format.ManifestCommit{Gen: c.Gen, CreatedMs: c.CreatedMs, Entries: format.NamedEntries(c.Entries)})
			}
			for _, r := range restored {
				if _, err := r.ApplyBytes(raw); err != nil {
					t.Fatalf("a state restored from a checkpoint rejects gen %d: %v", c.Gen, err)
				}
				if diff := cmp.Diff(snapshot(s), snapshot(r)); diff != "" {
					t.Fatalf("replay from a checkpoint diverges at gen %d:\n%s", c.Gen, diff)
				}
			}
			if !rapid.Bool().Draw(t, "checkpoint") {
				continue
			}
			b, err := format.EncodeCheckpoint(s.Checkpoint(d.Manifest(s.Head()), prev))
			if err != nil {
				t.Fatalf("checkpoint at %d: %v", s.Head(), err)
			}
			ck, err := format.DecodeCheckpoint(b)
			if err != nil {
				t.Fatal(err)
			}
			r, err := FromCheckpoint(ck, cfg)
			if err != nil {
				t.Fatalf("checkpoint at %d does not restore: %v", s.Head(), err)
			}
			if diff := cmp.Diff(m.State(), snapshot(r)); diff != "" {
				t.Fatalf("checkpoint at %d differs from the reference model (-model +checkpoint):\n%s", s.Head(), diff)
			}
			var want []format.ManifestCommit
			for _, a := range appends {
				if a.Gen > ck.Manifest.From {
					want = append(want, a)
				}
			}
			if diff := cmp.Diff(want, ck.Manifest.Commits); diff != "" {
				t.Fatalf("manifest at %d:\n%s", s.Head(), diff)
			}
			if (prev == nil) != (ck.Prev == nil) {
				t.Fatalf("prev link %+v, previous checkpoint %+v", ck.Prev, prev)
			}
			prev = &format.PrevLink{Gen: ck.Gen, SHA256: format.SumSHA256(b)}
			d.Advance(ck.Gen)
			restored = append(restored, r)
		}
	})
}

func TestFromCheckpointRefusesWhatTheRulesCannotProduce(t *testing.T) {
	b := readGolden(t, format.CheckpointKey("orders.g0", 6))
	ck, err := format.DecodeCheckpoint(b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := FromCheckpoint(ck, producer.Config{ExpiryMs: 1000}); !errors.Is(err, ErrCheckpoint) {
		t.Fatalf("a producer idle past the expiry must be refused: %v", err)
	}
	long := *ck
	long.Partitions = []format.CheckpointPartition{ck.Partitions[0]}
	p := &long.Partitions[0]
	p.Next = 10
	p.Producers = []format.ProducerState{{ID: ck.Partitions[0].Producers[0].ID, LastSeq: 2, LastWriteMs: ck.CreatedMs,
		Recent: []format.ProducerBatch{{Seq: 0, First: 0, Last: 1}, {Seq: 1, First: 2, Last: 3}, {Seq: 2, First: 4, Last: 5}}}}
	if _, err := FromCheckpoint(&long, producer.Config{Window: 2}); !errors.Is(err, ErrCheckpoint) {
		t.Fatalf("more batches than the window must be refused: %v", err)
	}
	if _, err := FromCheckpoint(&long, producer.Config{Window: 3}); err != nil {
		t.Fatalf("a full window is fine: %v", err)
	}
	bad := *ck
	bad.Epoch = 0
	if _, err := FromCheckpoint(&bad, producer.Config{}); !errors.Is(err, ErrCheckpoint) {
		t.Fatalf("an invalid checkpoint must be refused: %v", err)
	}
}

func TestDeltaForgetsTheOldestPastItsLimit(t *testing.T) {
	d := Delta{Limit: 3}
	entry := []format.Entry{{Topic: "orders"}}
	for g := uint64(1); g <= 6; g++ {
		kind := format.KindAppend
		if g == 4 {
			kind = format.KindTrim
		}
		d.Add(&format.Commit{Gen: g, Kind: kind, Entries: entry})
	}
	if d.From != 2 || len(d.Commits) != 3 || d.Commits[0].Gen != 3 || d.Commits[2].Gen != 6 {
		t.Fatalf("delta %+v", d)
	}
	if m := d.Manifest(5); m.From != 2 || len(m.Commits) != 2 {
		t.Fatalf("manifest %+v", m)
	}
	d.Advance(5)
	if d.From != 5 || len(d.Commits) != 1 || d.Commits[0].Gen != 6 {
		t.Fatalf("advanced %+v", d)
	}
	d.Add(&format.Commit{Gen: 5, Kind: format.KindAppend, Entries: entry})
	if len(d.Commits) != 1 {
		t.Fatal("an append at or below From must be ignored")
	}
	d.Advance(2)
	if d.From != 5 {
		t.Fatal("advance never moves back")
	}
	c := d.Clone()
	c.Commits[0].Gen = 99
	if d.Commits[0].Gen != 6 {
		t.Fatal("clone shares commits")
	}
}

func TestDeltaRestartsAfterAGapAndExtendsWhereItEnds(t *testing.T) {
	entry := []format.Entry{{Topic: "orders"}}
	d := NewDelta(10)
	d.Add(&format.Commit{Gen: 11, Kind: format.KindAppend, Entries: entry})
	d.Add(&format.Commit{Gen: 12, Kind: format.KindEpochChange})
	if d.From != 10 || d.Through != 12 || len(d.Commits) != 1 {
		t.Fatalf("delta %+v", d)
	}
	d.Add(&format.Commit{Gen: 15, Kind: format.KindAppend, Entries: entry})
	if d.From != 14 || d.Through != 15 || len(d.Commits) != 1 || d.Commits[0].Gen != 15 {
		t.Fatalf("after a gap %+v", d)
	}
	more := NewDelta(15)
	more.Add(&format.Commit{Gen: 16, Kind: format.KindAppend, Entries: entry})
	d.Extend(more)
	if d.From != 14 || d.Through != 16 || len(d.Commits) != 2 {
		t.Fatalf("extended %+v", d)
	}
	other := NewDelta(40)
	other.Add(&format.Commit{Gen: 41, Kind: format.KindAppend, Entries: entry})
	d.Extend(other)
	if d.From != 40 || d.Through != 41 || len(d.Commits) != 1 {
		t.Fatalf("a delta that does not continue replaces: %+v", d)
	}
}
