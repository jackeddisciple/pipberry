package verifier

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const goldenSegment = "seg/2025/12/11/00/agent-a-1-01KC5BA700ZW00000000000000.seg"

func deep(t *testing.T, src Source, opts Options) *Report {
	t.Helper()
	opts.Mode = Deep
	return Run(t.Context(), src, opts)
}

// withSlot returns the golden segment with its one intent moved to another
// slot of the same group.
func withSlot(seg []byte, gen uint64) []byte {
	b := slices.Clone(seg)
	binary.BigEndian.PutUint64(b[54:], gen)
	binary.BigEndian.PutUint32(b[62:], crc32.Checksum(b[:62], crc32.MakeTable(crc32.Castagnoli)))
	return b
}

func TestDeepFindsWhatIsWrongWithASegment(t *testing.T) {
	flip := func(at int) func([]byte) []byte {
		return func(b []byte) []byte { b[at] ^= 1; return b }
	}
	for name, c := range map[string]struct {
		breaks func([]byte) []byte
		want   []Code
	}{
		"nothing":        {func(b []byte) []byte { return b }, nil},
		"flip in header": {flip(20), []Code{BlockFraming}},
		"flip in block":  {flip(120), []Code{SegmentBytes}},
		"flip in footer": {flip(170), []Code{BlockFraming}},
		"footer cut off": {func(b []byte) []byte { return b[:180] }, []Code{BlockFraming}},
		"block cut off":  {func(b []byte) []byte { return b[:100] }, []Code{SegmentBytes, BlockFraming}},
		"empty":          {func([]byte) []byte { return nil }, []Code{SegmentBytes, BlockFraming}},
		"another slot":   {func(b []byte) []byte { return withSlot(b, 3) }, []Code{IntentSlot}},
		"newer format":   {func(b []byte) []byte { b[9] = 2; return b }, []Code{ObjectFormat}},
	} {
		for _, whole := range []int64{0, 1} {
			f := golden(t)
			f[goldenSegment] = c.breaks(slices.Clone(f[goldenSegment]))
			r := deep(t, f, Options{whole: whole})
			if !slices.Equal(codes(r), c.want) {
				t.Errorf("%s, whole up to %d: %+v", name, whole, r.Findings)
			}
			if want := map[bool]ExitCode{true: ExitOK, false: ExitErrors}[len(c.want) == 0]; r.Exit(false) != want && name != "newer format" {
				t.Errorf("%s: exit %d", name, r.Exit(false))
			}
		}
		if got := codes(audited(t, func() Files { f := golden(t); f[goldenSegment] = c.breaks(f[goldenSegment]); return f }(), Standard)); got != nil {
			t.Errorf("%s: standard mode reads no segment and still found %v", name, got)
		}
	}
}

func TestOrphansAreClassified(t *testing.T) {
	now := time.UnixMilli(1765411200000).Add(48 * time.Hour)
	key := func(age time.Duration) string {
		const digits = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
		at := now.Add(-age)
		ms, id := at.UnixMilli(), make([]byte, 10)
		for i := 9; i >= 0; i-- {
			id[i], ms = digits[ms&31], ms>>5
		}
		return fmt.Sprintf("seg/%s/agent-a-1-%s0000000000000001.seg", at.UTC().Format("2006/01/02/15"), id)
	}
	for name, c := range map[string]struct {
		age  time.Duration
		gen  uint64
		want string
	}{
		"collectable":         {30 * time.Hour, 3, "can be collected"},
		"young":               {time.Hour, 3, "younger"},
		"open slot":           {30 * time.Hour, 7, "still be committed"},
		"open slot and young": {time.Hour, 7, "still be committed"},
	} {
		f := golden(t)
		f[key(c.age)] = withSlot(f[goldenSegment], c.gen)
		r := deep(t, f, Options{Now: now})
		if len(r.Findings) != 1 || r.Findings[0].Code != OrphanSegment || !strings.Contains(r.Findings[0].Message, c.want) || r.Exit(true) != ExitOK {
			t.Errorf("%s: %+v", name, r.Findings)
		}
	}
	f := golden(t)
	f[key(time.Hour)] = []byte("junk")
	if r := deep(t, f, Options{Now: now}); !slices.Equal(codes(r), []Code{BlockFraming}) || r.Exit(false) != ExitOK {
		t.Errorf("an orphan that cannot be read: %+v", r.Findings)
	}
}

// A sample is a fixed share of the segments, and another seed is another
// share.
func TestSampling(t *testing.T) {
	f := golden(t)
	orphan := withSlot(f[goldenSegment], 3)
	for i := range 2000 {
		f[fmt.Sprintf("seg/2025/12/11/00/agent-a-1-01KC5BA700ZW%014d.seg", i+1)] = orphan
	}
	read := func(sample float64, seed uint64) uint64 {
		return deep(t, f, Options{Sample: sample, SampleSeed: seed}).Summary.SegmentsRead
	}
	if n := read(0, 0); n != 2001 {
		t.Errorf("all of them is %d", n)
	}
	a, again, b := read(0.1, 1), read(0.1, 1), read(0.1, 2)
	if a != again || a < 140 || a > 260 || b < 140 || b > 260 {
		t.Errorf("a tenth is %d, %d and %d", a, again, b)
	}
	delete(f, goldenSegment)
	if got := codes(deep(t, f, Options{Sample: 0.0001})); !slices.Equal(got, []Code{SegmentMissing}) {
		t.Errorf("a missing segment is found without reading any: %v", got)
	}
}

type gets struct {
	Files
	n atomic.Int64
}

func (g *gets) Get(ctx context.Context, key string, offset, size int64) ([]byte, error) {
	if strings.HasPrefix(key, "seg/") {
		g.n.Add(1)
	}
	return g.Files.Get(ctx, key, offset, size)
}

func TestSmallSegmentsCostOneRead(t *testing.T) {
	g := &gets{Files: golden(t)}
	if deep(t, g, Options{}); g.n.Load() != 1 {
		t.Errorf("%d reads", g.n.Load())
	}
	g = &gets{Files: golden(t)}
	if deep(t, g, Options{whole: 1}); g.n.Load() != 3 {
		t.Errorf("%d reads in ranges, not a header, a footer and a block", g.n.Load())
	}
}

func TestASegmentThatVanishesDuringTheAuditIsMissing(t *testing.T) {
	for _, whole := range []int64{0, 1} {
		r := deep(t, failing{golden(t), goldenSegment, ErrNotFound}, Options{whole: whole})
		if !slices.Equal(codes(r), []Code{SegmentMissing}) || !r.Complete {
			t.Errorf("whole up to %d: %+v", whole, r)
		}
	}
}
