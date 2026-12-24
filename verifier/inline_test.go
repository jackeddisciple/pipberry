package verifier

import (
	"bytes"
	"encoding/base64"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

const inlineGroup = "clicks.g0"

var (
	inlineRecord     = wire.CommitName(inlineGroup, 2)
	inlineNext       = wire.CommitName(inlineGroup, 3)
	inlineCheckpoint = checkpointName(inlineGroup, 3)
)

func inline(t testing.TB) Files { return bucketIn(t, "../testdata/formats/inline", 7) }

func TestABucketWithInlineDataIsClean(t *testing.T) {
	for mode, records := range map[Mode]uint64{Quick: 1, Standard: 3, Deep: 3} {
		r := audited(t, inline(t), mode)
		if len(r.Findings) != 0 || !r.Complete || r.Exit(true) != ExitOK || r.Summary.Records != records || r.Summary.Checkpoints != 1 {
			t.Errorf("%s: %+v", mode, r)
		}
	}
}

func swap(t *testing.T, f Files, key, old, now string) {
	t.Helper()
	if !strings.Contains(string(f[key]), old) {
		t.Fatalf("%s does not say %s", key, old)
	}
	f[key] = []byte(strings.Replace(string(f[key]), old, now, 1))
}

// resealed gives the checkpoint the digest it should have.
func resealed(t *testing.T, f Files) {
	t.Helper()
	_, rest, _ := strings.Cut(string(f[inlineCheckpoint]), `"digest":"`)
	swap(t, f, inlineCheckpoint, rest[:64], wire.Hash{}.String())
	swap(t, f, inlineCheckpoint, wire.Hash{}.String(), wire.Sum(f[inlineCheckpoint]).String())
}

// rewrite changes the record that holds data, and what the checkpoint says
// of it, and hashes the chain anew, as if it had been written that way.
func rewrite(t *testing.T, f Files, change *strings.Replacer) {
	t.Helper()
	held, next := wire.Sum(f[inlineRecord]).String(), wire.Sum(f[inlineNext]).String()
	before := f[inlineRecord]
	if f[inlineRecord] = []byte(change.Replace(string(before))); bytes.Equal(f[inlineRecord], before) {
		t.Fatal("nothing changed")
	}
	f[inlineCheckpoint] = []byte(change.Replace(string(f[inlineCheckpoint])))
	swap(t, f, inlineNext, held, wire.Sum(f[inlineRecord]).String())
	swap(t, f, inlineCheckpoint, next, wire.Sum(f[inlineNext]).String())
	resealed(t, f)
}

func TestWhatIsWrongWithInlineData(t *testing.T) {
	record, err := wire.DecodeCommit(inline(t)[inlineRecord])
	if err != nil {
		t.Fatal(err)
	}
	text, sum := base64.StdEncoding.EncodeToString, func(b []byte) string { return wire.Sum(b).String() }
	one, two := record.Entries[0].Blocks[0].Data, record.Entries[1].Blocks[0].Data
	flipped, newer, junk := bytes.Clone(one), bytes.Clone(two), []byte("junk")
	flipped[60] ^= 1
	newer[5] = 2

	for name, c := range map[string]struct {
		change *strings.Replacer
		want   []Code
	}{
		"a bit flipped":        {strings.NewReplacer(text(one), text(flipped)), []Code{BlockBytes}},
		"a byte is gone":       {strings.NewReplacer(text(two), text(two[1:]), `"inline":68`, `"inline":67`), []Code{BlockBytes}},
		"the blocks trade":     {strings.NewReplacer(text(one), text(two), text(two), text(one), sum(one), sum(two), sum(two), sum(one), `"inline":78`, `"inline":68`, `"inline":68`, `"inline":78`), []Code{BlockFraming}},
		"no block":             {strings.NewReplacer(text(two), text(junk), sum(two), sum(junk), `"inline":68`, `"inline":4`), []Code{BlockFraming}},
		"block from later":     {strings.NewReplacer(text(two), text(newer), sum(two), sum(newer)), []Code{ObjectFormat}},
		"the manifest is late": {strings.NewReplacer(text(one), text(append(bytes.Clone(one), 0))), []Code{BlockBytes, CheckpointState}},
	} {
		f := inline(t)
		rewrite(t, f, c.change)
		for _, mode := range []Mode{Standard, Deep} {
			if r := audited(t, f, mode); !slices.Equal(codes(r), c.want) {
				t.Errorf("%s, %s: %+v", name, mode, r.Findings)
			}
		}
	}

	// Nothing links to the newest record yet, so only its blocks can tell.
	f := inline(t)
	delete(f, inlineNext)
	delete(f, inlineCheckpoint)
	swap(t, f, inlineRecord, text(one), text(flipped))
	for _, mode := range []Mode{Quick, Standard, Deep} {
		if r := audited(t, f, mode); !slices.Equal(codes(r), []Code{BlockBytes}) {
			t.Errorf("the newest record, %s: %+v", mode, r.Findings)
		}
	}

	// A flip after the fact breaks the link too.
	f = inline(t)
	swap(t, f, inlineRecord, text(one), text(flipped))
	if r := audited(t, f, Standard); !slices.Equal(codes(r), []Code{HashLink, BlockBytes}) {
		t.Errorf("flipped later: %+v", r.Findings)
	}
}

func TestAManifestHasToNameInlineBlocksRight(t *testing.T) {
	for name, c := range map[string][2]string{
		"another length": {`"inline":78`, `"inline":77`},
		"another hash":   {`"sha256":"4b5d`, `"sha256":"4b5e`},
	} {
		f := inline(t)
		swap(t, f, inlineCheckpoint, c[0], c[1])
		resealed(t, f)
		if r := audited(t, f, Standard); !slices.Equal(codes(r), []Code{CheckpointState}) {
			t.Errorf("%s: %+v", name, r.Findings)
		}
	}
}
