package format

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"
)

func inlineRef(t testing.TB, b Block) BlockRef {
	t.Helper()
	raw, sum, err := EncodeBlock(&b)
	if err != nil {
		t.Fatal(err)
	}
	return BlockRef{Data: raw, SHA256: sum, Records: uint32(len(b.Records)), Producer: ProducerSeq{ID: b.Producer, Seq: b.Seq}}
}

// sampleInline carries two batches for partition 3 and one for partition 4.
func sampleInline(t testing.TB) *Commit {
	batch := func(p uint32, seq uint64, values ...string) BlockRef {
		b := Block{Topic: "orders", Partition: p, Producer: testProducer, Seq: seq}
		for _, v := range values {
			b.Records = append(b.Records, Record{Key: []byte("k"), Value: []byte(v)})
		}
		return inlineRef(t, b)
	}
	c := sampleAppend()
	c.Format = InlineCommitFormat
	c.Entries = []Entry{
		{Topic: "orders", Partition: 3, Offsets: OffsetRange{First: 99211, Last: 99213}, Blocks: []BlockRef{batch(3, 42, "a", "b"), batch(3, 43, "c")}},
		{Topic: "orders", Partition: 4, Offsets: OffsetRange{First: 7, Last: 7}, Blocks: []BlockRef{batch(4, 9, "d")}},
	}
	return c
}

func TestInlineCommitRoundTrips(t *testing.T) {
	c := sampleInline(t)
	b, err := EncodeCommit(c)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "segment") || strings.Contains(string(b), "range") || strings.Contains(string(b), "inline") {
		t.Fatalf("an inline block says where a segment is: %s", b)
	}
	got, err := DecodeCommit(b)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(c, got); diff != "" {
		t.Fatalf("round trip (-want +got):\n%s", diff)
	}
	blk, err := DecodeBlock(got.Entries[0].Blocks[1].Data, got.Entries[0].Blocks[1].SHA256)
	if err != nil || len(blk.Records) != 1 || string(blk.Records[0].Value) != "c" {
		t.Fatalf("the block decodes to %+v, %v", blk, err)
	}
}

// An inline block is what a segment would have held, so everything that
// reads blocks reads both.
func TestInlineBlocksAreTheBlocksOfASegment(t *testing.T) {
	for _, b := range sampleBlocks() {
		raw, sum, err := EncodeBlock(&b)
		if err != nil {
			t.Fatal(err)
		}
		seg, index, err := EncodeSegment(sampleHeader(), []Block{b})
		if err != nil {
			t.Fatal(err)
		}
		if at := index[0]; !bytes.Equal(raw, seg[at.Offset:at.Offset+uint64(at.Length)]) || sum != at.SHA256 {
			t.Fatalf("%s/%d differs inline and in a segment", b.Topic, b.Partition)
		}
		if b.EncodedSize() != len(raw) {
			t.Fatalf("EncodedSize = %d, the block takes %d", b.EncodedSize(), len(raw))
		}
	}
}

func TestInlineCommitRejects(t *testing.T) {
	big := inlineRef(t, Block{Topic: "orders", Partition: 3, Producer: testProducer, Seq: 42, Records: []Record{{Value: make([]byte, MaxInline)}}})
	first := func(c *Commit) *BlockRef { return &c.Entries[0].Blocks[0] }
	tests := map[string]struct {
		mutate func(c *Commit)
		want   string
	}{
		"inline in format 1":     {func(c *Commit) { c.Format = CommitFormat }, "format 1 cannot hold them"},
		"segment in format 2":    {func(c *Commit) { c.Entries = sampleAppend().Entries }, "not inline"},
		"some in a segment":      {func(c *Commit) { *first(c) = sampleAppend().Entries[0].Blocks[0] }, "only some"},
		"format 2 trim":          {func(c *Commit) { f := sampleOf(KindTrim); f.Format = InlineCommitFormat; *c = *f }, "only an append"},
		"no bytes":               {func(c *Commit) { first(c).Data = nil }, "neither in a segment nor inline"},
		"a range":                {func(c *Commit) { first(c).Range.Length = 1 }, "with a byte range"},
		"a length and the bytes": {func(c *Commit) { first(c).Inline = uint32(len(first(c).Data)) }, "does not name its length"},
		"only a length":          {func(c *Commit) { first(c).Inline, first(c).Data = 90, nil }, "does not name its length"},
		"both places":            {func(c *Commit) { first(c).Segment = testSegment + ".seg" }, "in a segment and inline"},
		"too much": {func(c *Commit) {
			c.Entries = []Entry{{Topic: "orders", Partition: 3, Offsets: OffsetRange{First: 99211, Last: 99211}, Blocks: []BlockRef{big}}}
		}, "at most 65536"},
		"other bytes":     {func(c *Commit) { first(c).Data = c.Entries[0].Blocks[1].Data }, "sha256 mismatch"},
		"other hash":      {func(c *Commit) { first(c).SHA256 = SumSHA256(nil) }, "sha256 mismatch"},
		"other partition": {func(c *Commit) { c.Entries[0].Partition = 5 }, "orders/3"},
		"other topic":     {func(c *Commit) { c.Entries[0].Topic = "clicks" }, "orders/3"},
		"other producer":  {func(c *Commit) { first(c).Producer.ID[0]++ }, "holds"},
		"other sequence":  {func(c *Commit) { first(c).Producer.Seq++ }, "holds"},
		"other count": {func(c *Commit) {
			first(c).Records++
			c.Entries[0].Offsets.Last++
		}, "holds 2 records"},
		"not a block": {func(c *Commit) { first(c).Data, first(c).SHA256 = []byte("junk"), SumSHA256([]byte("junk")) }, "block"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			c := sampleInline(t)
			tt.mutate(c)
			_, err := EncodeCommit(c)
			if err == nil || !strings.Contains(err.Error(), tt.want) || !errors.Is(err, ErrInvalidCommit) {
				t.Fatalf("EncodeCommit = %v, want an invalid commit saying %q", err, tt.want)
			}
		})
	}
}

// Stored bytes are held to the same rules as those an agent writes.
func TestDecodeInlineCommitRejects(t *testing.T) {
	good, err := EncodeCommit(sampleInline(t))
	if err != nil {
		t.Fatal(err)
	}
	s := string(good)
	data := base64.StdEncoding.EncodeToString(sampleInline(t).Entries[0].Blocks[0].Data)
	flipped := []byte(data)
	if at := len(flipped) / 2; flipped[at] == 'A' {
		flipped[at] = 'B'
	} else {
		flipped[at] = 'A'
	}
	for name, tt := range map[string]struct {
		in   string
		want error
	}{
		"called format 1": {strings.Replace(s, `"format":2`, `"format":1`, 1), ErrInvalidCommit},
		"future format":   {strings.Replace(s, `"format":2`, `"format":3`, 1), ErrUnsupportedFormat},
		"flipped bit":     {strings.Replace(s, data, string(flipped), 1), ErrInvalidCommit},
		"not base64":      {strings.Replace(s, data, "*"+data[1:], 1), ErrInvalidJSON},
		"line break":      {strings.Replace(s, data, data[:8]+`\n`+data[8:], 1), ErrNotCanonical},
		"no data":         {strings.Replace(s, data, "", 1), ErrNotCanonical},
	} {
		t.Run(name, func(t *testing.T) {
			if tt.in == s {
				t.Fatal("nothing was changed")
			}
			if _, err := DecodeCommit([]byte(tt.in)); !errors.Is(err, tt.want) {
				t.Fatalf("DecodeCommit = %v, want %v", err, tt.want)
			}
		})
	}
}

// Every flipped bit of a stored inline record is caught without looking at
// the record after it, or changes a field that the block does not repeat.
func TestInlineDataBitFlipsAreDetected(t *testing.T) {
	c := sampleInline(t)
	for i := range c.Entries[0].Blocks[0].Data {
		for bit := range 8 {
			c := sampleInline(t)
			c.Entries[0].Blocks[0].Data[i] ^= 1 << bit
			raw, err := MarshalCanonical(c)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeCommit(raw); err == nil {
				t.Fatalf("bit %d of byte %d flipped and the record decodes", bit, i)
			}
		}
	}
}

func TestManifestsNameInlineBlocks(t *testing.T) {
	c := sampleInline(t)
	named := NamedEntries(c.Entries)
	for i := range named {
		for j, b := range named[i].Blocks {
			was := c.Entries[i].Blocks[j]
			if b.Data != nil || int(b.Inline) != len(was.Data) || b.Size() != was.Size() || b.SHA256 != was.SHA256 || !b.IsInline() {
				t.Fatalf("%+v is named %+v", was, b)
			}
		}
	}
	if c.Entries[0].Blocks[0].Data == nil {
		t.Fatal("naming the blocks took the bytes from the record")
	}
	segments := sampleAppend().Entries
	if got := NamedEntries(segments); &got[0] != &segments[0] {
		t.Fatal("entries without inline blocks were copied")
	}

	ck := sampleCheckpoint()
	ck.Format = InlineCheckpointFormat
	ck.Manifest.Commits = append(ck.Manifest.Commits, ManifestCommit{Gen: 2000, CreatedMs: 1762245304500, Entries: named})
	b, err := EncodeCheckpoint(ck)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeCheckpoint(b)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(ck, got); diff != "" {
		t.Fatalf("round trip (-want +got):\n%s", diff)
	}
	if ManifestFormat(ck.Manifest) != InlineCheckpointFormat || ManifestFormat(sampleCheckpoint().Manifest) != CheckpointFormat {
		t.Fatal("the format does not follow from the manifest")
	}
}

func TestInlineCheckpointRejects(t *testing.T) {
	for name, tt := range map[string]struct {
		mutate func(c *Checkpoint)
		want   string
	}{
		"format 2":           {func(c *Checkpoint) { c.Format = CheckpointFormat }, "format 2 cannot name them"},
		"nothing inline":     {func(c *Checkpoint) { *c = *sampleCheckpoint(); c.Format = InlineCheckpointFormat }, "nothing inline"},
		"the bytes":          {func(c *Checkpoint) { c.Manifest.Commits[0].Entries = sampleInline(t).Entries }, "does not hold it"},
		"both in one commit": {func(c *Checkpoint) { c.Manifest.Commits[0].Entries[0].Blocks[0] = sampleAppend().Entries[0].Blocks[0] }, "only some"},
		"more than fits":     {func(c *Checkpoint) { c.Manifest.Commits[0].Entries[0].Blocks[0].Inline = MaxInline }, "at most 65536"},
	} {
		t.Run(name, func(t *testing.T) {
			c := sampleCheckpoint()
			c.Format = InlineCheckpointFormat
			c.Manifest.Commits[0].Entries = NamedEntries(sampleInline(t).Entries)
			if _, err := EncodeCheckpoint(c); err != nil {
				t.Fatal(err)
			}
			tt.mutate(c)
			if _, err := EncodeCheckpoint(c); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("EncodeCheckpoint = %v, want an error saying %q", err, tt.want)
			}
		})
	}
}

func genInline(t *rapid.T) *Commit {
	c := genCommit(t)
	c.Format, c.Kind = InlineCommitFormat, KindAppend
	c.Genesis, c.Change, c.Seal, c.Trims, c.Entries = nil, nil, nil, nil, nil
	if c.Prev == nil {
		c.Gen, c.Epoch, c.Prev = 2, 1, &PrevLink{Gen: 1}
	}
	topic := rapid.StringMatching(`[a-z]{1,8}`).Draw(t, "inline topic")
	for p := range rapid.IntRange(1, 4).Draw(t, "partitions") {
		first := rapid.Uint64Range(0, 1<<40).Draw(t, "inline first")
		e := Entry{Topic: topic, Partition: uint32(p), Offsets: OffsetRange{First: first, Last: first - 1}}
		for s := range rapid.IntRange(1, 3).Draw(t, "batches") {
			b := Block{Topic: topic, Partition: uint32(p), Producer: testProducer, Seq: uint64(s)}
			for range rapid.IntRange(1, 4).Draw(t, "inline records") {
				b.Records = append(b.Records, Record{
					TimestampDelta: rapid.Int64Range(-1000, 1000).Draw(t, "delta"),
					Value:          rapid.SliceOfN(rapid.Byte(), 0, 40).Draw(t, "value"),
				})
			}
			raw, sum, err := EncodeBlock(&b)
			if err != nil {
				t.Fatal(err)
			}
			e.Offsets.Last += uint64(len(b.Records))
			e.Blocks = append(e.Blocks, BlockRef{Data: raw, SHA256: sum, Records: uint32(len(b.Records)), Producer: ProducerSeq{ID: b.Producer, Seq: b.Seq}})
		}
		c.Entries = append(c.Entries, e)
	}
	return c
}

func TestInlineCommitRoundTripProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := genInline(t)
		b, err := EncodeCommit(c)
		if err != nil {
			t.Fatalf("generated invalid commit: %v", err)
		}
		got, err := DecodeCommit(b)
		if err != nil {
			t.Fatalf("decode: %v\n%s", err, b)
		}
		if diff := cmp.Diff(c, got); diff != "" {
			t.Fatalf("round trip (-want +got):\n%s", diff)
		}
	})
}
