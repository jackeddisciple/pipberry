package format

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"
)

const (
	testAttempt = "01JC2Q7Z5T9V4M3K8R6W2X1Y0B"
	testSegment = "seg/2025/11/04/08/agent-b-8-01JC2Q7Y000000000000000000"
)

var testProducer = UUID{0x01, 0x92, 0xf3, 0xa1, 0x7c, 0x2e, 0x7b, 0x44, 0x9a, 0x1d, 0x5f, 0x0c, 0x2b, 0x8e, 0x6d, 0x31}

func sampleAppend() *Commit {
	return &Commit{
		Format: 1, Cluster: "c-01JB8Y8N4Q", CG: "orders.g03", Gen: 1843, Kind: KindAppend, Epoch: 8,
		Writer:    Writer{Agent: "agent-b", Attempt: testAttempt},
		Prev:      &PrevLink{Gen: 1842, SHA256: SumSHA256([]byte("1842"))},
		CreatedMs: 1762245304512,
		Entries: []Entry{{
			Topic: "orders", Partition: 3, Offsets: OffsetRange{First: 99211, Last: 99410},
			Blocks: []BlockRef{{
				Segment: testSegment + ".seg", Range: ByteRange{Offset: 4096, Length: 73744},
				SHA256: SumSHA256([]byte("block")), Records: 200, Producer: ProducerSeq{ID: testProducer, Seq: 42},
			}},
		}},
	}
}

func sampleOf(kind Kind) *Commit {
	c := sampleAppend()
	c.Kind, c.Entries = kind, nil
	switch kind {
	case KindGenesis:
		c.Gen, c.Epoch, c.Prev = 1, 1, nil
		c.Genesis = &Genesis{Owner: "agent-a", Partitions: []PartitionRef{{Topic: "orders", Partition: 3}}}
	case KindAppend:
		return sampleAppend()
	case KindEpochChange:
		c.Epoch = 9
		c.Change = &EpochChange{From: 8, Owner: "agent-b", Reason: ReasonTakeover}
	case KindSeal:
		c.Seal = &Seal{Successor: "agent-c"}
	case KindTrim:
		c.Trims = []Trim{{Topic: "orders", Partition: 3, LogStart: 1200}}
	}
	return c
}

func TestEncodeCommitIsCanonical(t *testing.T) {
	b, err := EncodeCommit(sampleAppend())
	if err != nil {
		t.Fatal(err)
	}
	want := `{"cg":"orders.g03","cluster":"c-01JB8Y8N4Q","created_ms":1762245304512,"entries":[{"blocks":[{"producer":{"id":"0192f3a1-7c2e-7b44-9a1d-5f0c2b8e6d31","seq":42},"range":[4096,73744],"records":200,"segment":"` +
		testSegment + `.seg","sha256":"` + SumSHA256([]byte("block")).String() + `"}],"offsets":{"first":99211,"last":99410},"partition":3,"topic":"orders"}],"epoch":8,"format":1,"gen":1843,"kind":"append","prev":{"gen":1842,"sha256":"` +
		SumSHA256([]byte("1842")).String() + `"},"writer":{"agent":"agent-b","attempt":"` + testAttempt + `"}}`
	if string(b) != want {
		t.Fatalf("encoding mismatch\n got %s\nwant %s", b, want)
	}
}

func TestCommitRoundTripEveryKind(t *testing.T) {
	for _, k := range []Kind{KindGenesis, KindAppend, KindEpochChange, KindSeal, KindTrim} {
		t.Run(string(k), func(t *testing.T) {
			c := sampleOf(k)
			b, err := EncodeCommit(c)
			if err != nil {
				t.Fatal(err)
			}
			got, err := DecodeCommit(b)
			if err != nil {
				t.Fatalf("decode %s: %v", b, err)
			}
			if diff := cmp.Diff(c, got); diff != "" {
				t.Fatalf("round trip (-want +got):\n%s", diff)
			}
		})
	}
	sealNoSuccessor := sampleOf(KindSeal)
	sealNoSuccessor.Seal.Successor = ""
	b, err := EncodeCommit(sealNoSuccessor)
	if err != nil || !bytes.Contains(b, []byte(`"seal":{}`)) {
		t.Fatalf("seal without successor: %s %v", b, err)
	}
	if _, err := DecodeCommit(b); err != nil {
		t.Fatal(err)
	}
}

func TestValidateRejects(t *testing.T) {
	tests := []struct {
		name   string
		kind   Kind
		mutate func(c *Commit)
		want   string
	}{
		{"format", KindAppend, func(c *Commit) { c.Format = 3 }, "unsupported"},
		{"cluster id", KindAppend, func(c *Commit) { c.Cluster = "a/b" }, "cluster"},
		{"cg id", KindAppend, func(c *Commit) { c.CG = "" }, "cg"},
		{"writer agent", KindAppend, func(c *Commit) { c.Writer.Agent = "a b" }, "writer.agent"},
		{"attempt", KindAppend, func(c *Commit) { c.Writer.Attempt = "nope" }, "writer.attempt"},
		{"gen zero", KindAppend, func(c *Commit) { c.Gen = 0 }, "start at 1"},
		{"epoch zero", KindAppend, func(c *Commit) { c.Epoch = 0 }, "start at 1"},
		{"negative time", KindAppend, func(c *Commit) { c.CreatedMs = -1 }, "created_ms"},
		{"missing prev", KindAppend, func(c *Commit) { c.Prev = nil }, "prev"},
		{"prev gen", KindAppend, func(c *Commit) { c.Prev.Gen = 7 }, "prev"},
		{"genesis gen", KindGenesis, func(c *Commit) { c.Gen = 2 }, "genesis must be"},
		{"genesis epoch", KindGenesis, func(c *Commit) { c.Epoch = 2 }, "genesis must be"},
		{"genesis prev", KindGenesis, func(c *Commit) { c.Prev = &PrevLink{} }, "genesis must be"},
		{"genesis owner", KindGenesis, func(c *Commit) { c.Genesis.Owner = "" }, "genesis.owner"},
		{"genesis no partitions", KindGenesis, func(c *Commit) { c.Genesis.Partitions = []PartitionRef{} }, "at least one partition"},
		{"genesis dup partition", KindGenesis, func(c *Commit) {
			c.Genesis.Partitions = append(c.Genesis.Partitions, c.Genesis.Partitions[0])
		}, "duplicate"},
		{"unknown kind", KindAppend, func(c *Commit) { c.Kind = "merge" }, "unknown kind"},
		{"two bodies", KindAppend, func(c *Commit) { c.Seal = &Seal{} }, "exactly its own body"},
		{"no body", KindSeal, func(c *Commit) { c.Seal = nil }, "exactly its own body"},
		{"empty entries", KindAppend, func(c *Commit) { c.Entries = []Entry{} }, "at least one entry"},
		{"dup entry", KindAppend, func(c *Commit) { c.Entries = append(c.Entries, c.Entries[0]) }, "appears twice"},
		{"entry topic", KindAppend, func(c *Commit) { c.Entries[0].Topic = "" }, "topic"},
		{"last before first", KindAppend, func(c *Commit) { c.Entries[0].Offsets.Last = 1 }, "last < first"},
		{"no blocks", KindAppend, func(c *Commit) { c.Entries[0].Blocks = nil }, "no blocks"},
		{"record count", KindAppend, func(c *Commit) { c.Entries[0].Blocks[0].Records = 199 }, "sum to 199"},
		{"zero records", KindAppend, func(c *Commit) { c.Entries[0].Blocks[0].Records = 0 }, "at least 1"},
		{"segment key", KindAppend, func(c *Commit) { c.Entries[0].Blocks[0].Segment = "seg/x.seg" }, "invalid object key"},
		{"empty range", KindAppend, func(c *Commit) { c.Entries[0].Blocks[0].Range.Length = 0 }, "empty byte range"},
		{"range overflow", KindAppend, func(c *Commit) { c.Entries[0].Blocks[0].Range.Offset = 1<<64 - 2 }, "overflows"},
		{"nil producer", KindAppend, func(c *Commit) { c.Entries[0].Blocks[0].Producer.ID = UUID{} }, "nil UUID"},
		{"change epoch", KindEpochChange, func(c *Commit) { c.Epoch = 10 }, "must produce epoch 9"},
		{"change from zero", KindEpochChange, func(c *Commit) { c.Change.From = 0 }, "epoch_change from 0"},
		{"change owner", KindEpochChange, func(c *Commit) { c.Change.Owner = "" }, "change.owner"},
		{"change reason", KindEpochChange, func(c *Commit) { c.Change.Reason = "coup" }, "change.reason"},
		{"seal successor", KindSeal, func(c *Commit) { c.Seal.Successor = "a/b" }, "seal.successor"},
		{"empty trims", KindTrim, func(c *Commit) { c.Trims = []Trim{} }, "at least one partition"},
		{"dup trim", KindTrim, func(c *Commit) { c.Trims = append(c.Trims, c.Trims[0]) }, "appears twice"},
		{"trim topic", KindTrim, func(c *Commit) { c.Trims[0].Topic = "" }, "trims[0].topic"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := sampleOf(tt.kind)
			tt.mutate(c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tt.want)
			}
			if !errors.Is(err, ErrInvalidCommit) && !errors.Is(err, ErrUnsupportedFormat) {
				t.Fatalf("error %v is not a commit validation error", err)
			}
			if _, err := EncodeCommit(c); err == nil {
				t.Fatal("EncodeCommit accepted an invalid record")
			}
		})
	}
}

func TestDecodeCommitRejects(t *testing.T) {
	good, err := EncodeCommit(sampleAppend())
	if err != nil {
		t.Fatal(err)
	}
	s := string(good)
	tests := map[string]struct {
		in   string
		want error
	}{
		"whitespace":        {strings.Replace(s, `"cg":`, `"cg": `, 1), ErrNotCanonical},
		"unsorted keys":     {`{"format":1,"cg":"x"}`, ErrNotCanonical},
		"unknown field":     {strings.Replace(s, `"writer":`, `"wa":1,"writer":`, 1), ErrInvalidJSON},
		"future format":     {strings.Replace(s, `"format":1`, `"format":3`, 1), ErrUnsupportedFormat},
		"future with field": {strings.Replace(strings.Replace(s, `"format":1`, `"format":3`, 1), `"writer":`, `"wa":1,"writer":`, 1), ErrUnsupportedFormat},
		"no format":         {strings.Replace(s, `"format":1,`, ``, 1), ErrUnsupportedFormat},
		"null prev":         {`{"cg":"g","cluster":"c","created_ms":0,"epoch":1,"format":1,"gen":2,"kind":"seal","prev":null,"seal":{},"writer":{"agent":"a","attempt":"` + testAttempt + `"}}`, ErrNotCanonical},
		"upper hash":        {strings.Replace(s, SumSHA256([]byte("1842")).String(), strings.ToUpper(SumSHA256([]byte("1842")).String()), 1), ErrInvalidHash},
		"range triple":      {strings.Replace(s, `[4096,73744]`, `[4096,73744,1]`, 1), ErrInvalidCommit},
		"range too long":    {strings.Replace(s, `[4096,73744]`, `[4096,4294967296]`, 1), ErrInvalidCommit},
		"bad record count":  {strings.Replace(s, `"records":200`, `"records":201`, 1), ErrInvalidCommit},
		"float":             {strings.Replace(s, `"epoch":8`, `"epoch":8.5`, 1), ErrInvalidJSON},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeCommit([]byte(tt.in)); !errors.Is(err, tt.want) {
				t.Fatalf("DecodeCommit = %v, want %v", err, tt.want)
			}
		})
	}
}

func genCommit(t *rapid.T) *Commit {
	id := rapid.StringMatching(`[a-z][a-z0-9._-]{0,11}`)
	kind := rapid.SampledFrom([]Kind{KindGenesis, KindAppend, KindEpochChange, KindSeal, KindTrim}).Draw(t, "kind")
	var e [10]byte
	copy(e[:], rapid.SliceOfN(rapid.Byte(), 10, 10).Draw(t, "entropy"))
	c := &Commit{
		Format: 1, Cluster: id.Draw(t, "cluster"), CG: id.Draw(t, "cg"), Kind: kind,
		Gen: rapid.Uint64Range(2, 1<<40).Draw(t, "gen"), Epoch: rapid.Uint64Range(2, 1<<20).Draw(t, "epoch"),
		Writer:    Writer{Agent: id.Draw(t, "agent"), Attempt: NewULID(rapid.Uint64Range(0, 1<<48-1).Draw(t, "ms"), e)},
		CreatedMs: rapid.Int64Range(0, 1<<45).Draw(t, "created"),
	}
	var prev Hash
	copy(prev[:], rapid.SliceOfN(rapid.Byte(), 32, 32).Draw(t, "prev"))
	c.Prev = &PrevLink{Gen: c.Gen - 1, SHA256: prev}
	topic := rapid.StringMatching(`[a-z]{1,8}`)
	switch kind {
	case KindGenesis:
		c.Gen, c.Epoch, c.Prev = 1, 1, nil
		n := rapid.IntRange(1, 4).Draw(t, "parts")
		c.Genesis = &Genesis{Owner: id.Draw(t, "owner")}
		for i := range n {
			c.Genesis.Partitions = append(c.Genesis.Partitions, PartitionRef{Topic: topic.Draw(t, "topic"), Partition: uint32(i)})
		}
	case KindAppend:
		first := rapid.Uint64Range(0, 1<<40).Draw(t, "first")
		entry := Entry{Topic: topic.Draw(t, "topic"), Partition: rapid.Uint32().Draw(t, "p"), Offsets: OffsetRange{First: first, Last: first - 1}}
		for range rapid.IntRange(1, 4).Draw(t, "blocks") {
			var u UUID
			copy(u[:], rapid.SliceOfN(rapid.Byte(), 16, 16).Draw(t, "producer"))
			u[0] |= 1
			recs := rapid.Uint32Range(1, 1000).Draw(t, "records")
			entry.Offsets.Last += uint64(recs)
			entry.Blocks = append(entry.Blocks, BlockRef{
				Segment: SegmentKey(c.CreatedMs, c.Writer.Agent, c.Epoch, c.Writer.Attempt),
				Range:   ByteRange{Offset: rapid.Uint64Range(0, 1<<40).Draw(t, "off"), Length: rapid.Uint32Range(1, 1<<30).Draw(t, "len")},
				SHA256:  SumSHA256([]byte(c.Writer.Attempt)), Records: recs,
				Producer: ProducerSeq{ID: u, Seq: rapid.Uint64().Draw(t, "seq")},
			})
		}
		c.Entries = []Entry{entry}
	case KindEpochChange:
		c.Change = &EpochChange{From: c.Epoch - 1, Owner: c.Writer.Agent,
			Reason: rapid.SampledFrom([]ChangeReason{ReasonTakeover, ReasonHandoff, ReasonBootstrap}).Draw(t, "reason")}
	case KindSeal:
		c.Seal = &Seal{Successor: rapid.SampledFrom([]string{"", "agent-z"}).Draw(t, "succ")}
	case KindTrim:
		c.Trims = []Trim{{Topic: topic.Draw(t, "topic"), Partition: rapid.Uint32().Draw(t, "p"), LogStart: rapid.Uint64().Draw(t, "ls")}}
	}
	return c
}

func TestCommitRoundTripProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := genCommit(t)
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
		again, _ := EncodeCommit(got)
		if !bytes.Equal(again, b) {
			t.Fatal("re-encoding changed the bytes")
		}
	})
}

func FuzzDecodeCommit(f *testing.F) {
	inline, err := EncodeCommit(sampleInline(f))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(inline)
	for _, k := range []Kind{KindGenesis, KindAppend, KindEpochChange, KindSeal, KindTrim} {
		b, err := EncodeCommit(sampleOf(k))
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		c, err := DecodeCommit(in)
		if err != nil {
			return
		}
		out, err := EncodeCommit(c)
		if err != nil {
			t.Fatalf("decoded record does not re-encode: %v", err)
		}
		if !bytes.Equal(out, in) {
			t.Fatalf("decode/encode changed bytes:\n in %s\nout %s", in, out)
		}
	})
}
