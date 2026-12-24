package format

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

func sampleCheckpoint() *Checkpoint {
	seg := SegmentKey(1762245304000, "agent-b", 8, NewULID(1762245304000, [10]byte{1}))
	return &Checkpoint{
		Format: CheckpointFormat, Cluster: "c-01JB8Y8N4Q", CG: "orders.g3", Gen: 2000, SHA256: SumSHA256([]byte("record 2000")),
		CreatedMs: 1762245304512, Epoch: 8, Owner: "agent-b",
		Partitions: []CheckpointPartition{{Topic: "orders", Partition: 3, Next: 99411, LogStart: 120, Producers: []ProducerState{{
			ID: testProducer, LastSeq: 42, LastWriteMs: 1762245304512,
			Recent: []ProducerBatch{{Seq: 41, First: 99000, Last: 99210}, {Seq: 42, First: 99211, Last: 99410}},
		}}}},
		Manifest: Manifest{From: 1000, Commits: []ManifestCommit{{Gen: 1999, CreatedMs: 1762245304400, Entries: []Entry{{
			Topic: "orders", Partition: 3, Offsets: OffsetRange{First: 99211, Last: 99410},
			Blocks: []BlockRef{{Segment: seg, Range: ByteRange{Offset: 4096, Length: 73744}, SHA256: SumSHA256([]byte("block")), Records: 200, Producer: ProducerSeq{ID: testProducer, Seq: 42}}},
		}}}}},
		Prev: &PrevLink{Gen: 1000, SHA256: SumSHA256([]byte("checkpoint 1000"))},
	}
}

func TestCheckpointRoundTrips(t *testing.T) {
	c := sampleCheckpoint()
	b, err := EncodeCheckpoint(c)
	if err != nil {
		t.Fatal(err)
	}
	if c.Digest.IsZero() {
		t.Fatal("encode left the digest empty")
	}
	got, err := DecodeCheckpoint(b)
	if err != nil {
		t.Fatal(err)
	}
	again, err := EncodeCheckpoint(got)
	if err != nil || !bytes.Equal(again, b) {
		t.Fatalf("re-encoded %s, %v", again, err)
	}
	if _, err := EncodeCheckpoint(sampleCheckpoint()); err != nil {
		t.Fatal(err)
	}
}

// Checkpoints written before commits in manifests had times stay readable,
// and what they are is unchanged by reading them.
func TestCheckpointOfFormat1StillDecodes(t *testing.T) {
	raw, err := os.ReadFile("../../testdata/formats/old/checkpoint-1.json")
	if err != nil {
		t.Fatal(err)
	}
	c, err := DecodeCheckpoint(raw)
	if err != nil {
		t.Fatal(err)
	}
	if c.Format != 1 || len(c.Manifest.Commits) != 1 || c.Manifest.Commits[0].CreatedMs != 0 {
		t.Fatalf("decoded %+v", c)
	}
	if again, err := EncodeCheckpoint(c); err != nil || !bytes.Equal(again, raw) {
		t.Fatalf("re-encoded %s, %v", again, err)
	}
}

func TestCheckpointValidation(t *testing.T) {
	cases := map[string]func(c *Checkpoint){
		"format":             func(c *Checkpoint) { c.Format = 4 },
		"times in format 1":  func(c *Checkpoint) { c.Format = 1 },
		"bad cluster":        func(c *Checkpoint) { c.Cluster = "a b" },
		"bad owner":          func(c *Checkpoint) { c.Owner = "" },
		"gen zero":           func(c *Checkpoint) { c.Gen = 0 },
		"epoch zero":         func(c *Checkpoint) { c.Epoch = 0 },
		"no record hash":     func(c *Checkpoint) { c.SHA256 = Hash{} },
		"negative created":   func(c *Checkpoint) { c.CreatedMs = -1 },
		"successor unsealed": func(c *Checkpoint) { c.Successor = "agent-c" },
		"bad successor":      func(c *Checkpoint) { c.Sealed, c.Successor = true, "a/b" },
		"no partitions":      func(c *Checkpoint) { c.Partitions = nil },
		"partitions unsorted": func(c *Checkpoint) {
			c.Partitions = append(c.Partitions, CheckpointPartition{Topic: "orders", Partition: 1})
		},
		"partition twice":     func(c *Checkpoint) { c.Partitions = append(c.Partitions, c.Partitions[0]) },
		"log start past next": func(c *Checkpoint) { c.Partitions[0].LogStart = c.Partitions[0].Next + 1 },
		"nil producer":        func(c *Checkpoint) { c.Partitions[0].Producers[0].ID = UUID{} },
		"producers unsorted": func(c *Checkpoint) {
			p := c.Partitions[0].Producers[0]
			c.Partitions[0].Producers = append(c.Partitions[0].Producers, p)
		},
		"no recent":            func(c *Checkpoint) { c.Partitions[0].Producers[0].Recent = nil },
		"last seq mismatch":    func(c *Checkpoint) { c.Partitions[0].Producers[0].LastSeq = 43 },
		"recent past next":     func(c *Checkpoint) { c.Partitions[0].Producers[0].Recent[1].Last = 99411 },
		"recent out of order":  func(c *Checkpoint) { c.Partitions[0].Producers[0].Recent[0].Seq = 42 },
		"recent overlaps":      func(c *Checkpoint) { c.Partitions[0].Producers[0].Recent[0].Last = 99211 },
		"negative write time":  func(c *Checkpoint) { c.Partitions[0].Producers[0].LastWriteMs = -1 },
		"manifest from at gen": func(c *Checkpoint) { c.Manifest.From, c.Prev = c.Gen, nil },
		"manifest gen past":    func(c *Checkpoint) { c.Manifest.Commits[0].Gen = c.Gen + 1 },
		"manifest gen at from": func(c *Checkpoint) { c.Manifest.Commits[0].Gen = c.Manifest.From },
		"manifest unsorted": func(c *Checkpoint) {
			c.Manifest.Commits = append(c.Manifest.Commits, c.Manifest.Commits[0])
		},
		"manifest no time":   func(c *Checkpoint) { c.Manifest.Commits[0].CreatedMs = 0 },
		"manifest bad entry": func(c *Checkpoint) { c.Manifest.Commits[0].Entries[0].Blocks = nil },
		"prev not at from":   func(c *Checkpoint) { c.Prev.Gen = 999 },
		"prev without hash":  func(c *Checkpoint) { c.Prev.SHA256 = Hash{} },
		"prev from zero":     func(c *Checkpoint) { c.Manifest.From, c.Prev.Gen = 0, 0 },
		"empty partition id": func(c *Checkpoint) { c.Partitions[0].Topic = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := sampleCheckpoint()
			mutate(c)
			if _, err := EncodeCheckpoint(c); err == nil {
				t.Fatalf("encoded %+v", c)
			}
		})
	}
}

func TestCheckpointSealedWithSuccessor(t *testing.T) {
	c := sampleCheckpoint()
	c.Sealed, c.Successor = true, "agent-c"
	b, err := EncodeCheckpoint(c)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeCheckpoint(b)
	if err != nil || !got.Sealed || got.Successor != "agent-c" {
		t.Fatalf("decoded %+v, %v", got, err)
	}
}

func TestCheckpointDecodeIsStrict(t *testing.T) {
	good, err := EncodeCheckpoint(sampleCheckpoint())
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"not canonical":   bytes.Replace(good, []byte(`{"cg"`), []byte(`{ "cg"`), 1),
		"unknown field":   bytes.Replace(good, []byte(`{"cg"`), []byte(`{"a":1,"cg"`), 1),
		"truncated":       good[:len(good)-1],
		"changed number":  bytes.Replace(good, []byte(`"next":99411`), []byte(`"next":99412`), 1),
		"changed owner":   bytes.Replace(good, []byte(`"owner":"agent-b"`), []byte(`"owner":"agent-c"`), 1),
		"no digest":       bytes.Replace(good, []byte(`"digest":"`), []byte(`"digesx":"`), 1),
		"commit record":   []byte(`{"format":1}`),
		"negative number": bytes.Replace(good, []byte(`"epoch":8`), []byte(`"epoch":-8`), 1),
	}
	for name, in := range cases {
		if bytes.Equal(in, good) {
			t.Fatalf("%s: mutation did not apply", name)
		}
		if _, err := DecodeCheckpoint(in); err == nil {
			t.Errorf("%s: decoded %s", name, in)
		}
	}
	if _, err := DecodeCheckpoint(bytes.Replace(good, []byte(`"format":2`), []byte(`"format":4`), 1)); !errors.Is(err, ErrUnsupportedFormat) {
		t.Fatalf("future format: %v", err)
	}
	if _, err := DecodeCheckpoint(bytes.Replace(good, []byte(`"next":99411`), []byte(`"next":99412`), 1)); !errors.Is(err, ErrInvalidCheckpoint) {
		t.Fatalf("a changed number must fail the digest: %v", err)
	}
}

// Every single-bit flip of a stored checkpoint is rejected.
func TestCheckpointBitFlipsAreDetected(t *testing.T) {
	inline := sampleCheckpoint()
	inline.Format, inline.Manifest.Commits[0].Entries = InlineCheckpointFormat, NamedEntries(sampleInline(t).Entries)
	for _, c := range []*Checkpoint{sampleCheckpoint(), inline} {
		good, err := EncodeCheckpoint(c)
		if err != nil {
			t.Fatal(err)
		}
		for i := range len(good) * 8 {
			b := bytes.Clone(good)
			b[i/8] ^= 1 << (i % 8)
			if _, err := DecodeCheckpoint(b); err == nil {
				t.Fatalf("format %d: flip of bit %d accepted", c.Format, i)
			}
		}
	}
}

func FuzzDecodeCheckpoint(f *testing.F) {
	b, err := EncodeCheckpoint(sampleCheckpoint())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	f.Fuzz(func(t *testing.T, in []byte) {
		c, err := DecodeCheckpoint(in)
		if err != nil {
			return
		}
		out, err := EncodeCheckpoint(c)
		if err != nil {
			t.Fatalf("decoded checkpoint does not encode: %v", err)
		}
		if !bytes.Equal(out, in) {
			t.Fatalf("round trip changed the bytes:\n%s\n%s", in, out)
		}
	})
}
