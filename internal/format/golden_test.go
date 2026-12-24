package format

import (
	"bytes"
	"encoding/hex"
	"flag"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "rewrite golden files")

const (
	snapshotDir = "../../testdata/formats/snapshot"
	inlineDir   = "../../testdata/formats/inline"
	formatsDoc  = "../../docs/formats.md"
	goldenMs    = int64(1765411200000)
	goldenCG    = "orders.g0"
	inlineCG    = "clicks.g0"
)

// goldenSnapshot is a small valid bucket: one segment, a six-record chain
// that uses every record kind, the group's hint, its owner's heartbeat and a
// consumer group's offset chain.
// Keys are bucket keys.
func goldenSnapshot(t testing.TB) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	segKey := SegmentKey(goldenMs, "agent-a", 1, NewULID(uint64(goldenMs), [10]byte{0xff}))
	seg, idx, err := EncodeSegment(
		SegmentHeader{WriterEpoch: 1, CreatedMs: goldenMs, WriterAgent: "agent-a", Intents: []Intent{{CG: goldenCG, Gen: 2}}},
		[]Block{{Topic: "orders", Partition: 0, Producer: testProducer, Seq: 0, Records: []Record{
			{TimestampDelta: 0, Key: []byte("k1"), Value: []byte("hello")},
			{TimestampDelta: 3, Value: []byte("world"), Headers: []RecordHeader{{Key: "h", Value: []byte("v")}}},
		}}},
	)
	if err != nil {
		t.Fatal(err)
	}
	files[segKey] = seg

	base := func(gen uint64, kind Kind, epoch uint64, agent string) *Commit {
		return &Commit{Format: 1, Cluster: "c-golden", CG: goldenCG, Gen: gen, Kind: kind, Epoch: epoch,
			Writer: Writer{Agent: agent, Attempt: NewULID(uint64(goldenMs)+gen, [10]byte{byte(gen)})}, CreatedMs: goldenMs + int64(gen)*1000}
	}
	chain := []*Commit{
		func() *Commit {
			c := base(1, KindGenesis, 1, "agent-a")
			c.Genesis = &Genesis{Owner: "agent-a", Partitions: []PartitionRef{{Topic: "orders", Partition: 0}}}
			return c
		}(),
		func() *Commit {
			c := base(2, KindAppend, 1, "agent-a")
			c.Entries = []Entry{{Topic: "orders", Partition: 0, Offsets: OffsetRange{First: 0, Last: 1}, Blocks: []BlockRef{{
				Segment: segKey, Range: ByteRange{Offset: idx[0].Offset, Length: idx[0].Length}, SHA256: idx[0].SHA256,
				Records: 2, Producer: ProducerSeq{ID: testProducer, Seq: 0},
			}}}}
			return c
		}(),
		func() *Commit {
			c := base(3, KindEpochChange, 2, "agent-b")
			c.Change = &EpochChange{From: 1, Owner: "agent-b", Reason: ReasonTakeover}
			return c
		}(),
		func() *Commit {
			c := base(4, KindTrim, 2, "agent-b")
			c.Trims = []Trim{{Topic: "orders", Partition: 0, LogStart: 1}}
			return c
		}(),
		func() *Commit {
			c := base(5, KindSeal, 2, "agent-b")
			c.Seal = &Seal{Successor: "agent-c"}
			return c
		}(),
		func() *Commit {
			c := base(6, KindEpochChange, 3, "agent-c")
			c.Change = &EpochChange{From: 2, Owner: "agent-c", Reason: ReasonHandoff}
			return c
		}(),
	}
	cluster, err := EncodeClusterInfo(NewClusterInfo("c-golden", goldenMs-2000, 0))
	if err != nil {
		t.Fatal(err)
	}
	files[ClusterKey()] = cluster
	rev := &TopicRevision{
		Format: TopicFormat, Cluster: "c-golden", Topic: "orders", TopicID: NewULID(uint64(goldenMs)-1000, [10]byte{0xee}), Rev: 1,
		Agent: "agent-a", CreatedMs: goldenMs - 1000, Partitions: 1, CGSize: 1, MaxRecordBytes: 1 << 20,
		Producers: ProducerRules{Window: 5, ExpiryMs: 7 * 24 * 3600 * 1000},
	}
	var prevRev []byte
	for _, retention := range []int64{0, 7 * 24 * 3600 * 1000} {
		if prevRev != nil {
			rev.Rev, rev.Prev, rev.CreatedMs = rev.Rev+1, &RevLink{Rev: rev.Rev, SHA256: SumSHA256(prevRev)}, goldenMs+10_000
		}
		rev.RetentionMs = retention
		if prevRev, err = EncodeTopicRevision(rev); err != nil {
			t.Fatal(err)
		}
		files[TopicRevisionKey("orders", rev.Rev)] = prevRev
	}

	hint, err := EncodeHint(&Hint{Format: HintFormat, Cluster: "c-golden", CG: goldenCG, HeadAtLeast: 6, Epoch: 3, Owner: "agent-c", UpdatedMs: goldenMs + 6000})
	if err != nil {
		t.Fatal(err)
	}
	files[HintKey(goldenCG)] = hint
	beat, err := EncodeHeartbeat(&Heartbeat{
		Format: HeartbeatFormat, Cluster: "c-golden", Agent: "agent-c", Incarnation: NewULID(uint64(goldenMs)+5000, [10]byte{0xcc}), Seq: 41,
		Endpoint: "http://agent-c.internal:9090", Owned: []OwnedGroup{{CG: goldenCG, Epoch: 3}}, Free: []string{"orders.g1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	files[AgentKey("agent-c")] = beat

	offset := &OffsetCommit{Format: OffsetFormat, Cluster: "c-golden", Group: "billing", Topic: "orders", Gen: 1, Offset: 1, Member: "worker-1", Agent: "agent-a", CreatedMs: goldenMs + 7000}
	first, err := EncodeOffsetCommit(offset)
	if err != nil {
		t.Fatal(err)
	}
	files[offset.Chain().Key(1)] = first
	offset.Gen, offset.Prev, offset.Offset, offset.CreatedMs = 2, &PrevLink{Gen: 1, SHA256: SumSHA256(first)}, 2, goldenMs+8000
	offset.Member, offset.Metadata, offset.Agent = "worker-2", "took over from worker-1", "agent-c"
	if files[offset.Chain().Key(2)], err = EncodeOffsetCommit(offset); err != nil {
		t.Fatal(err)
	}

	var prev []byte
	for _, c := range chain {
		if prev != nil {
			c.Prev = &PrevLink{Gen: c.Gen - 1, SHA256: SumSHA256(prev)}
		}
		b, err := EncodeCommit(c)
		if err != nil {
			t.Fatalf("gen %d: %v", c.Gen, err)
		}
		files[LogKey(goldenCG, c.Gen)] = b
		prev = b
	}
	goldenCheckpoints(t, files, chain)
	return files
}

// goldenCheckpoints adds checkpoints at gens 2 and 6 of the golden chain:
// the first carries the append in its manifest, the second links to it.
func goldenCheckpoints(t testing.TB, files map[string][]byte, chain []*Commit) {
	t.Helper()
	at := func(gen uint64, epoch uint64, owner string, logStart uint64) *Checkpoint {
		return &Checkpoint{
			Format: CheckpointFormat, Cluster: "c-golden", CG: goldenCG, Gen: gen, SHA256: SumSHA256(files[LogKey(goldenCG, gen)]),
			CreatedMs: chain[gen-1].CreatedMs, Epoch: epoch, Owner: owner,
			Partitions: []CheckpointPartition{{Topic: "orders", Partition: 0, Next: 2, LogStart: logStart, Producers: []ProducerState{{
				ID: testProducer, LastSeq: 0, LastWriteMs: chain[1].CreatedMs, Recent: []ProducerBatch{{Seq: 0, First: 0, Last: 1}},
			}}}},
		}
	}
	first := at(2, 1, "agent-a", 0)
	first.Manifest = Manifest{Commits: []ManifestCommit{{Gen: 2, CreatedMs: chain[1].CreatedMs, Entries: chain[1].Entries}}}
	b, err := EncodeCheckpoint(first)
	if err != nil {
		t.Fatal(err)
	}
	files[CheckpointKey(goldenCG, 2)] = b
	second := at(6, 3, "agent-c", 1)
	second.Manifest, second.Prev = Manifest{From: 2}, &PrevLink{Gen: 2, SHA256: SumSHA256(b)}
	if b, err = EncodeCheckpoint(second); err != nil {
		t.Fatal(err)
	}
	files[CheckpointKey(goldenCG, 6)] = b
}

// goldenInline is a bucket with one group of two partitions: a genesis, an
// append that holds its batches itself, one that left its batch in a segment,
// and a checkpoint that names both.
func goldenInline(t testing.TB) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	put := func(key string, b []byte, err error) {
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		files[key] = b
	}
	const cluster = "c-inline"
	b, err := EncodeClusterInfo(NewClusterInfo(cluster, goldenMs-2000, 0))
	put(ClusterKey(), b, err)
	b, err = EncodeTopicRevision(&TopicRevision{
		Format: TopicFormat, Cluster: cluster, Topic: "clicks", TopicID: NewULID(uint64(goldenMs)-1000, [10]byte{0xdd}), Rev: 1,
		Agent: "agent-a", CreatedMs: goldenMs - 1000, Partitions: 2, CGSize: 2, MaxRecordBytes: 1 << 20,
		Producers: ProducerRules{Window: 5, ExpiryMs: 7 * 24 * 3600 * 1000},
	})
	put(TopicRevisionKey("clicks", 1), b, err)

	batch := func(p uint32, seq uint64, values ...string) *Block {
		blk := &Block{Topic: "clicks", Partition: p, Producer: testProducer, Seq: seq}
		for i, v := range values {
			blk.Records = append(blk.Records, Record{TimestampDelta: int64(i), Value: []byte(v)})
		}
		return blk
	}
	held := func(blk *Block) BlockRef {
		raw, sum, err := EncodeBlock(blk)
		if err != nil {
			t.Fatal(err)
		}
		return BlockRef{Data: raw, SHA256: sum, Records: uint32(len(blk.Records)), Producer: ProducerSeq{ID: blk.Producer, Seq: blk.Seq}}
	}
	record := func(gen uint64, format int, kind Kind) *Commit {
		c := &Commit{Format: format, Cluster: cluster, CG: inlineCG, Gen: gen, Kind: kind, Epoch: 1,
			Writer: Writer{Agent: "agent-a", Attempt: NewULID(uint64(goldenMs)+gen, [10]byte{byte(gen), 0x1})}, CreatedMs: goldenMs + int64(gen)*1000}
		if gen > 1 {
			c.Prev = &PrevLink{Gen: gen - 1, SHA256: SumSHA256(files[LogKey(inlineCG, gen-1)])}
		}
		return c
	}
	genesis := record(1, CommitFormat, KindGenesis)
	genesis.Genesis = &Genesis{Owner: "agent-a", Partitions: []PartitionRef{{Topic: "clicks", Partition: 0}, {Topic: "clicks", Partition: 1}}}
	b, err = EncodeCommit(genesis)
	put(LogKey(inlineCG, 1), b, err)

	inline := record(2, InlineCommitFormat, KindAppend)
	inline.Entries = []Entry{
		{Topic: "clicks", Partition: 0, Offsets: OffsetRange{First: 0, Last: 1}, Blocks: []BlockRef{held(batch(0, 0, "hello", "world"))}},
		{Topic: "clicks", Partition: 1, Offsets: OffsetRange{First: 0, Last: 0}, Blocks: []BlockRef{held(batch(1, 0, "inline"))}},
	}
	b, err = EncodeCommit(inline)
	put(LogKey(inlineCG, 2), b, err)

	apart := record(3, CommitFormat, KindAppend)
	segKey := SegmentKey(apart.CreatedMs, "agent-a", 1, NewULID(uint64(apart.CreatedMs), [10]byte{0xfe}))
	seg, idx, err := EncodeSegment(
		SegmentHeader{WriterEpoch: 1, CreatedMs: apart.CreatedMs, WriterAgent: "agent-a", Intents: []Intent{{CG: inlineCG, Gen: 3}}},
		[]Block{*batch(0, 1, "in a segment")},
	)
	put(segKey, seg, err)
	apart.Entries = []Entry{{Topic: "clicks", Partition: 0, Offsets: OffsetRange{First: 2, Last: 2}, Blocks: []BlockRef{{
		Segment: segKey, Range: ByteRange{Offset: idx[0].Offset, Length: idx[0].Length}, SHA256: idx[0].SHA256, Records: 1, Producer: ProducerSeq{ID: testProducer, Seq: 1},
	}}}}
	last, err := EncodeCommit(apart)
	put(LogKey(inlineCG, 3), last, err)

	ck := &Checkpoint{
		Cluster: cluster, CG: inlineCG, Gen: 3, SHA256: SumSHA256(last), CreatedMs: apart.CreatedMs, Epoch: 1, Owner: "agent-a",
		Partitions: []CheckpointPartition{
			{Topic: "clicks", Partition: 0, Next: 3, Producers: []ProducerState{{ID: testProducer, LastSeq: 1, LastWriteMs: apart.CreatedMs, Recent: []ProducerBatch{{Seq: 0, First: 0, Last: 1}, {Seq: 1, First: 2, Last: 2}}}}},
			{Topic: "clicks", Partition: 1, Next: 1, Producers: []ProducerState{{ID: testProducer, LastSeq: 0, LastWriteMs: inline.CreatedMs, Recent: []ProducerBatch{{Seq: 0, First: 0, Last: 0}}}}},
		},
		Manifest: Manifest{Commits: []ManifestCommit{
			{Gen: 2, CreatedMs: inline.CreatedMs, Entries: NamedEntries(inline.Entries)},
			{Gen: 3, CreatedMs: apart.CreatedMs, Entries: apart.Entries},
		}},
	}
	ck.Format = ManifestFormat(ck.Manifest)
	b, err = EncodeCheckpoint(ck)
	put(CheckpointKey(inlineCG, 3), b, err)
	return files
}

func TestGoldenSnapshots(t *testing.T) {
	t.Run("snapshot", func(t *testing.T) { checkGolden(t, snapshotDir, goldenSnapshot(t)) })
	t.Run("inline", func(t *testing.T) { checkGolden(t, inlineDir, goldenInline(t)) })
}

func checkGolden(t *testing.T, dir string, want map[string][]byte) {
	if *update {
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		for key, b := range want {
			path := filepath.Join(dir, filepath.FromSlash(key))
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	got := map[string][]byte{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		got[filepath.ToSlash(rel)], err = os.ReadFile(path)
		return err
	})
	if err != nil {
		t.Fatalf("%v (run `make golden` to create the goldens)", err)
	}
	for key := range want {
		if !bytes.Equal(got[key], want[key]) {
			t.Errorf("%s differs from the encoder's output; if the change is intended, bump the format version, add an ADR and run `make golden`", key)
		}
	}
	for key := range got {
		if _, ok := want[key]; !ok {
			t.Errorf("unexpected golden file %s", key)
		}
	}
}

func TestGoldenDecodes(t *testing.T) {
	t.Run("snapshot", func(t *testing.T) { decodeGolden(t, goldenSnapshot(t)) })
	t.Run("inline", func(t *testing.T) { decodeGolden(t, goldenInline(t)) })
}

func decodeGolden(t *testing.T, files map[string][]byte) {
	for _, k := range slices.Sorted(maps.Keys(files)) {
		var err error
		switch {
		case strings.HasSuffix(k, ".seg"):
			_, err = DecodeSegment(files[k])
		case k == ClusterKey():
			_, err = DecodeClusterInfo(files[k])
		case strings.HasPrefix(k, "topics/"):
			_, err = DecodeTopicRevision(files[k])
		case k == HintKey(goldenCG):
			_, err = DecodeHint(files[k])
		case strings.HasPrefix(k, "agents/"):
			_, err = DecodeHeartbeat(files[k])
		case strings.HasPrefix(k, "groups/"):
			_, err = DecodeOffsetCommit(files[k])
		case strings.Contains(k, "/ckpt/"):
			_, err = DecodeCheckpoint(files[k])
		default:
			_, err = DecodeCommit(files[k])
		}
		if err != nil {
			t.Errorf("%s: %v", k, err)
		}
	}
}

var docBlock = regexp.MustCompile("(?s)<!-- golden:([a-z0-9-]+) -->\\s*```[a-z]*\\n(.*?)```")

// The vectors printed in docs/formats.md must be the golden bytes.
func TestGoldenMatchesDocs(t *testing.T) {
	doc, err := os.ReadFile(formatsDoc)
	if err != nil {
		t.Fatal(err)
	}
	files, inline := goldenSnapshot(t), goldenInline(t)
	var segment []byte
	for k, b := range files {
		if strings.HasSuffix(k, ".seg") {
			segment = b
		}
	}
	want := map[string]string{
		"segment-hex":   hexDump(segment),
		"commit-append": string(files[LogKey(goldenCG, 2)]) + "\n",
		"chain-hashes":  chainHashes(files),
		"topic-rev":     string(files[TopicRevisionKey("orders", 1)]) + "\n",
		"cluster":       string(files[ClusterKey()]) + "\n",
		"hint":          string(files[HintKey(goldenCG)]) + "\n",
		"heartbeat":     string(files[AgentKey("agent-c")]) + "\n",
		"offset":        string(files[OffsetKey("billing", "orders", 0, 2)]) + "\n",
		"checkpoint":    string(files[CheckpointKey(goldenCG, 6)]) + "\n",
		"commit-inline": string(inline[LogKey(inlineCG, 2)]) + "\n",
	}
	if *update {
		doc = docBlock.ReplaceAllFunc(doc, func(m []byte) []byte {
			sub := docBlock.FindSubmatchIndex(m)
			if w, ok := want[string(m[sub[2]:sub[3]])]; ok {
				return append(append(bytes.Clone(m[:sub[4]]), w...), "```"...)
			}
			return m
		})
		if err := os.WriteFile(formatsDoc, doc, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	found := map[string]bool{}
	for _, m := range docBlock.FindAllSubmatch(doc, -1) {
		name, body := string(m[1]), string(m[2])
		found[name] = true
		if w, ok := want[name]; !ok {
			t.Errorf("docs reference unknown golden %q", name)
		} else if body != w {
			t.Errorf("docs block %q is stale; it should read:\n%s", name, w)
		}
	}
	for name := range want {
		if !found[name] {
			t.Errorf("docs are missing golden block %q:\n%s", name, want[name])
		}
	}
}

func hexDump(b []byte) string {
	var sb strings.Builder
	for i := 0; i < len(b); i += 16 {
		line := b[i:min(i+16, len(b))]
		for j, c := range line {
			if j > 0 {
				sb.WriteByte(' ')
			}
			sb.WriteString(hex.EncodeToString([]byte{c}))
		}
		sb.WriteByte('\n')
	}
	return sb.String()
}

func chainHashes(files map[string][]byte) string {
	var sb strings.Builder
	for gen := uint64(1); ; gen++ {
		b, ok := files[LogKey(goldenCG, gen)]
		if !ok {
			return sb.String()
		}
		c, _ := DecodeCommit(b)
		sb.WriteString(padGen(gen) + " " + string(c.Kind) + strings.Repeat(" ", 13-len(c.Kind)) + SumSHA256(b).String() + "\n")
	}
}
