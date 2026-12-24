package wire

import (
	"bytes"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

const maxPruneStride = 1 << 20

type Cluster struct {
	Cluster string
	// PruneStride is 0 unless records of its chains may be deleted, except
	// every one whose generation it divides.
	PruneStride uint64
}

var clusterSchema = schema{required: []string{"cluster", "created_ms", "format"}, optional: []string{"prune_stride"}}

func DecodeCluster(b []byte) (*Cluster, error) {
	d, f, version, err := openVersions(b, "cluster", clusterSchema, 2)
	if err != nil {
		return nil, err
	}
	c := &Cluster{Cluster: f.id("cluster")}
	f.millis("created_ms")
	if _, ok := f.get("prune_stride"); ok != (version > 1) {
		d.fail("format %d with prune_stride: %v", version, ok)
	} else if ok {
		c.PruneStride = f.uint("prune_stride", 2, maxPruneStride)
	}
	return done(d, c)
}

func done[T any](d *doc, v *T) (*T, error) {
	if d.err != nil {
		return nil, d.err
	}
	return v, nil
}

// Link names the record before by its generation and the hash of its bytes.
type Link struct {
	Gen    uint64
	SHA256 Hash
}

var (
	linkSchema    = schema{required: []string{"gen", "sha256"}}
	revLinkSchema = schema{required: []string{"rev", "sha256"}}
)

func (f fields) link(s schema) *Link {
	if !f.has("prev") {
		return nil
	}
	p := f.object("prev", s)
	return &Link{Gen: p.gen(s.required[0]), SHA256: p.hash("sha256")}
}

type Partition struct {
	Topic string
	Index uint32
}

func (f fields) partition() Partition {
	return Partition{Topic: f.text("topic", validTopic), Index: uint32(f.uint("partition", 0, math.MaxUint32))}
}

type Kind string

const (
	Genesis     Kind = "genesis"
	Append      Kind = "append"
	EpochChange Kind = "epoch_change"
	Seal        Kind = "seal"
	Trim        Kind = "trim"
)

// bodies names the field that holds each kind's body.
var bodies = map[Kind]string{Genesis: "genesis", Append: "entries", EpochChange: "change", Seal: "seal", Trim: "trims"}

// Commit is one record of a chain. Rules that need the rest of the chain,
// or that have a check of their own, are not applied here.
type Commit struct {
	Cluster, CG string
	Gen         uint64
	Kind        Kind
	Epoch       uint64
	Writer      string
	Prev        *Link
	CreatedMs   int64

	// Owner is who a genesis or an epoch change puts in charge.
	Owner      string
	Partitions []Partition // genesis
	Entries    []Entry     // append
	// EntriesRaw is the entries as a manifest repeats them.
	EntriesRaw []byte
	From       uint64 // epoch change
	Successor  string // seal
	Trims      []TrimTo
}

type Entry struct {
	Partition
	First, Last uint64
	Blocks      []BlockRef
}

// BlockRef is a producer batch inside a segment or, if that is empty, inside
// the commit record itself. Data is then its bytes, which a manifest leaves
// out.
type BlockRef struct {
	Segment  string
	Offset   uint64
	Length   uint32
	Data     []byte
	SHA256   Hash
	Records  uint32
	Producer UUID
	Seq      uint64
}

func (b *BlockRef) Inline() bool { return b.Segment == "" }

type TrimTo struct {
	Partition
	LogStart uint64
}

var (
	commitSchema    = schema{required: []string{"cg", "cluster", "created_ms", "epoch", "format", "gen", "kind", "writer"}, optional: []string{"change", "entries", "genesis", "prev", "seal", "trims"}}
	writerSchema    = schema{required: []string{"agent", "attempt"}}
	genesisSchema   = schema{required: []string{"owner", "partitions"}}
	partitionSchema = schema{required: []string{"partition", "topic"}}
	entrySchema     = schema{required: []string{"blocks", "offsets", "partition", "topic"}}
	offsetsSchema   = schema{required: []string{"first", "last"}}
	blockSchema     = schema{required: []string{"producer", "range", "records", "segment", "sha256"}}
	heldSchema      = schema{required: []string{"data", "producer", "records", "sha256"}}
	namedSchema     = schema{required: []string{"inline", "producer", "records", "sha256"}}
	producerSchema  = schema{required: []string{"id", "seq"}}
	changeSchema    = schema{required: []string{"from", "owner", "reason"}}
	sealSchema      = schema{optional: []string{"successor"}}
	trimSchema      = schema{required: []string{"log_start", "partition", "topic"}}
)

// A commit of format 2 is an append that holds its blocks, and nothing else
// is written that way.
func DecodeCommit(b []byte) (*Commit, error) {
	d, f, version, err := openVersions(b, "commit", commitSchema, 2)
	if err != nil {
		return nil, err
	}
	c := &Commit{Cluster: f.id("cluster"), CG: f.id("cg"), Gen: f.gen("gen"), Epoch: f.gen("epoch"), CreatedMs: f.millis("created_ms"), Prev: f.link(linkSchema)}
	w := f.object("writer", writerSchema)
	c.Writer = w.id("agent")
	w.text("attempt", validULID)
	c.Kind = Kind(f.text("kind", func(s string) bool { return bodies[Kind(s)] != "" }))
	for kind, body := range bodies {
		if f.has(body) != (kind == c.Kind) {
			d.fail("a record of kind %s must have its own body and no other", c.Kind)
		}
	}
	blocks := blockSchema
	if version > 1 {
		if blocks = heldSchema; c.Kind != Append {
			d.fail("a record of kind %s in format %d", c.Kind, version)
		}
	}
	if d.err != nil {
		return nil, d.err
	}
	switch c.Kind {
	case Genesis:
		g := f.object("genesis", genesisSchema)
		c.Owner = g.id("owner")
		g.each("partitions", partitionSchema, func(f fields) { c.Partitions = append(c.Partitions, f.partition()) })
	case Append:
		c.Entries, c.EntriesRaw = f.entries(blocks)
		if version > 1 {
			c.EntriesRaw = named(c.EntriesRaw, c.Entries)
		}
	case EpochChange:
		ch := f.object("change", changeSchema)
		c.From, c.Owner = ch.gen("from"), ch.id("owner")
		ch.text("reason", func(s string) bool { return s == "takeover" || s == "handoff" || s == "bootstrap" })
	case Seal:
		c.Successor = f.object("seal", sealSchema).optionalID("successor")
	case Trim:
		f.each("trims", trimSchema, func(f fields) {
			c.Trims = append(c.Trims, TrimTo{Partition: f.partition(), LogStart: f.offset("log_start")})
		})
	}
	return done(d, c)
}

// maxHeld is how many bytes of blocks one record may hold.
const maxHeld = 64 << 10

func (f fields) entries(blocks schema) ([]Entry, []byte) {
	var out []Entry
	held := uint64(0)
	f.each("entries", entrySchema, func(f fields) {
		o := f.object("offsets", offsetsSchema)
		e := Entry{Partition: f.partition(), First: o.offset("first"), Last: o.offset("last")}
		f.each("blocks", blocks, func(f fields) {
			b := f.block()
			if b.Inline() {
				held += uint64(b.Length)
			}
			e.Blocks = append(e.Blocks, b)
		})
		out = append(out, e)
	})
	if held > maxHeld {
		f.d.fail("%s: %d bytes of blocks in one record", f.at("entries"), held)
	}
	raw, _ := f.get("entries")
	return out, raw.raw
}

// named is raw with the length of each block in place of its bytes.
func named(raw []byte, entries []Entry) []byte {
	var out []byte
	for _, e := range entries {
		for _, b := range e.Blocks {
			before, rest, _ := bytes.Cut(raw, []byte(`"data":"`))
			_, after, _ := bytes.Cut(rest, []byte(`"`))
			out = strconv.AppendUint(append(append(out, before...), `"inline":`...), uint64(b.Length), 10)
			raw = after
		}
	}
	return append(out, raw...)
}

// manifestEntries reads entries as a manifest repeats them. The blocks of one
// record are all in segments or all in the record.
func (f fields) manifestEntries() ([]Entry, []byte) {
	blocks := blockSchema
	if raw, _ := f.get("entries"); bytes.Contains(raw.raw, []byte(`"inline":`)) {
		blocks = namedSchema
	}
	return f.entries(blocks)
}

// DecodeEntries parses the entries of a commit as a manifest repeats them.
func DecodeEntries(raw []byte) ([]Entry, error) {
	d, f, _, err := openVersions(slices.Concat([]byte(`{"entries":`), raw, []byte("}")), "manifest entries", schema{required: []string{"entries"}}, 1)
	if err != nil {
		return nil, err
	}
	entries, _ := f.manifestEntries()
	if d.err != nil {
		return nil, d.err
	}
	return entries, nil
}

func (f fields) block() BlockRef {
	p := f.object("producer", producerSchema)
	b := BlockRef{SHA256: f.hash("sha256"), Records: uint32(f.uint("records", 1, math.MaxUint32)), Producer: p.uuid("id"), Seq: p.offset("seq")}
	switch {
	case f.has("data"):
		b.Data = f.base64("data")
		b.Length = uint32(len(b.Data))
		return b
	case f.has("inline"):
		b.Length = uint32(f.uint("inline", 1, maxHeld))
		return b
	}
	b.Segment = f.text("segment", func(s string) bool { return ParseKey(s).Kind == SegmentKey })
	r, _ := f.want("range", list)
	if len(r.items) != 2 || r.items[0].kind != integer || r.items[1].kind != integer || r.items[0].neg || r.items[1].neg || r.items[1].num == 0 || r.items[1].num > math.MaxUint32 || r.items[0].num > math.MaxInt64 {
		f.d.fail("%s is not an offset and a length", f.at("range"))
		return b
	}
	b.Offset, b.Length = r.items[0].num, uint32(r.items[1].num)
	return b
}

// Checkpoint is a group's state right after record Gen.
type Checkpoint struct {
	Cluster, CG string
	Gen         uint64
	SHA256      Hash
	CreatedMs   int64
	Epoch       uint64
	Owner       string
	Sealed      bool
	Successor   string
	Partitions  []CheckpointPartition
	// From and Commits are the manifest: every append in (From, Gen].
	From    uint64
	Commits []ManifestCommit
	// Timed is whether the manifest says when its commits were made, as it
	// does from format 2.
	Timed bool
	Prev  *Link
	// DigestOK is whether the checkpoint matches its own digest.
	DigestOK bool
}

type CheckpointPartition struct {
	Partition
	Next, LogStart uint64
	Producers      []ProducerState
}

type ProducerState struct {
	ID          UUID
	LastSeq     uint64
	LastWriteMs int64
	Recent      []Batch
}

// Batch is a committed batch and the offsets it was given.
type Batch struct{ Seq, First, Last uint64 }

type ManifestCommit struct {
	Gen        uint64
	CreatedMs  int64
	EntriesRaw []byte
}

var (
	checkpointSchema = schema{required: []string{"cg", "cluster", "created_ms", "digest", "epoch", "format", "gen", "manifest", "owner", "partitions", "sealed", "sha256"}, optional: []string{"prev", "successor"}}
	statePartSchema  = schema{required: []string{"log_start", "next", "partition", "topic"}, optional: []string{"producers"}}
	stateProdSchema  = schema{required: []string{"id", "last_seq", "last_write_ms", "recent"}}
	batchSchema      = schema{required: []string{"first", "last", "seq"}}
	manifestSchema   = schema{required: []string{"from"}, optional: []string{"commits"}}
	manifestCommit1  = schema{required: []string{"entries", "gen"}}
	manifestCommit2  = schema{required: []string{"created_ms", "entries", "gen"}}
)

func DecodeCheckpoint(b []byte) (*Checkpoint, error) {
	d, f, version, err := openVersions(b, "checkpoint", checkpointSchema, 3)
	if err != nil {
		return nil, err
	}
	c := &Checkpoint{
		Timed:   version > 1,
		Cluster: f.id("cluster"), CG: f.id("cg"), Gen: f.gen("gen"), SHA256: f.hash("sha256"), CreatedMs: f.millis("created_ms"),
		Epoch: f.gen("epoch"), Owner: f.id("owner"), Sealed: f.flag("sealed"), Successor: f.optionalID("successor"), Prev: f.link(linkSchema),
	}
	if c.Successor != "" && !c.Sealed {
		d.fail("successor is set and the group is not sealed")
	}
	f.each("partitions", statePartSchema, func(f fields) {
		p := CheckpointPartition{Partition: f.partition(), Next: f.offset("next"), LogStart: f.offset("log_start")}
		if f.has("producers") {
			f.each("producers", stateProdSchema, func(f fields) {
				s := ProducerState{ID: f.uuid("id"), LastSeq: f.offset("last_seq"), LastWriteMs: f.millis("last_write_ms")}
				f.each("recent", batchSchema, func(f fields) {
					s.Recent = append(s.Recent, Batch{Seq: f.offset("seq"), First: f.offset("first"), Last: f.offset("last")})
				})
				p.Producers = append(p.Producers, s)
			})
		}
		c.Partitions = append(c.Partitions, p)
	})
	m, inline := f.object("manifest", manifestSchema), false
	c.From = m.offset("from")
	if m.has("commits") {
		s := manifestCommit1
		if c.Timed {
			s = manifestCommit2
		}
		m.each("commits", s, func(f fields) {
			entries, raw := f.manifestEntries()
			inline = inline || len(entries) > 0 && len(entries[0].Blocks) > 0 && entries[0].Blocks[0].Inline()
			mc := ManifestCommit{Gen: f.gen("gen"), EntriesRaw: raw}
			if c.Timed {
				mc.CreatedMs = f.millis("created_ms")
			}
			c.Commits = append(c.Commits, mc)
		})
	}
	switch {
	case inline && version < 3:
		d.fail("manifest: inline blocks in format %d", version)
	case !inline && version > 2:
		d.fail("manifest: no inline blocks in format %d", version)
	}
	digest := f.hash("digest")
	if d.err != nil {
		return nil, d.err
	}
	// The digest covers the same bytes with itself zeroed.
	zeroed := strings.Replace(string(b), `"digest":"`+digest.String()+`"`, `"digest":"`+Hash{}.String()+`"`, 1)
	c.DigestOK = Sum([]byte(zeroed)) == digest
	return c, nil
}

type Hint struct {
	Cluster, CG string
	Head        uint64
}

var hintSchema = schema{required: []string{"cg", "cluster", "epoch", "format", "head_at_least", "latest_ckpt", "owner", "updated_ms"}}

func DecodeHint(b []byte) (*Hint, error) {
	d, f, err := openStored(b, "hint", hintSchema)
	if err != nil {
		return nil, err
	}
	h := &Hint{Cluster: f.id("cluster"), CG: f.id("cg"), Head: f.gen("head_at_least")}
	f.gen("epoch")
	f.id("owner")
	f.millis("updated_ms")
	if ck := f.offset("latest_ckpt"); ck > h.Head {
		d.fail("latest_ckpt %d is past head_at_least %d", ck, h.Head)
	}
	return done(d, h)
}

// Topic is one revision of a topic's configuration.
type Topic struct {
	Cluster, Topic string
	TopicID        string
	Rev            uint64
	Prev           *Link
	Partitions     uint32
	CGSize         uint32
	// Window and ExpiryMs decide which producer sequences are valid.
	Window   uint32
	ExpiryMs int64
}

var (
	topicSchema = schema{required: []string{"agent", "cg_size", "cluster", "created_ms", "format", "max_record_bytes", "partitions", "producers", "retention_bytes", "retention_ms", "rev", "topic", "topic_id"}, optional: []string{"prev"}}
	rulesSchema = schema{required: []string{"expiry_ms", "window"}}
)

const (
	maxPartitions  = 1 << 16
	maxRecordBytes = 8 << 20
)

func DecodeTopic(b []byte) (*Topic, error) {
	d, f, err := openStored(b, "topic", topicSchema)
	if err != nil {
		return nil, err
	}
	r := f.object("producers", rulesSchema)
	t := &Topic{
		Cluster: f.id("cluster"), Topic: f.text("topic", validTopic), TopicID: f.text("topic_id", validULID), Rev: f.gen("rev"), Prev: f.link(revLinkSchema),
		Partitions: uint32(f.uint("partitions", 1, maxPartitions)), CGSize: uint32(f.uint("cg_size", 1, math.MaxUint32)),
		Window: uint32(r.uint("window", 1, math.MaxUint32)), ExpiryMs: int64(r.uint("expiry_ms", 1, math.MaxInt64)),
	}
	f.id("agent")
	f.millis("created_ms")
	f.millis("retention_ms")
	f.millis("retention_bytes")
	f.uint("max_record_bytes", 1, maxRecordBytes)
	return done(d, t)
}

// Offset is one generation of a consumer group's position in a partition.
type Offset struct {
	Cluster, Group string
	Partition      Partition
	Gen            uint64
	Prev           *Link
	Offset         uint64
}

var offsetSchema = schema{required: []string{"agent", "cluster", "created_ms", "format", "gen", "group", "member", "offset", "partition", "topic"}, optional: []string{"metadata", "prev"}}

const maxMetadata = 4096

func DecodeOffset(b []byte) (*Offset, error) {
	d, f, err := openStored(b, "offset", offsetSchema)
	if err != nil {
		return nil, err
	}
	o := &Offset{Cluster: f.id("cluster"), Group: f.id("group"), Partition: f.partition(), Gen: f.gen("gen"), Prev: f.link(linkSchema), Offset: f.offset("offset")}
	f.id("member")
	f.id("agent")
	f.millis("created_ms")
	if f.has("metadata") {
		f.text("metadata", func(s string) bool { return s != "" && len(s) <= maxMetadata })
	}
	return done(d, o)
}

type Heartbeat struct {
	Cluster, Agent string
}

var (
	heartbeatSchema = schema{required: []string{"agent", "cluster", "format", "incarnation", "seq"}, optional: []string{"endpoint", "free_groups", "leaving", "owned_groups"}}
	ownedSchema     = schema{required: []string{"cg", "epoch"}}
)

func DecodeHeartbeat(b []byte) (*Heartbeat, error) {
	d, f, err := openStored(b, "heartbeat", heartbeatSchema)
	if err != nil {
		return nil, err
	}
	h := &Heartbeat{Cluster: f.id("cluster"), Agent: f.id("agent")}
	f.text("incarnation", validULID)
	f.gen("seq")
	if f.has("endpoint") {
		f.text("endpoint", validEndpoint)
	}
	if f.has("leaving") && !f.flag("leaving") {
		d.fail("leaving is false, which is written by leaving it out")
	}
	var owned, free []string
	if f.has("owned_groups") {
		f.each("owned_groups", ownedSchema, func(f fields) {
			owned = append(owned, f.id("cg"))
			f.gen("epoch")
		})
	}
	if v, ok := f.get("free_groups"); ok {
		if v.kind != list || len(v.items) == 0 {
			d.fail("free_groups is not a list of groups")
		}
		for _, item := range v.items {
			if item.kind != text || !validID(item.str) || slices.Contains(owned, item.str) {
				d.fail("free_groups holds %s", item.raw)
			}
			free = append(free, item.str)
		}
	}
	if !increasing(owned) || !increasing(free) {
		d.fail("groups are repeated or out of order")
	}
	return done(d, h)
}

func increasing(s []string) bool {
	for i := 1; i < len(s); i++ {
		if s[i-1] >= s[i] {
			return false
		}
	}
	return true
}

func validEndpoint(s string) bool {
	u, err := url.Parse(s)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && s == u.Scheme+"://"+u.Host
}
