package wire

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func stored(t testing.TB, key string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(snapshot, filepath.FromSlash(key)))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

const group = "orders.g0"

func TestEveryKindOfCommitDecodes(t *testing.T) {
	var got []*Commit
	for gen := uint64(1); gen <= 6; gen++ {
		raw := stored(t, CommitName(group, gen))
		c, err := DecodeCommit(raw)
		if err != nil {
			t.Fatalf("generation %d: %v", gen, err)
		}
		if c.CG != group || c.Cluster != "c-golden" || c.Gen != gen {
			t.Errorf("generation %d is %+v", gen, c)
		}
		if gen > 1 && (c.Prev == nil || c.Prev.Gen != gen-1 || c.Prev.SHA256 != Sum(stored(t, CommitName(group, gen-1)))) {
			t.Errorf("generation %d does not link back: %+v", gen, c.Prev)
		}
		got = append(got, c)
	}
	if g := got[0]; g.Kind != Genesis || g.Owner != "agent-a" || len(g.Partitions) != 1 || g.Partitions[0] != (Partition{"orders", 0}) || g.Prev != nil {
		t.Errorf("genesis: %+v", g)
	}
	if a := got[1]; a.Kind != Append || len(a.Entries) != 1 || a.Entries[0].First != 0 || a.Entries[0].Last != 1 || a.Writer != "agent-a" {
		t.Errorf("append: %+v", a)
	}
	b := got[1].Entries[0].Blocks[0]
	if b.Offset != 66 || b.Length != 84 || b.Records != 2 || b.Seq != 0 || b.Producer.String() != "0192f3a1-7c2e-7b44-9a1d-5f0c2b8e6d31" || ParseKey(b.Segment).Kind != SegmentKey {
		t.Errorf("block: %+v", b)
	}
	if !strings.HasPrefix(string(got[1].EntriesRaw), `[{"blocks":`) {
		t.Errorf("raw entries: %s", got[1].EntriesRaw)
	}
	if e := got[2]; e.Kind != EpochChange || e.From != 1 || e.Epoch != 2 || e.Owner == "" {
		t.Errorf("epoch change: %+v", e)
	}
	if tr := got[3]; tr.Kind != Trim || len(tr.Trims) != 1 || tr.Trims[0].LogStart != 1 {
		t.Errorf("trim: %+v", tr)
	}
	if s := got[4]; s.Kind != Seal {
		t.Errorf("seal: %+v", s)
	}
}

func TestOtherRecordsDecode(t *testing.T) {
	cl, err := DecodeCluster(stored(t, "cluster.json"))
	if err != nil || cl.Cluster != "c-golden" {
		t.Errorf("cluster: %+v %v", cl, err)
	}
	cl, err = DecodeCluster([]byte(`{"cluster":"c","created_ms":1,"format":2,"prune_stride":256}`))
	if err != nil || cl.PruneStride != 256 {
		t.Errorf("prunable cluster: %+v %v", cl, err)
	}
	h, err := DecodeHint(stored(t, "cg/orders.g0/hint.json"))
	if err != nil || h.Head != 6 || h.CG != group || h.Cluster != "c-golden" {
		t.Errorf("hint: %+v %v", h, err)
	}
	tp, err := DecodeTopic(stored(t, "topics/orders/rev-0000000002.json"))
	if err != nil || tp.Rev != 2 || tp.Prev == nil || tp.Prev.SHA256 != Sum(stored(t, "topics/orders/rev-0000000001.json")) || tp.Window != 5 || tp.ExpiryMs != 604800000 || tp.CGSize != 1 {
		t.Errorf("topic: %+v %v", tp, err)
	}
	o, err := DecodeOffset(stored(t, "groups/billing/orders/0/log/00000000000000000002.json"))
	if err != nil || o.Gen != 2 || o.Offset != 2 || o.Group != "billing" || o.Prev == nil || o.Prev.SHA256 != Sum(stored(t, "groups/billing/orders/0/log/00000000000000000001.json")) {
		t.Errorf("offset: %+v %v", o, err)
	}
	for _, gen := range []uint64{2, 6} {
		c, err := DecodeCheckpoint(stored(t, Key{Kind: CheckpointKey, CG: group, Gen: gen}.String()))
		if err != nil {
			t.Fatalf("checkpoint %d: %v", gen, err)
		}
		if !c.DigestOK || c.Gen != gen || c.SHA256 != Sum(stored(t, CommitName(group, gen))) || len(c.Partitions) != 1 || c.Partitions[0].Producers[0].Recent[0] != (Batch{0, 0, 1}) {
			t.Errorf("checkpoint %d: %+v", gen, c)
		}
		if gen == 6 && (c.From != 2 || c.Prev == nil || c.Prev.SHA256 != Sum(stored(t, Key{Kind: CheckpointKey, CG: group, Gen: 2}.String()))) {
			t.Errorf("checkpoint 6 does not link to 2: %+v", c.Prev)
		}
	}
}

func TestCheckpointsOfBothFormatsDecode(t *testing.T) {
	old, err := os.ReadFile("../../../testdata/formats/old/checkpoint-1.json")
	if err != nil {
		t.Fatal(err)
	}
	c, err := DecodeCheckpoint(old)
	if err != nil || !c.DigestOK || c.Timed || c.Commits[0].CreatedMs != 0 {
		t.Errorf("format 1: %+v %v", c, err)
	}
	c, err = DecodeCheckpoint(stored(t, Key{Kind: CheckpointKey, CG: group, Gen: 2}.String()))
	if err != nil || !c.DigestOK || !c.Timed || c.Commits[0].CreatedMs != c.CreatedMs {
		t.Errorf("format 2: %+v %v", c, err)
	}
	mixed := strings.Replace(string(old), `"format":1`, `"format":2`, 1)
	if _, err := DecodeCheckpoint([]byte(mixed)); err == nil {
		t.Error("a format 2 manifest without times decodes")
	}
}

func inlined(t testing.TB, key string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("../../../testdata/formats/inline", filepath.FromSlash(key)))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestInlineBlocksDecode(t *testing.T) {
	c, err := DecodeCommit(inlined(t, CommitName("clicks.g0", 2)))
	if err != nil || len(c.Entries) != 2 {
		t.Fatalf("%+v %v", c, err)
	}
	for i, records := range []uint32{2, 1} {
		b := c.Entries[i].Blocks[0]
		if !b.Inline() || int(b.Length) != len(b.Data) || Sum(b.Data) != b.SHA256 || b.Records != records {
			t.Errorf("entry %d: %+v", i, b)
		}
		if block, err := DecodeBlock(b.Data); err != nil || block.Partition != c.Entries[i].Partition || block.Records != records {
			t.Errorf("entry %d holds %+v %v", i, block, err)
		}
	}
	ck, err := DecodeCheckpoint(inlined(t, Key{Kind: CheckpointKey, CG: "clicks.g0", Gen: 3}.String()))
	if err != nil || !ck.DigestOK || !ck.Timed || len(ck.Commits) != 2 {
		t.Fatalf("%+v %v", ck, err)
	}
	if !bytes.Equal(ck.Commits[0].EntriesRaw, c.EntriesRaw) {
		t.Errorf("the manifest says %s, the record %s", ck.Commits[0].EntriesRaw, c.EntriesRaw)
	}
	named, err := DecodeEntries(ck.Commits[0].EntriesRaw)
	if err != nil {
		t.Fatal(err)
	}
	for i, e := range named {
		if want := c.Entries[i].Blocks[0]; !e.Blocks[0].Inline() || e.Blocks[0].Data != nil || e.Blocks[0].Length != want.Length || e.Blocks[0].SHA256 != want.SHA256 {
			t.Errorf("entry %d is named as %+v", i, e.Blocks[0])
		}
	}
}

func TestDamagedInlineBlocksAreRejected(t *testing.T) {
	held, plain := string(inlined(t, CommitName("clicks.g0", 2))), string(inlined(t, CommitName("clicks.g0", 3)))
	ckpt := string(inlined(t, Key{Kind: CheckpointKey, CG: "clicks.g0", Gen: 3}.String()))
	segment := `"range":[66,74],"records":1,"segment":"seg/2025/12/11/00/agent-a-1-01KC5BA9XRZR00000000000000.seg"`
	commit := func(b []byte) error { _, err := DecodeCommit(b); return err }
	manifest := func(b []byte) error { _, err := DecodeCheckpoint(b); return err }
	for _, c := range []struct {
		name, in, from, to, want string
		decode                   func([]byte) error
	}{
		{"no base64", held, `AAAATg`, `AAAA*g`, "base64", commit},
		{"loose bits at the end", held, `AG1hFnQ=`, `AG1hFnR=`, "base64", commit},
		{"no padding", held, `AG1hFnQ=`, `AG1hFnQ`, "base64", commit},
		{"a line break", held, `AAAATg`, `AAAA\nTg`, "base64", commit},
		{"nothing in it", held, held[strings.Index(held, `"data":"`) : strings.Index(held, `","producer"`)+1], `"data":""`, "base64", commit},
		{"a length and no bytes", held, held[strings.Index(held, `"data":"`) : strings.Index(held, `","producer"`)+1], `"inline":78`, "data is missing", commit},
		{"in a segment too", held, `"records":2,`, strings.Replace(segment, `"records":1`, `"records":2`, 1) + ",", "unknown field", commit},
		{"too much", held, held[strings.Index(held, `"data":"`) : strings.Index(held, `","producer"`)+1], `"data":"` + strings.Repeat("AAAA", 64<<10/3+1) + `"`, "bytes of blocks", commit},
		{"format 1", held, `"format":2`, `"format":1`, "range is missing", commit},
		{"format 2 without inline blocks", plain, `"format":1`, `"format":2`, "data is missing", commit},
		{"another kind in format 2", string(inlined(t, CommitName("clicks.g0", 1))), `"format":1`, `"format":2`, "genesis in format 2", commit},
		{"format 3", held, `"format":2`, `"format":3`, "format 3", commit},
		{"a manifest with the bytes", ckpt, `"inline":78`, `"data":"AAAA"`, "inline is missing", manifest},
		{"a manifest with no length", ckpt, `"inline":78`, `"inline":0`, "inline", manifest},
		{"a manifest with too much", ckpt, `"inline":78`, `"inline":65537`, "inline", manifest},
		{"a manifest of format 2", ckpt, `"format":3`, `"format":2`, "inline blocks in format 2", manifest},
		{"a manifest of format 3 for nothing", string(stored(t, Key{Kind: CheckpointKey, CG: group, Gen: 2}.String())), `"format":2`, `"format":3`, "no inline blocks", manifest},
		{"a manifest of format 4", ckpt, `"format":3`, `"format":4`, "format 4", manifest},
	} {
		bad := strings.Replace(c.in, c.from, c.to, 1)
		if bad == c.in {
			t.Errorf("%s: nothing to change in %s", c.name, c.in)
			continue
		}
		if err := c.decode([]byte(bad)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want it to mention %q", c.name, err, c.want)
		}
	}
}

// The spec's own examples are the other source these decoders are held to.
func TestTheVectorsInTheDocDecode(t *testing.T) {
	doc, err := os.ReadFile("../../../docs/formats.md")
	if err != nil {
		t.Fatal(err)
	}
	for name, decode := range map[string]func([]byte) error{
		"cluster":       func(b []byte) error { _, err := DecodeCluster(b); return err },
		"hint":          func(b []byte) error { _, err := DecodeHint(b); return err },
		"checkpoint":    func(b []byte) error { _, err := DecodeCheckpoint(b); return err },
		"offset":        func(b []byte) error { _, err := DecodeOffset(b); return err },
		"topic-rev":     func(b []byte) error { _, err := DecodeTopic(b); return err },
		"commit-append": func(b []byte) error { _, err := DecodeCommit(b); return err },
	} {
		_, rest, ok := strings.Cut(string(doc), "<!-- golden:"+name+" -->\n```json\n")
		body, _, _ := strings.Cut(rest, "\n```")
		if !ok {
			t.Errorf("no vector %s", name)
		} else if err := decode([]byte(body)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestDamagedRecordsAreRejected(t *testing.T) {
	appendRec, genesis := string(stored(t, CommitName(group, 2))), string(stored(t, CommitName(group, 1)))
	change, seal, trim := string(stored(t, CommitName(group, 3))), string(stored(t, CommitName(group, 5))), string(stored(t, CommitName(group, 4)))
	topic := string(stored(t, "topics/orders/rev-0000000001.json"))
	ckpt := string(stored(t, Key{Kind: CheckpointKey, CG: group, Gen: 6}.String()))
	commit := func(b []byte) error { _, err := DecodeCommit(b); return err }
	decodeTopic := func(b []byte) error { _, err := DecodeTopic(b); return err }
	decodeCkpt := func(b []byte) error { _, err := DecodeCheckpoint(b); return err }
	for _, c := range []struct {
		name, in, from, to, want string
		decode                   func([]byte) error
	}{
		{"unknown field", appendRec, `"gen":2`, `"gen":2,"extra":1`, "canonical", commit},
		{"unknown field in order", appendRec, `"epoch":1,`, `"epoch":1,"epoci":1,`, "unknown field", commit},
		{"missing field", appendRec, `"epoch":1,`, ``, "epoch is missing", commit},
		{"wrong type", appendRec, `"gen":2`, `"gen":"2"`, "gen is a string", commit},
		{"negative", appendRec, `"epoch":1`, `"epoch":-1`, "epoch is negative", commit},
		{"zero epoch", appendRec, `"epoch":1`, `"epoch":0`, "epoch", commit},
		{"negative time", appendRec, `"created_ms":1`, `"created_ms":-1`, "created_ms", commit},
		{"bad id", appendRec, `"cg":"orders.g0"`, `"cg":"orders g0"`, "cg", commit},
		{"bad ulid", appendRec, `"attempt":"01`, `"attempt":"91`, "attempt", commit},
		{"bad uuid", appendRec, `"id":"0192f3a1-7`, `"id":"0192F3A1-7`, "id", commit},
		{"bad hash", appendRec, `"sha256":"c`, `"sha256":"C`, "sha256", commit},
		{"short range", appendRec, `[66,84]`, `[66]`, "range", commit},
		{"empty range", appendRec, `[66,84]`, `[66,0]`, "range", commit},
		{"range length", appendRec, `[66,84]`, `[66,4294967296]`, "range", commit},
		{"segment key", appendRec, `agent-a-1-01`, `agent-a-01`, "segment", commit},
		{"unknown kind", appendRec, `"kind":"append"`, `"kind":"attach"`, "kind", commit},
		{"another kind's body", appendRec, `"kind":"append"`, `"kind":"trim"`, "body", commit},
		{"no entries", trim, `"trims":[{"log_start":1,"partition":0,"topic":"orders"}]`, `"trims":[]`, "trims", commit},
		{"no partitions", genesis, `[{"partition":0,"topic":"orders"}]`, `[]`, "partitions", commit},
		{"unknown reason", change, `"reason":"`, `"reason":"x`, "reason", commit},
		{"empty successor", seal, `"seal":{`, `"seal":{"successo":"",`, "unknown field", commit},
		{"newer format", appendRec, `"format":1`, `"format":3`, "format 3", commit},
		{"no partition count", topic, `"partitions":1`, `"partitions":0`, "partitions", decodeTopic},
		{"no window", topic, `"window":5`, `"window":0`, "window", decodeTopic},
		{"no group size", topic, `"cg_size":1`, `"cg_size":0`, "cg_size", decodeTopic},
		{"successor of an open group", ckpt, `"sealed":false,"sha256":"991da32543a6df97b6b83c8467f61e039fde261614a10d0e1597bca9b43c0a63"`, `"sealed":false,"sha256":"991da32543a6df97b6b83c8467f61e039fde261614a10d0e1597bca9b43c0a63","successor":"agent-a"`, "successor", decodeCkpt},
	} {
		bad := strings.Replace(c.in, c.from, c.to, 1)
		if bad == c.in {
			t.Errorf("%s: nothing to change in %s", c.name, c.in)
			continue
		}
		err := c.decode([]byte(bad))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want it to mention %q", c.name, err, c.want)
		}
		if errors.Is(err, ErrVersion) != (c.name == "newer format") {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func TestACheckpointKnowsItsDigest(t *testing.T) {
	raw := string(stored(t, Key{Kind: CheckpointKey, CG: group, Gen: 6}.String()))
	c, err := DecodeCheckpoint([]byte(strings.Replace(raw, `"next":2`, `"next":3`, 1)))
	if err != nil || c.DigestOK {
		t.Errorf("a changed checkpoint passes its digest: %+v %v", c, err)
	}
}

func FuzzDecodeCommit(f *testing.F) {
	for gen := uint64(1); gen <= 6; gen++ {
		f.Add(stored(f, CommitName(group, gen)))
	}
	f.Add(inlined(f, CommitName("clicks.g0", 2)))
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := DecodeCommit(b)
		if (c == nil) == (err == nil) {
			t.Fatalf("%v and %v", c, err)
		}
		if err != nil || c.Kind != Append {
			return
		}
		named, err := DecodeEntries(c.EntriesRaw)
		if err != nil {
			t.Fatalf("a manifest cannot repeat %s: %v", c.EntriesRaw, err)
		}
		for _, e := range c.Entries {
			for i := range e.Blocks {
				e.Blocks[i].Data = nil
			}
		}
		if !reflect.DeepEqual(named, c.Entries) {
			t.Fatalf("a manifest repeats %+v as %+v", c.Entries, named)
		}
	})
}

func FuzzDecodeCheckpoint(f *testing.F) {
	f.Add(stored(f, Key{Kind: CheckpointKey, CG: group, Gen: 2}.String()))
	f.Add(stored(f, Key{Kind: CheckpointKey, CG: group, Gen: 6}.String()))
	f.Add(inlined(f, Key{Kind: CheckpointKey, CG: "clicks.g0", Gen: 3}.String()))
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := DecodeCheckpoint(b)
		if (c == nil) == (err == nil) {
			t.Fatalf("%v and %v", c, err)
		}
	})
}

func TestHeartbeatsDecode(t *testing.T) {
	raw := string(stored(t, "agents/agent-c.json"))
	h, err := DecodeHeartbeat([]byte(raw))
	if err != nil || h.Agent != "agent-c" || h.Cluster != "c-golden" {
		t.Fatalf("%+v %v", h, err)
	}
	for name, c := range map[string][2]string{
		"endpoint with a path": {`:9090"`, `:9090/x"`},
		"endpoint scheme":      {`"http://`, `"ftp://`},
		"no sequence":          {`"seq":41`, `"seq":0`},
		"owned and free":       {`["orders.g1"]`, `["orders.g0"]`},
		"free out of order":    {`["orders.g1"]`, `["orders.g2","orders.g1"]`},
		"free twice":           {`["orders.g1"]`, `["orders.g1","orders.g1"]`},
		"leaving is false":     {`"incarnation":"01KC5BABW8SG00000000000000"`, `"incarnation":"01KC5BABW8SG00000000000000","leaving":false`},
	} {
		bad := strings.Replace(raw, c[0], c[1], 1)
		if bad == raw {
			t.Errorf("%s: nothing to change in %s", name, raw)
		} else if _, err := DecodeHeartbeat([]byte(bad)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
