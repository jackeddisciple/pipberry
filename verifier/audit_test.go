package verifier

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

const goldenDir = "../testdata/formats/snapshot"

func golden(t testing.TB) Files { return bucketIn(t, goldenDir, 15) }

func bucketIn(t testing.TB, dir string, least int) Files {
	t.Helper()
	f := Files{}
	root := os.DirFS(dir)
	err := fs.WalkDir(root, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		f[name], err = fs.ReadFile(root, name)
		return err
	})
	if err != nil || len(f) < least {
		t.Fatalf("%d golden objects, %v", len(f), err)
	}
	return f
}

func audited(t *testing.T, src Source, mode Mode) *Report {
	t.Helper()
	return Run(t.Context(), src, Options{Mode: mode, Parallel: 4})
}

func codes(r *Report) []Code {
	var out []Code
	for _, f := range r.Findings {
		if f.Severity != Info {
			out = append(out, f.Code)
		}
	}
	return slices.Compact(slices.Sorted(slices.Values(out)))
}

func TestTheGoldenBucketIsClean(t *testing.T) {
	dir, err := OpenDirectory(goldenDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dir.Close() }()
	for _, mode := range []Mode{Quick, Standard} {
		for name, src := range map[string]Source{"memory": golden(t), "directory": dir} {
			r := audited(t, src, mode)
			if len(r.Findings) != 0 || !r.Complete || r.Exit(true) != ExitOK || r.Cluster != "c-golden" {
				t.Errorf("%s %s: %+v", mode, name, r)
			}
			if mode == Standard && (r.Summary != Summary{Groups: 1, Records: 6, Checkpoints: 2, Topics: 1, Consumers: 1, Segments: 1}) {
				t.Errorf("%s: %+v", name, r.Summary)
			}
			if mode == Quick && (r.Summary.Records != 1 || r.Summary.Checkpoints != 1) {
				t.Errorf("%s: a quick look read %+v", name, r.Summary)
			}
		}
	}
}

func TestWhatIsWrongWithAGoldenBucket(t *testing.T) {
	commit := func(gen uint64) string { return wire.CommitName("orders.g0", gen) }
	const (
		hint, heartbeat = "cg/orders.g0/hint.json", "agents/agent-c.json"
		rev1, rev2      = "topics/orders/rev-0000000001.json", "topics/orders/rev-0000000002.json"
		off1, off2      = "groups/billing/orders/0/log/00000000000000000001.json", "groups/billing/orders/0/log/00000000000000000002.json"
	)
	ck6 := checkpointName("orders.g0", 6)
	edit := func(key, from, to string) func(Files) {
		return func(f Files) {
			if !bytes.Contains(f[key], []byte(from)) {
				panic(key + " has no " + from)
			}
			f[key] = bytes.Replace(f[key], []byte(from), []byte(to), 1)
		}
	}
	remove := func(key string) func(Files) { return func(f Files) { delete(f, key) } }
	for _, c := range []struct {
		name            string
		breaks          func(Files)
		standard, quick []Code
		exit            ExitCode
	}{
		{"no cluster", remove("cluster.json"), []Code{ClusterRecord}, []Code{ClusterRecord}, ExitErrors},
		{"cluster is junk", func(f Files) { f["cluster.json"] = []byte("x") }, []Code{ClusterRecord}, []Code{ClusterRecord}, ExitErrors},
		{"cluster from the future", edit("cluster.json", `"format":1`, `"format":3`), []Code{ClusterRecord}, []Code{ClusterRecord}, ExitIncomplete},
		{"cluster without the stride it needs", edit("cluster.json", `"format":1`, `"format":2`), []Code{ClusterRecord}, []Code{ClusterRecord}, ExitErrors},
		{"another cluster", edit("cluster.json", "c-golden", "c-other"), []Code{ObjectFormat}, []Code{ObjectFormat}, ExitErrors},
		{"no first revision", remove(rev1), []Code{TopicRevisions}, []Code{TopicRevisions}, ExitErrors},
		{"no topic", func(f Files) { delete(f, rev1); delete(f, rev2) }, []Code{TopicRevisions, ConsumerOffsets}, nil, ExitErrors},
		{"changed revision", edit(rev1, `"retention_ms":0`, `"retention_ms":1`), []Code{TopicRevisions}, []Code{TopicRevisions}, ExitErrors},
		{"no genesis", remove(commit(1)), []Code{ChainGap}, []Code{}, ExitErrors},
		{"too few checkpoints to prune", func(f Files) {
			f["cluster.json"] = bytes.Replace(f["cluster.json"], []byte(`"format":1`), []byte(`"format":2,"prune_stride":2`), 1)
			delete(f, commit(3))
		}, []Code{ChainGap}, []Code{}, ExitErrors},
		{"record missing", remove(commit(3)), []Code{ChainGap}, []Code{}, ExitErrors},
		{"record missing at a checkpoint", remove(commit(2)), []Code{ChainGap}, []Code{}, ExitErrors},
		{"head missing", remove(commit(6)), []Code{CheckpointState, HintAhead}, []Code{CheckpointState, HintAhead}, ExitErrors},
		{"whitespace", func(f Files) { f[commit(3)] = append(f[commit(3)], '\n') }, []Code{HashLink}, []Code{}, ExitErrors},
		{"head is junk", func(f Files) { f[commit(6)] = f[commit(6)][:50] }, []Code{ObjectFormat}, []Code{ObjectFormat}, ExitErrors},
		{"record from the future", edit(commit(6), `"format":1`, `"format":3`), []Code{ObjectFormat}, []Code{ObjectFormat}, ExitIncomplete},
		{"record in the wrong format", edit(commit(6), `"format":1`, `"format":2`), []Code{ObjectFormat}, []Code{ObjectFormat}, ExitErrors},
		{"checkpoint changed", edit(ck6, `"next":2`, `"next":3`), []Code{CheckpointState}, []Code{CheckpointState}, ExitErrors},
		{"checkpoint of another group", func(f Files) { f["cg/orders.g1/ckpt/99999999999999999993.json"] = f[ck6] }, []Code{CheckpointState}, []Code{ChainGap}, ExitErrors},
		{"hint ahead", edit(hint, `"head_at_least":6`, `"head_at_least":7`), []Code{HintAhead}, []Code{HintAhead}, ExitOK},
		{"hint is junk", func(f Files) { f[hint] = nil }, []Code{ObjectFormat}, []Code{ObjectFormat}, ExitOK},
		{"no hint", remove(hint), nil, nil, ExitOK},
		{"heartbeat is junk", func(f Files) { f[heartbeat] = []byte("{}") }, []Code{ObjectFormat}, nil, ExitOK},
		{"unknown keys", func(f Files) { f["notes.txt"], f["cg/orders.g0/log/1.json"], f["seg/x"], f["zzz"] = nil, nil, nil, nil }, []Code{UnknownKey}, nil, ExitOK},
		{"consumer chain without a start", remove(off1), []Code{ConsumerOffsets}, nil, ExitErrors},
		{"consumer record changed", edit(off1, `"offset":`, `"offset":1`), []Code{ConsumerOffsets}, nil, ExitErrors},
		{"consumer past the end", edit(off2, `"offset":2`, `"offset":3`), []Code{ConsumerOffsets}, nil, ExitErrors},
		{"segment missing", func(f Files) {
			for key := range f {
				if strings.HasPrefix(key, "seg/") {
					delete(f, key)
				}
			}
		}, []Code{DataMissing}, nil, ExitErrors},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := golden(t)
			c.breaks(f)
			r := audited(t, f, Standard)
			if !slices.Equal(codes(r), c.standard) || r.Exit(false) != c.exit {
				t.Errorf("standard exits %d with %+v", r.Exit(false), r.Findings)
			}
			if got := codes(audited(t, f, Quick)); c.quick != nil && !slices.Equal(got, c.quick) {
				t.Errorf("quick finds %v, want %v", got, c.quick)
			}
		})
	}
}

func TestStrictTurnsWarningsIntoAnExitCode(t *testing.T) {
	f := golden(t)
	f["notes.txt"] = nil
	r := audited(t, f, Standard)
	if r.Exit(false) != ExitOK || r.Exit(true) != ExitWarnings {
		t.Errorf("exits %d and %d", r.Exit(false), r.Exit(true))
	}
}

// growing hides some keys from listings, as if they were written after.
type growing struct {
	Files
	hidden map[string]bool
}

func (g growing) List(ctx context.Context, prefix, after string, visit func(Object) bool) error {
	seen := maps.Clone(g.Files)
	for key := range g.hidden {
		delete(seen, key)
	}
	return seen.List(ctx, prefix, after, visit)
}

func TestABucketMayGrowDuringTheAudit(t *testing.T) {
	seg := "seg/2025/12/11/00/agent-a-1-01KC5BA700ZW00000000000000.seg"
	for name, hidden := range map[string][]string{
		"head":              {wire.CommitName("orders.g0", 6)},
		"two records":       {wire.CommitName("orders.g0", 5), wire.CommitName("orders.g0", 6)},
		"every append":      {wire.CommitName("orders.g0", 2), wire.CommitName("orders.g0", 3), wire.CommitName("orders.g0", 4), wire.CommitName("orders.g0", 5), wire.CommitName("orders.g0", 6)},
		"segment":           {seg},
		"head and hint":     {wire.CommitName("orders.g0", 6), checkpointName("orders.g0", 6)},
		"consumer's newest": {"groups/billing/orders/0/log/00000000000000000002.json"},
	} {
		g := growing{golden(t), map[string]bool{}}
		for _, key := range hidden {
			g.hidden[key] = true
		}
		for _, mode := range []Mode{Quick, Standard} {
			if r := audited(t, g, mode); len(r.Findings) != 0 {
				t.Errorf("%s, %s: %+v", name, mode, r.Findings)
			}
		}
	}
}

type failing struct {
	Files
	key string
	err error
}

func (f failing) Get(ctx context.Context, key string, offset, size int64) ([]byte, error) {
	if key == f.key {
		return nil, f.err
	}
	return f.Files.Get(ctx, key, offset, size)
}

func TestAnAuditThatCannotFinishSaysSo(t *testing.T) {
	denied := errors.New("access denied")
	f := golden(t)
	for key := range f {
		if strings.HasPrefix(key, "seg/") {
			continue
		}
		r := audited(t, failing{f, key, denied}, Standard)
		if r.Complete || r.Exit(false) != ExitIncomplete || !strings.Contains(r.Reason, "access denied") {
			t.Errorf("%s: %+v", key, r)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if r := Run(ctx, f, Options{}); r.Exit(false) != ExitIncomplete {
		t.Errorf("a canceled audit: %+v", r)
	}
}

type counting struct {
	Files
	mu        sync.Mutex
	now, most int
	full      sync.Once
	gate      chan struct{}
}

func (c *counting) Get(ctx context.Context, key string, offset, size int64) ([]byte, error) {
	c.mu.Lock()
	c.now++
	c.most = max(c.most, c.now)
	if c.now == 3 {
		c.full.Do(func() { close(c.gate) })
	}
	c.mu.Unlock()
	if strings.Contains(key, "/log/") {
		<-c.gate
	}
	defer func() { c.mu.Lock(); c.now--; c.mu.Unlock() }()
	return c.Files.Get(ctx, key, offset, size)
}

func TestReadsInFlightAreBounded(t *testing.T) {
	c := &counting{Files: golden(t), gate: make(chan struct{})}
	r := Run(t.Context(), c, Options{Parallel: 3})
	if len(r.Findings) != 0 || c.most != 3 {
		t.Errorf("%d in flight, %+v", c.most, r)
	}
}

func TestADirectoryHoldsFilesOnly(t *testing.T) {
	dir := t.TempDir()
	if err := os.Symlink("/etc/hosts", dir+"/cluster.json"); err != nil {
		t.Skip(err)
	}
	if _, err := OpenDirectory(dir); err == nil {
		t.Error("a link out of the snapshot was followed")
	}
	if _, err := OpenDirectory(dir + "/nothing"); err == nil {
		t.Error("a missing directory opened")
	}
}
