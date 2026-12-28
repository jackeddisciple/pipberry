package evidence

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/core/packer"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/server"
)

const sums = "docs/spec.sum"

var versionRE = regexp.MustCompile(`^# [^\n]+\n\nVersion (\d+\.\d+)\. `)

// A page of the specification does not change under the version it had.
func TestSpecChangesRaiseItsVersion(t *testing.T) {
	pages, err := filepath.Glob(filepath.Join(root, "docs/protocols/*.md"))
	if err != nil || len(pages) == 0 {
		t.Fatal(pages, err)
	}
	pages = append(pages, filepath.Join(root, "docs/correctness.md"), filepath.Join(root, "docs/formats.md"))
	held := map[string][]string{}
	raw, _ := os.ReadFile(filepath.Join(root, sums))
	for line := range strings.Lines(string(raw)) {
		if f := strings.Fields(line); len(f) == 3 {
			held[f[2]] = f[:2]
		}
	}
	var now strings.Builder
	for _, at := range pages {
		page, err := os.ReadFile(at)
		if err != nil {
			t.Fatal(err)
		}
		file, _ := filepath.Rel(root, at)
		m := versionRE.FindSubmatch(page)
		if m == nil {
			t.Errorf("%s does not begin with its version", file)
			continue
		}
		version, sum := string(m[1]), fmt.Sprintf("%x", sha256.Sum256(page))
		if was := held[file]; was != nil && was[0] == version && was[1] != sum {
			t.Errorf("%s changed and still is version %s: raise it (ADR-045)", file, version)
		}
		fmt.Fprintf(&now, "%s %s %s\n", version, sum, file)
	}
	if !t.Failed() {
		current(t, sums, now.String())
	}
}

// The numbers in the specification are the ones in the code.
func TestSpecNumbersAreThoseOfTheCode(t *testing.T) {
	cfg := config.Defaults()
	ms := func(d time.Duration) int64 { return d.Milliseconds() }
	s := func(d time.Duration) float64 { return d.Seconds() }
	for _, c := range []struct {
		page, says string
		is         []any
	}{
		{"protocols/commit.md", "until `max_batch_bytes` (%d MiB) or `max_batch_delay` (%d ms)", []any{cfg.Write.MaxBatchBytes >> 20, ms(cfg.Write.MaxBatchDelay.D())}},
		{"protocols/commit.md", "seals at %d MiB or %d ms after", []any{writer.DefaultMaxBatchBytes >> 20, ms(writer.DefaultMaxBatchDelay)}},
		{"protocols/commit.md", "after the commit deadline (%v s)", []any{s(cfg.Storage.CommitDeadline.D())}},
		{"protocols/commit.md", "has a commit deadline (%v s,", []any{s(writer.DefaultCommitDeadline)}},
		{"protocols/commit.md", "record limit (%d MiB by default)", []any{writer.DefaultMaxRecordBytes >> 20}},
		{"protocols/commit.md", "among the last %d committed batches", []any{producer.DefaultWindow}},
		{"protocols/commit.md", "expired after %d idle days", []any{producer.DefaultExpiryMs / 24 / 3600 / 1000}},
		{"protocols/commit.md", "back off from %d ms, doubling to %v s", []any{ms(writer.DefaultRetryBase), s(writer.DefaultRetryMax)}},
		{"protocols/commit.md", "rechecks the slot from %v s, backing off to %v s", []any{s(writer.DefaultRecheckBase), s(writer.DefaultRecheckMax)}},
		{"protocols/commit.md", "`IdleProbe` set (%v s in an agent)", []any{s(server.DefaultIdleProbe)}},
		{"protocols/commit.md", "served `MinDwell` (%v s in an agent)", []any{s(cfg.Liveness.MinDwell.D())}},
		{"protocols/commit.md", "`CheckpointEvery` (%d in an agent)", []any{cfg.Checkpoint.EveryGenerations}},
		{"protocols/commit.md", "`CheckpointBlocks` (%d)", []any{server.DefaultCheckpointBlocks}},
		{"protocols/commit.md", "`CheckpointInterval` (%v min)", []any{cfg.Checkpoint.MaxInterval.D().Minutes()}},
		{"protocols/commit.md", "`HintEvery` (%d) or `HintInterval` (%v s)", []any{server.DefaultHintEvery, s(server.DefaultHintInterval)}},
		{"protocols/commit.md", "`corrupt_chain` after %d tries", []any{writer.MaxRereads}},
		{"protocols/commit.md", "stays open for %d ms or up to %d MiB", []any{ms(packer.DefaultLinger), packer.DefaultMaxBytes >> 20}},

		{"protocols/read.md", "until `max_bytes` (default %d MiB)", []any{reader.DefaultMaxFetchBytes >> 20}},
		{"protocols/read.md", "asked about it for five minutes", []any{}},
		{"protocols/read.md", "| Cold-start GETs in flight | %d |", []any{reader.DefaultParallel}},
		{"protocols/read.md", "| Refresh interval | %d ms |", []any{ms(cfg.Read.HeadRefresh.D())}},
		{"protocols/read.md", "| Idle after | %v s |", []any{s(reader.DefaultIdleAfter)}},
		{"protocols/read.md", "| Maximum long poll | %v s |", []any{s(reader.DefaultMaxWait)}},
		{"protocols/read.md", "| Block cache | %d MiB per agent |", []any{cfg.Read.Cache >> 20}},
		{"protocols/read.md", "| Extra reads of a corrupt block | %d |", []any{reader.DefaultCorruptRetries}},
		{"protocols/read.md", "| Retry backoff | %d ms doubling to %v s, jittered |", []any{ms(reader.DefaultRetryBase), s(reader.DefaultRetryMax)}},

		{"protocols/recovery.md", "Up to %d record GETs are in flight", []any{recovery.DefaultParallel}},
		{"protocols/recovery.md", "newest checkpoint, at most %d times", []any{recovery.MaxRestarts}},
		{"protocols/recovery.md", "More than %d checkpoints rejected", []any{recovery.MaxFallbacks}},
		{"protocols/recovery.md", "backoff (%d ms doubling to %v s)", []any{ms(recovery.DefaultRetryBase), s(recovery.DefaultRetryMax)}},
		{"protocols/recovery.md", "one every %d commits", []any{cfg.Checkpoint.EveryGenerations}},

		{"protocols/liveness.md", "| `heartbeat_interval` | %v s |", []any{s(cfg.Liveness.HeartbeatInterval.D())}},
		{"protocols/liveness.md", "| `listing_interval` | %v s |", []any{s(cfg.Liveness.ListingInterval.D())}},
		{"protocols/liveness.md", "| `lease_timeout` | %v s |", []any{s(cfg.Liveness.LeaseTimeout.D())}},
		{"protocols/liveness.md", "| `min_dwell` | %v s |", []any{s(cfg.Liveness.MinDwell.D())}},
		{"protocols/liveness.md", "Every %v s an agent lists", []any{s(liveness.DefaultListing)}},

		{"protocols/offsets.md", "| Deadline per request | %v s |", []any{s(offsets.DefaultDeadline)}},
		{"protocols/offsets.md", "| Chains remembered per agent | %d,", []any{offsets.DefaultMaxChains}},
		{"protocols/offsets.md", "| Requests waiting per chain | %d |", []any{offsets.DefaultMaxQueue}},

		{"protocols/retention.md", "`retention.check_interval` (%v min)", []any{cfg.Retention.CheckInterval.D().Minutes()}},
		{"protocols/retention.md", "sent up to %d times", []any{gc.DefaultTries}},
		{"protocols/retention.md", "nothing about for %v s", []any{s(gc.DefaultStall)}},

		{"formats.md", "identifiers are 1 to %d bytes", []any{format.MaxIDLen}},
		{"formats.md", "at most %d bytes before base64", []any{format.MaxInline}},
		{"formats.md", "2 to %d: chains", []any{format.MaxPruneStride}},
		{"formats.md", "up to %d bytes of UTF-8", []any{format.MaxOffsetMetadata}},
		{"formats.md", "topics are at most %d bytes", []any{format.MaxTopicLen}},
		{"formats.md", "| 1 to %d, a multiple of `cg_size`", []any{format.MaxPartitions}},
		{"formats.md", "| 1 byte to %d MiB |", []any{format.MaxRecordLimit >> 20}},
	} {
		if says := fmt.Sprintf(c.says, c.is...); !strings.Contains(prose(t, "docs/"+c.page), says) {
			t.Errorf("%s does not say %q", c.page, says)
		}
	}
}

func TestTheContractHasEveryResult(t *testing.T) {
	var rows strings.Builder
	for _, r := range table(t, "docs/correctness.md", "| Result | Meaning | Committed? | Client action |") {
		rows.WriteString(r[0])
	}
	for c := core.OK; c.Valid(); c++ {
		if !strings.Contains(rows.String(), "`"+c.String()+"`") {
			t.Errorf("the contract does not say what %s means", c)
		}
	}
}

var separatorRE = regexp.MustCompile(`(\d),(\d{3})\b`)

// prose is a page on one line, with its numbers as Go prints them.
func prose(t *testing.T, file string) string {
	t.Helper()
	page, err := os.ReadFile(filepath.Join(root, file))
	if err != nil {
		t.Fatal(err)
	}
	return separatorRE.ReplaceAllString(strings.Join(strings.Fields(string(page)), " "), "$1$2")
}
