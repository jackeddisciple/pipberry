package cost

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/profiles"
)

func profile(t *testing.T, name string) *store.Profile {
	t.Helper()
	p, err := profiles.Load(name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func bill(t *testing.T, l Load, provider string) Bill {
	t.Helper()
	if err := l.Validate(); err != nil {
		t.Fatal(err)
	}
	b, ok := l.Bill(profile(t, provider))
	if !ok {
		t.Fatalf("%s has no prices", provider)
	}
	return b
}

func near(t *testing.T, what string, got, want, within float64) {
	t.Helper()
	if math.Abs(got-want) > within {
		t.Errorf("%s: %v, want %v give or take %v", what, got, want, within)
	}
}

// 64 partitions that all have records in every flush of one agent, with one
// segment for the lot, at S3 list prices.
func TestFlushesDecideTheBill(t *testing.T) {
	groups := []int{64, 16, 4, 1}
	for flush, want := range map[time.Duration][]float64{
		25 * time.Millisecond:   {33696, 8813, 2592, 1037},
		50 * time.Millisecond:   {16848, 4406, 1296, 518},
		100 * time.Millisecond:  {8424, 2203, 648, 259},
		250 * time.Millisecond:  {3370, 881, 259, 104},
		500 * time.Millisecond:  {1685, 441, 130, 52},
		1000 * time.Millisecond: {842, 220, 65, 26},
	} {
		for i, n := range groups {
			b := bill(t, Load{Agents: 1, Groups: n, Flush: flush, Layout: Shared}, "aws-s3")
			near(t, flush.String(), b.TotalUSD, want[i], 0.51)
		}
	}
}

func TestLayouts(t *testing.T) {
	l := Load{Agents: 2, Groups: 16, Flush: 250 * time.Millisecond}
	for layout, want := range map[Layout]float64{Separate: 128, Shared: 72, Inline: 64} {
		l.Layout = layout
		if got := l.Rates().Put; got != want {
			t.Errorf("%s: %v puts a second, want %v", layout, got, want)
		}
	}
	// An agent without a busy group writes no segment.
	l = Load{Agents: 8, Groups: 3, Flush: time.Second, Layout: Shared}
	if got := l.Rates().Put; got != 6 {
		t.Errorf("3 groups on 8 agents: %v puts a second, want 6", got)
	}
}

// flushed plays appends at random times and counts the flushes of each group
// and the moments at which an agent flushes anything.
func flushed(r *rand.Rand, l Load, d time.Duration) (commits, segments float64) {
	next := make([]float64, l.Groups) // when a group's open batch is flushed
	ticks := map[[2]int]bool{}
	every := l.Flush.Seconds()
	for now := 0.0; now < d.Seconds(); now += r.ExpFloat64() / l.Appends {
		g := r.IntN(l.Groups)
		if now < next[g] {
			continue
		}
		commits++
		if !l.Ticks {
			next[g] = now + every
			segments++
			continue
		}
		tick := int(now/every) + 1
		next[g] = float64(tick) * every
		ticks[[2]int{g % l.Agents, tick}] = true
	}
	if l.Ticks {
		segments = float64(len(ticks))
	}
	return commits / d.Seconds(), segments / d.Seconds()
}

// Groups with a segment of their own flush an interval after the first append
// since the last flush. Those that share one flush on the ticks of their agent.
func TestFlushesOfRandomAppends(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for _, l := range []Load{
		{Agents: 1, Groups: 1, Appends: 4}, {Agents: 1, Groups: 16, Appends: 4}, {Agents: 2, Groups: 16, Appends: 40}, {Agents: 4, Groups: 64, Appends: 400}, {Agents: 1, Groups: 4, Appends: 1000},
	} {
		l.Flush = 250 * time.Millisecond
		for _, l.Layout = range []Layout{Separate, Shared} {
			l.Ticks = l.Layout == Shared
			commits, segments := flushed(r, l, 2*time.Hour)
			near(t, fmt.Sprintf("commits of %+v", l), l.Commits()/commits, 1, 0.02)
			near(t, fmt.Sprintf("segments of %+v", l), l.Segments()/segments, 1, 0.02)
		}
	}
}

// A segment never takes more than one full batch of each group.
func TestSharedSegmentsOfLargeBatches(t *testing.T) {
	l := Load{Agents: 1, Groups: 4, Flush: time.Second, BatchBytes: 4 << 20, BytesPerSecond: 64 << 20, Layout: Shared}
	near(t, "commits", l.Commits(), 16, 1e-9)
	near(t, "segments", l.Segments(), 16, 1e-9)
	l.BytesPerSecond = 2 << 20
	near(t, "segments of small batches", l.Segments(), 1, 1e-9)
}

func TestSteadyRequests(t *testing.T) {
	second := Load{Agents: 1, Heartbeat: time.Second}
	near(t, "a put a second on s3", bill(t, second, "aws-s3").TotalUSD, 12.96, 0.001)
	near(t, "a get a second on s3", bill(t, Load{Agents: 1, Fetches: 1}, "aws-s3").TotalUSD, 1.04, 0.005)
	near(t, "an idle group", bill(t, Load{Agents: 1, Idle: 1, IdleProbe: 2 * time.Second}, "aws-s3").TotalUSD, 0.52, 0.005)
	near(t, "a reader", bill(t, Load{Agents: 1, Idle: 1, Readers: 1, Refresh: 100 * time.Millisecond}, "aws-s3").TotalUSD, 10, 0.5)
}

func TestStorage(t *testing.T) {
	b := bill(t, Load{Agents: 1, BytesPerSecond: 10 << 20, Retention: 7 * 24 * time.Hour}, "aws-s3")
	near(t, "TB stored", b.StoredGB/1000, 6, 0.4)
	near(t, "storage", b.StorageUSD, 140, 7)
	if b.TotalUSD != b.StorageUSD {
		t.Errorf("total %v is not the storage alone, %v", b.TotalUSD, b.StorageUSD)
	}
	free := bill(t, Load{Agents: 1, BytesPerSecond: 1000, Retention: 24 * time.Hour}, "cloudflare-r2")
	if free.TotalUSD != 0 {
		t.Errorf("86 MB on r2: %+v", free)
	}
}

// An agent with nothing to do sends twice what R2 gives away.
func TestAnIdleAgentOnR2(t *testing.T) {
	month := Load{Agents: 1, Heartbeat: 2 * time.Second, Listing: 5 * time.Second}.Over(Month)
	if month.Put != 1_296_000 || month.List != 518_400 {
		t.Fatalf("a month of %v", month)
	}
	// With one group whose hint moves every 10 s.
	month.Put += 259_200
	usd, _ := profile(t, "cloudflare-r2").CostUSD(month.ByClass(store.ClassA), 0)
	near(t, "over the free tier", usd, 4.83, 0.005)
}

// Hints and checkpoints come by count or by time, whichever is sooner.
func TestHousekeeping(t *testing.T) {
	l := Load{Agents: 1, Groups: 1, Flush: 50 * time.Millisecond, Layout: Inline, HintEvery: 64, HintInterval: 10 * time.Second, CheckpointEvery: 1000, CheckpointInterval: 5 * time.Minute}
	near(t, "busy", l.Rates().Put, 20+20.0/64+20.0/1000, 1e-9)
	l.Flush = time.Second
	near(t, "slow", l.Rates().Put, 1+0.1+1.0/300, 1e-9)
	l.HintEvery, l.HintInterval, l.CheckpointEvery, l.CheckpointInterval = 0, 0, 0, 0
	near(t, "off", l.Rates().Put, 1, 1e-9)
}

// Every agent reads what the others say on each look around. A reader reads
// every commit and then finds the end, and in a cluster that prunes it asks
// once more whether that is the end.
func TestReads(t *testing.T) {
	l := Load{Agents: 3, Heartbeat: 2 * time.Second, Listing: 5 * time.Second}
	near(t, "peers", l.Rates().Get, 3*2/5.0, 1e-9)

	l = Load{Agents: 1, Groups: 2, Flush: 500 * time.Millisecond, Layout: Separate, Readers: 1, Refresh: 100 * time.Millisecond}
	near(t, "refresh", l.Rates().Get, 2*(10+2), 1e-9)
	l.Pruned = true
	near(t, "refresh of a pruned log", l.Rates().Get, 2*(20+2), 1e-9)
}

// A lost answer costs the create again and a read of what is there.
func TestLostAnswers(t *testing.T) {
	l := Load{Agents: 1, Groups: 1, Flush: 100 * time.Millisecond, Layout: Inline, Lost: 0.1}
	near(t, "puts", l.Rates().Put, 11, 1e-9)
	near(t, "gets", l.Rates().Get, 1, 1e-9)
}

func TestPerGiB(t *testing.T) {
	l := Load{Agents: 1, Groups: 1, Flush: time.Second, Layout: Separate, BytesPerSecond: 1 << 20}
	r := l.PerGiB()
	near(t, "puts per GiB", r.Put, 2048, 1e-6)
	usd, ok := r.CostUSD(profile(t, "aws-s3"))
	if !ok {
		t.Fatal("no price")
	}
	near(t, "usd per GiB", usd, 2048*5e-6, 1e-9)
	if r := (Load{Agents: 1}).PerGiB(); r != (Rates{}) {
		t.Errorf("no data: %+v", r)
	}
}

func TestOverRoundsUp(t *testing.T) {
	l := Load{Agents: 1, Heartbeat: 2 * time.Second, Listing: 5 * time.Second}
	if u := l.Over(3 * time.Second); u.Put != 2 || u.List != 1 {
		t.Errorf("3 s: %v", u)
	}
	if u := l.Over(0); u.Total() != 0 {
		t.Errorf("no time: %v", u)
	}
}

func TestValidate(t *testing.T) {
	for name, l := range map[string]Load{
		"no agent":        {},
		"negative":        {Agents: 1, Groups: -1},
		"no flush":        {Agents: 1, Groups: 1, Layout: Inline},
		"layout":          {Agents: 1, Groups: 1, Flush: time.Second, Layout: "zip"},
		"lost":            {Agents: 1, Lost: 1.5},
		"nan":             {Agents: 1, Fetches: math.NaN()},
		"negative period": {Agents: 1, Heartbeat: -1},
	} {
		if l.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
