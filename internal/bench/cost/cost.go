// Package cost predicts the requests a workload sends to the store, and what
// a provider bills for them.
package cost

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// Month is the 30 days that monthly figures are for.
const Month = 30 * 24 * time.Hour

// Layout is how the records of a flush reach the store.
type Layout string

const (
	// Separate segments: each group writes its own.
	Separate Layout = "separate"
	// Shared segments: an agent writes one for all its groups.
	Shared Layout = "shared"
	// Inline records travel in the commit record, without a segment.
	Inline Layout = "inline"
)

func Layouts() []Layout { return []Layout{Separate, Shared, Inline} }

// Load is a workload in terms of the knobs. A period of zero means never.
type Load struct {
	Agents int
	// Groups have records in every flush, Idle ones are owned and get none.
	// Partitions is how many the busy ones hold together, zero for one each.
	Groups, Idle, Partitions int
	Flush                    time.Duration
	// A group whose records reach BatchBytes sooner flushes sooner. Zero is
	// no limit.
	BatchBytes int64
	// Appends arrive so often a second, over all groups. A flush waits for
	// the first of them, so groups with few flush less often. Zero is plenty.
	Appends float64
	Layout  Layout
	// Ticks: all groups of an agent flush at the same moments, a flush
	// interval apart, as they must to share segments.
	Ticks bool

	Heartbeat, Listing time.Duration
	IdleProbe          time.Duration
	// The hint and the checkpoint of a busy group are written after so many
	// commits or so much time, whichever comes first.
	HintEvery, CheckpointEvery       uint64
	HintInterval, CheckpointInterval time.Duration
	// CheckpointBlocks appends are enough for a checkpoint, too.
	CheckpointBlocks int

	// Readers is how many agents read each group as it is written, with
	// FetchBytes at a time or no limit, and look for the end of its log every
	// Refresh. Pruned logs take a second look.
	Readers    int
	FetchBytes int64
	Refresh    time.Duration
	Pruned     bool
	// Fetches are the blocks read a second that no cache had.
	Fetches float64
	// Lost is the share of creates whose answer never came.
	Lost float64

	BytesPerSecond float64
	Retention      time.Duration
}

func (l Load) Validate() error {
	switch {
	case l.Agents < 1:
		return errors.New("a workload needs at least one agent")
	case l.Groups < 0 || l.Idle < 0 || l.Partitions < 0 || l.Readers < 0:
		return errors.New("groups and readers cannot be negative")
	case l.Groups > 0 && l.Flush <= 0:
		return errors.New("busy groups need a flush interval")
	case !(l.Lost >= 0 && l.Lost < 1):
		return fmt.Errorf("a share of lost answers is between 0 and 1, not %v", l.Lost)
	case !(l.Fetches >= 0) || !(l.BytesPerSecond >= 0) || !(l.Appends >= 0) || math.IsInf(l.Fetches+l.BytesPerSecond+l.Appends, 0):
		return errors.New("fetches, appends and bytes a second cannot be negative")
	}
	for _, d := range []time.Duration{l.Flush, l.Heartbeat, l.Listing, l.IdleProbe, l.HintInterval, l.CheckpointInterval, l.Refresh, l.Retention} {
		if d < 0 {
			return fmt.Errorf("a period cannot be negative, like %v", d)
		}
	}
	switch l.Layout {
	case Separate, Shared, Inline:
	default:
		if l.Groups > 0 {
			return fmt.Errorf("layout %q is not separate, shared or inline", l.Layout)
		}
	}
	return nil
}

// Rates are requests of each kind, a second or for some amount of data.
type Rates struct {
	Put, List, Get float64
}

func (r Rates) ClassA() float64 { return r.Put + r.List }
func (r Rates) ClassB() float64 { return r.Get }

func (r Rates) times(f float64) Rates { return Rates{r.Put * f, r.List * f, r.Get * f} }

// CostUSD is the list price, free tier aside.
func (r Rates) CostUSD(p *store.Profile) (float64, bool) {
	if p.Prices == nil {
		return 0, false
	}
	return (r.ClassA()*p.Prices.ClassAPerMillionUSD + r.ClassB()*p.Prices.ClassBPerMillionUSD) / 1e6, true
}

func per(d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return float64(time.Second) / float64(d)
}

// flushes is how often a busy group flushes a second.
func (l Load) flushes() float64 {
	if l.Groups == 0 {
		return per(l.Flush)
	}
	return l.flushesOf(float64(l.Groups))
}

// flushesOf is how often each of n flushes a second if they split the load.
func (l Load) flushesOf(n float64) float64 {
	flushes := per(l.Flush)
	if flushes == 0 {
		return 0
	}
	switch arrivals := l.Appends / n; {
	case l.Appends <= 0:
	case l.Ticks || l.Layout == Shared:
		// Appends come at random, so some ticks have none.
		flushes *= -math.Expm1(-arrivals * l.Flush.Seconds())
	default:
		flushes = 1 / (l.Flush.Seconds() + 1/arrivals)
	}
	if l.BatchBytes > 0 {
		flushes = max(flushes, l.BytesPerSecond/n/float64(l.BatchBytes))
	}
	return flushes
}

// Commits is how many commit records are created a second.
func (l Load) Commits() float64 { return float64(l.Groups) * l.flushes() }

// Segments is how many segments are written a second.
func (l Load) Segments() float64 {
	switch l.Layout {
	case Separate:
		return l.Commits()
	case Shared:
		if l.Groups == 0 {
			return 0
		}
		writers := float64(min(l.Agents, l.Groups))
		return min(writers*l.flushesOf(writers), l.Commits())
	default:
		return 0
	}
}

// touched is how many partitions of its group a commit has records of.
func (l Load) touched() float64 {
	each := float64(max(l.Partitions, l.Groups)) / float64(max(l.Groups, 1))
	if l.Appends <= 0 {
		return each
	}
	open := l.Flush.Seconds()
	if l.BatchBytes > 0 && l.BytesPerSecond > 0 {
		open = min(open, float64(l.BatchBytes)*float64(l.Groups)/l.BytesPerSecond)
	}
	appends := l.Appends / float64(l.Groups) * open
	some := -math.Expm1(-appends / each)
	if l.Ticks || l.Layout == Shared {
		return each * some / -math.Expm1(-appends)
	}
	// The append that a flush waits for is one more.
	return 1 + (each-1)*some
}

// blocks is how many GETs a second bring an agent the records of all busy
// groups. Those of a partition lie side by side in a segment.
func (l Load) blocks() float64 {
	if l.Layout == Inline || l.Groups == 0 {
		return 0
	}
	n := l.Commits() * l.touched()
	if l.FetchBytes > 0 && n > 0 {
		n *= max(1, math.Ceil(l.BytesPerSecond/n/float64(l.FetchBytes)))
	}
	return n
}

// upkeep is how often the busy groups write what comes every n commits,
// every d or once there were so many appends.
func (l Load) upkeep(n uint64, d time.Duration, appends int) float64 {
	if l.Groups == 0 {
		return 0
	}
	flushes, often := l.flushes(), per(d)
	if n > 0 {
		often = max(often, flushes/float64(n))
	}
	if appends > 0 {
		often = max(often, l.Appends/float64(l.Groups)/float64(appends))
	}
	return min(flushes, often) * float64(l.Groups)
}

// Rates is what the load sends each second.
func (l Load) Rates() Rates {
	agents, creates := float64(l.Agents), l.Commits()+l.Segments()
	again := creates * l.Lost
	refresh := per(l.Refresh)
	if l.Pruned {
		refresh *= 2
	}
	reads := float64(l.Readers) * (float64(l.Groups+l.Idle)*refresh + l.Commits() + l.blocks())
	return Rates{
		Put:  creates + again + agents*per(l.Heartbeat) + l.upkeep(l.HintEvery, l.HintInterval, 0) + l.upkeep(l.CheckpointEvery, l.CheckpointInterval, l.CheckpointBlocks),
		List: agents * per(l.Listing),
		Get:  float64(l.Idle)*per(l.IdleProbe) + reads + again + l.Fetches + agents*(agents-1)*per(l.Listing),
	}
}

// Over is what the load sends in that time, rounded up.
func (l Load) Over(d time.Duration) store.Usage {
	r := l.Rates().times(max(d.Seconds(), 0))
	up := func(v float64) uint64 { return uint64(math.Ceil(v - 1e-6)) }
	return store.Usage{Put: up(r.Put), List: up(r.List), Get: up(r.Get)}
}

// PerGiB is what the load sends for each GiB of records appended.
func (l Load) PerGiB() Rates {
	if l.BytesPerSecond <= 0 {
		return Rates{}
	}
	return l.Rates().times((1 << 30) / l.BytesPerSecond)
}

// Bill is what a month costs once the free tier is used up.
type Bill struct {
	Requests    store.Usage `json:"requests"`
	StoredGB    float64     `json:"stored_gb"`
	RequestsUSD float64     `json:"requests_usd"`
	StorageUSD  float64     `json:"storage_usd"`
	TotalUSD    float64     `json:"total_usd"`
}

// Bill is not known for a provider without prices.
func (l Load) Bill(p *store.Profile) (Bill, bool) {
	b := Bill{Requests: l.Over(Month), StoredGB: l.BytesPerSecond * l.Retention.Seconds() / 1e9}
	usd, ok := p.CostUSD(b.Requests.ByClass(store.ClassA), b.Requests.ByClass(store.ClassB))
	if !ok {
		return Bill{}, false
	}
	b.RequestsUSD, b.StorageUSD = usd, p.StorageUSD(b.StoredGB)
	b.TotalUSD = b.RequestsUSD + b.StorageUSD
	return b, true
}
