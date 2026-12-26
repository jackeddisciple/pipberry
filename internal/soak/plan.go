package soak

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/jackeddisciple/pipberry/internal/config"
)

// Plan is what a soak does. The same plan has the same troubles.
type Plan struct {
	Seed     uint64          `json:"seed"`
	Duration config.Duration `json:"duration"`
	Agents   int             `json:"agents"`
	Streams  []Stream        `json:"streams"`
	// Every is how often there is trouble, and Lease how long an agent may be
	// silent before others take over. How long trouble lasts goes by it.
	Every config.Duration `json:"every"`
	Lease config.Duration `json:"lease"`
	// Retention is that of all topics, Collect how often garbage is collected
	// and Grace how young it is spared.
	Retention config.Duration `json:"retention"`
	Collect   config.Duration `json:"collect"`
	Grace     config.Duration `json:"grace"`
	// Members of the consumer group take turns this often, and another reader
	// starts from the beginning of a partition every Cold.
	Members config.Duration `json:"members"`
	Cold    config.Duration `json:"cold"`
	Sample  config.Duration `json:"sample"`
}

// NewPlan fits everything into the time there is. From a day on it takes the
// defaults of agents.
func NewPlan(seed uint64, d time.Duration) Plan {
	part := func(n, least, most time.Duration) config.Duration {
		return config.Duration(min(max(d/n, least), most).Round(100 * time.Millisecond))
	}
	every := part(288, 7*time.Second, 5*time.Minute)
	return Plan{
		Seed: seed, Duration: config.Duration(d), Agents: 3,
		Streams: []Stream{
			{Topic: "clicks", Partitions: 4, CGSize: 4, Writers: 2, Rate: 60, Min: 100, Max: 300},
			{Topic: "orders", Partitions: 3, CGSize: 1, Writers: 2, Rate: 30, Min: 512, Max: 1536},
			{Topic: "files", Partitions: 1, CGSize: 1, Writers: 1, Rate: 1, Min: 32 << 10, Max: 96 << 10},
		},
		Every: every, Lease: min(every/4, config.Duration(10*time.Second)),
		Retention: part(24, 20*time.Second, time.Hour), Collect: part(144, 5*time.Second, 10*time.Minute), Grace: part(96, 2*time.Second, 15*time.Minute),
		Members: part(200, 5*time.Second, 7*time.Minute), Cold: part(144, 5*time.Second, 10*time.Minute),
		Sample: part(288, time.Second, 5*time.Minute),
	}
}

// Overrides are the settings of the agents that differ from the defaults, in
// the form of environment variables.
func (p Plan) Overrides() []string {
	l := p.Lease.D()
	set := func(key string, d time.Duration) string { return key + "=" + d.Round(time.Millisecond).String() }
	return []string{
		set("PIPBERRY_LIVENESS_HEARTBEAT_INTERVAL", l/5), set("PIPBERRY_LIVENESS_LISTING_INTERVAL", l/2),
		set("PIPBERRY_LIVENESS_LEASE_TIMEOUT", l), set("PIPBERRY_LIVENESS_MIN_DWELL", 3*l),
		set("PIPBERRY_STORAGE_REQUEST_TIMEOUT", l/2), set("PIPBERRY_STORAGE_COMMIT_DEADLINE", 6*l),
		fmt.Sprintf("PIPBERRY_CHECKPOINT_EVERY_GENERATIONS=%d", min(max(int(4*p.Every.D().Seconds()), 20), 1000)),
		set("PIPBERRY_CHECKPOINT_MAX_INTERVAL", min(p.Every.D(), 5*time.Minute)),
		set("PIPBERRY_RETENTION_CHECK_INTERVAL", min(p.Retention.D()/12, 5*time.Minute)),
		set("PIPBERRY_GC_GRACE", p.Grace.D()), "PIPBERRY_GC_PRUNE_CHAIN=true",
		// Small enough to fill up early, so that what grows later is a leak.
		"PIPBERRY_READ_CACHE=64MiB",
		// Clicks go into their commits, the others into segments.
		"PIPBERRY_WRITE_INLINE_THRESHOLD=2KiB",
	}
}

// retries is how long a producer goes on before it calls a result unknown.
func (p Plan) retries() time.Duration { return 12 * p.Lease.D() }

const (
	Kill    = "kill"
	Rolling = "rolling restart"
	Lose    = "lost replies"
	Slow    = "slow store"
	Hold    = "late requests"
	Cut     = "cut off"
	Gone    = "store gone"
)

// round is how often each comes before any comes again. Then it starts over
// in another order.
var round = []string{Kill, Kill, Kill, Rolling, Lose, Lose, Slow, Hold, Hold, Cut, Cut, Gone}

const (
	// everyone and the collector are who else trouble may be with.
	everyone  = "all"
	collector = "collector"
)

// witness is an agent that is never restarted, so that its memory tells
// whether anything leaks.
const witness = 0

func agentName(i int) string { return string(rune('a' + i)) }

// Trouble goes on for a while and then is over, whatever it did.
type Trouble struct {
	At   config.Duration `json:"at"`
	Kind string          `json:"kind"`
	Who  string          `json:"who"`
	For  config.Duration `json:"for,omitempty"`
	// Appends that were due from its start to the next: how many made it, and
	// how long the slowest took.
	Appends uint64          `json:"appends"`
	Slowest config.Duration `json:"slowest"`
}

// Troubles is what will happen. All of it is over well before the end.
func (p Plan) Troubles() []Trouble {
	r := rand.New(rand.NewPCG(p.Seed, 1))
	between := func(least, most time.Duration) config.Duration {
		return config.Duration((least + time.Duration(r.Int64N(int64(most-least)))).Round(time.Millisecond))
	}
	var out []Trouble
	var deck []string
	lease, late := p.Lease.D(), p.Every.D()/8
	for at := p.Every.D(); at+late+5*lease < p.Duration.D(); at += p.Every.D() {
		if len(deck) == 0 {
			deck = slices.Clone(round)
			r.Shuffle(len(deck), func(i, j int) { deck[i], deck[j] = deck[j], deck[i] })
		}
		t := Trouble{Kind: deck[0], At: config.Duration(at) + between(0, late), For: between(lease/2, 5*lease/2)}
		deck = deck[1:]
		// Agents may be cut off as they like, but only some may die.
		who := r.IntN(p.Agents + 1)
		switch t.Kind {
		case Kill:
			if who = 1 + r.IntN(p.Agents); r.IntN(3) == 0 {
				t.For = 0
			}
		case Rolling:
			t.For = 0
		}
		switch {
		case t.Kind == Rolling || t.Kind == Slow || t.Kind == Gone:
			t.Who = everyone
		case who == p.Agents:
			t.Who = collector
		default:
			t.Who = agentName(who)
		}
		out = append(out, t)
	}
	return out
}
