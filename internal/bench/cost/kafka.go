package cost

import "github.com/jackeddisciple/pipberry/internal/store"

// Machines are the list prices of what a log runs on, in three zones of one
// region.
type Machines struct {
	Name string `json:"name"`
	// HourUSD is for one machine, DiskUSD for a GB kept a month and ZoneUSD
	// for a GB sent to another zone, both ends together.
	HourUSD float64 `json:"hour_usd"`
	DiskUSD float64 `json:"disk_gb_month_usd"`
	ZoneUSD float64 `json:"zone_gb_usd"`
}

// AWS has the on-demand prices of December 2026 in us-east-1.
var AWS = Machines{Name: "m7g.large", HourUSD: 0.0816, DiskUSD: 0.08, ZoneUSD: 0.02}

// Running is what a month costs with the machines.
type Running struct {
	MachinesUSD float64 `json:"machines_usd"`
	StorageUSD  float64 `json:"storage_usd"`
	ZonesUSD    float64 `json:"zones_usd"`
	RequestsUSD float64 `json:"requests_usd"`
	TotalUSD    float64 `json:"total_usd"`
}

const (
	copies = 3
	// Nobody runs a broker with full disks.
	diskUse = 0.7
	// elsewhere is how much of the appends is for an owner or a leader in
	// another zone than the producer.
	elsewhere = 2.0 / 3
)

func (l Load) machines(n int, m Machines) float64 { return float64(n) * m.HourUSD * Month.Hours() }

// zones is for bytes that cross zones so often each. Reads are left out:
// both logs let a consumer read in its own zone.
func (l Load) zones(crossings float64, m Machines) float64 {
	return l.BytesPerSecond * Month.Seconds() / 1e9 * crossings * m.ZoneUSD
}

func (r Running) sum() Running {
	r.TotalUSD = r.MachinesUSD + r.StorageUSD + r.ZonesUSD + r.RequestsUSD
	return r
}

// Running is not known for a store without prices.
func (l Load) Running(p *store.Profile, m Machines) (Running, bool) {
	b, ok := l.Bill(p)
	return Running{MachinesUSD: l.machines(l.Agents, m), StorageUSD: b.StorageUSD, ZonesUSD: l.zones(elsewhere, m), RequestsUSD: b.RequestsUSD}.sum(), ok
}

// Kafka is what the same data costs with a copy in each zone, on as many
// brokers as there are agents but no fewer than copies.
func (l Load) Kafka(m Machines) Running {
	stored := l.BytesPerSecond * l.Retention.Seconds() / 1e9
	return Running{
		MachinesUSD: l.machines(max(l.Agents, copies), m), StorageUSD: stored * copies / diskUse * m.DiskUSD, ZonesUSD: l.zones(elsewhere+copies-1, m),
	}.sum()
}
