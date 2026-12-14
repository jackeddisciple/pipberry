package sim

import "testing"

// B-12: simulator throughput, one scenario at a time on one core.
func BenchmarkSimulator(b *testing.B) {
	for _, sc := range Scenarios() {
		b.Run(sc.ID, func(b *testing.B) {
			var seed, events uint64
			for b.Loop() {
				events += sc.Run(seed).Events
				seed++
			}
			b.ReportMetric(float64(seed)/b.Elapsed().Minutes(), "seeds/min")
			b.ReportMetric(float64(events)/b.Elapsed().Seconds(), "events/s")
			b.ReportMetric(0, "ns/op")
		})
	}
}
