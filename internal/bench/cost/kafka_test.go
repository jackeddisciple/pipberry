package cost

import (
	"testing"
	"time"
)

// 10 MB/s kept for a day is 864 GB, and 25,920 GB go in a month.
func TestAMonthNextToKafka(t *testing.T) {
	m := Machines{HourUSD: 0.1, DiskUSD: 0.08, ZoneUSD: 0.02}
	l := Load{Agents: 3, Groups: 4, Flush: 250 * time.Millisecond, Layout: Shared, BytesPerSecond: 10e6, Retention: 24 * time.Hour}

	kafka := l.Kafka(m)
	near(t, "brokers", kafka.MachinesUSD, 3*0.1*720, 0.01)
	near(t, "three copies on disks that are 70% full", kafka.StorageUSD, 864*3/0.7*0.08, 0.01)
	near(t, "two thirds of the appends and two copies cross zones", kafka.ZonesUSD, 25920*(2.0/3+2)*0.02, 0.01)
	near(t, "a broker does not bill requests", kafka.RequestsUSD, 0, 0)
	near(t, "Kafka", kafka.TotalUSD, kafka.MachinesUSD+kafka.StorageUSD+kafka.ZonesUSD, 0.01)

	s3 := profile(t, "aws-s3")
	ours, ok := l.Running(s3, m)
	if !ok {
		t.Fatal("no prices")
	}
	want := bill(t, l, "aws-s3")
	near(t, "agents", ours.MachinesUSD, 3*0.1*720, 0.01)
	near(t, "storage", ours.StorageUSD, want.StorageUSD, 0)
	near(t, "requests", ours.RequestsUSD, want.RequestsUSD, 0)
	near(t, "only appends cross zones", ours.ZonesUSD, 25920*2.0/3*0.02, 0.01)
	near(t, "pipberry", ours.TotalUSD, ours.MachinesUSD+ours.StorageUSD+ours.ZonesUSD+ours.RequestsUSD, 0.01)

	if _, ok := l.Running(profile(t, "minio"), m); ok {
		t.Error("MinIO has no prices")
	}
	l.Agents = 1
	near(t, "three copies need three brokers", l.Kafka(m).MachinesUSD, 3*0.1*720, 0.01)
	l.Agents = 6
	near(t, "as many brokers as agents", l.Kafka(m).MachinesUSD, 6*0.1*720, 0.01)
}
