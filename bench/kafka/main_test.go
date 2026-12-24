package main

import (
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/jackeddisciple/pipberry/internal/bench"
)

const plan = `id: B-13
title: The same load on Kafka
runs: 2
warmup: 100ms
measure: 400ms
show: [acked, mib, p50, model]
base: {partitions: 3, records: 2, bytes: 1KiB}
vary: {rate: [100, 200]}
`

func brokers(t *testing.T) *kfake.Cluster {
	t.Helper()
	fake, err := kfake.NewCluster(kfake.NumBrokers(3))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fake.Close)
	return fake
}

// Brokers that have just started do not know the others yet, and the client
// library would rather not ask twice.
func TestEveryQuestionGoesToTheBrokers(t *testing.T) {
	fake := brokers(t)
	host, p, _ := net.SplitHostPort(fake.ListenAddrs()[0])
	port, _ := strconv.Atoi(p)
	var asked atomic.Int64
	fake.ControlKey(int16(kmsg.Metadata), func(r kmsg.Request) (kmsg.Response, error, bool) {
		fake.KeepControl()
		if asked.Add(1) > 3 {
			return nil, nil, false
		}
		first := kmsg.NewMetadataResponseBroker()
		first.Host, first.Port = host, int32(port)
		resp := r.ResponseKind().(*kmsg.MetadataResponse)
		resp.Brokers = append(resp.Brokers, first)
		return resp, nil, true
	})
	c, err := dial(fake.ListenAddrs())
	if err != nil {
		t.Fatal(err)
	}
	defer c.admin.Close()
	if err := c.ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := asked.Load()
	if took, err := c.roundTrip(t.Context()); err != nil || took <= 0 || asked.Load()-before < 21 {
		t.Fatalf("%d requests for a round trip of %v, %v", asked.Load()-before, took.D(), err)
	}
}

func TestAPlanRunsOnBrokers(t *testing.T) {
	fake := brokers(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "b13.yaml")
	if err := os.WriteFile(path, []byte(plan), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"-brokers", strings.Join(fake.ListenAddrs(), ","), "-engine", "a fake", "-out", dir, path}); err != nil {
		t.Fatal(err)
	}
	got, err := bench.ReadResults(filepath.Join(dir, "b13-kafka.json"))
	if err != nil || len(got) != 1 || got[0].Environment.Engine != "a fake" || got[0].Settings["min.insync.replicas"] != "2" || len(got[0].Points) != 2 {
		t.Fatalf("%+v %v", got, err)
	}
	for _, p := range got[0].Points {
		if len(p.Runs) != 2 {
			t.Fatalf("%s has %d runs", p.Name, len(p.Runs))
		}
		for _, r := range p.Runs {
			if r.Due < 20 || r.Acked != r.Due || len(r.Failed) != 0 || r.Latency.Count() != r.Due {
				t.Errorf("%s: %d of %d appends, failed: %v", p.Name, r.Acked, r.Due, r.Failed)
			}
		}
	}
}
