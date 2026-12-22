//go:build integration

package server

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

var (
	runID   = time.Now().UTC().Format("20060102T150405.000000000")
	prefix  atomic.Int64
	ensured sync.Once
)

func getenv(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// minio returns a store under a fresh prefix of the local MinIO. It refuses
// any other endpoint: these tests never touch a paid provider. Whatever a
// test leaves there is audited once its agents have stopped.
func minio(t *testing.T) store.Store {
	t.Helper()
	endpoint := getenv("PIPBERRY_S3_ENDPOINT", "http://127.0.0.1:19000")
	if !s3.Local(endpoint) {
		t.Fatalf("refusing non-local endpoint %q", endpoint)
	}
	c := s3.Config{
		Endpoint: endpoint, Bucket: "pipberry-test", PathStyle: true,
		Prefix:    fmt.Sprintf("server/%s/%d", runID, prefix.Add(1)),
		AccessKey: getenv("PIPBERRY_S3_ACCESS_KEY", "pipberry"),
		SecretKey: getenv("PIPBERRY_S3_SECRET_KEY", "pipberry-local-only"),
	}
	s, err := s3.New(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	var failed error
	ensured.Do(func() { failed = s.EnsureBucket(context.Background()) })
	if failed != nil {
		t.Fatalf("minio is not reachable, run make minio-up: %v", failed)
	}
	t.Cleanup(func() { audittest.Bucket(t, c) })
	return s
}

// Create, produce, fetch, restart, fetch: the API on a real S3 store.
func TestIntegrationAPIRoundTripAcrossRestarts(t *testing.T) {
	s := minio(t)
	ctx := testCtx(t)
	const producers, batches = 4, 5
	acked := map[uint64][]byte{}
	var mu sync.Mutex

	for round := range 2 {
		sv := serve(t, s, HTTPConfig{})
		c := sv.client(connect.WithGRPC())
		if round == 0 {
			if _, err := c.CreateTopic(ctx, connect.NewRequest(&pipberryv1.CreateTopicRequest{Name: "orders", Partitions: 2})); err != nil {
				t.Fatal(err)
			}
		}
		var wg sync.WaitGroup
		errs := make(chan error, producers)
		for p := range producers {
			id := format.UUID{0x01, 0x97, 14: byte(round), 15: byte(p + 1)}
			wg.Go(func() {
				for seq := range batches {
					value := fmt.Appendf(nil, "r%d p%d s%d", round, p, seq)
					res, err := c.Produce(ctx, connect.NewRequest(&pipberryv1.ProduceRequest{Topic: "orders", Partition: 1, ProducerId: id[:], Sequence: uint64(seq), Records: []*pipberryv1.Record{{Value: value}}}))
					if err == nil && res.Msg.Result != pipberryv1.Result_RESULT_COMMITTED {
						err = fmt.Errorf("%+v", res.Msg)
					}
					if err != nil {
						errs <- err
						return
					}
					mu.Lock()
					acked[res.Msg.FirstOffset] = value
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		var got []*pipberryv1.FetchedRecord
		for uint64(len(got)) < uint64(len(acked)) {
			res, err := c.Fetch(ctx, connect.NewRequest(&pipberryv1.FetchRequest{Topic: "orders", Partition: 1, Offset: uint64(len(got)), Mode: pipberryv1.ReadMode_READ_MODE_FRESH}))
			if err != nil || res.Msg.Result != pipberryv1.Result_RESULT_OK {
				t.Fatalf("round %d fetch: %+v %v", round, res, err)
			}
			if len(res.Msg.Records) == 0 {
				t.Fatalf("round %d: fetch at %d returned nothing, %d acked", round, len(got), len(acked))
			}
			got = append(got, res.Msg.Records...)
		}
		for i, r := range got {
			if r.Offset != uint64(i) || string(r.Value) != string(acked[r.Offset]) {
				t.Fatalf("round %d offset %d holds %q, acked %q", round, r.Offset, r.Value, acked[r.Offset])
			}
		}
		sv.srv.Close()
		sv.agent.Close()
	}
	if st := replayGroup(t, s, "orders.g1"); st.Partitions[0].NextOffset != 2*producers*batches {
		t.Fatalf("chain %+v", st)
	}
	genesisOf(t, s, "orders.g0")
}
