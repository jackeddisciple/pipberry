package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
)

// visitor makes bare calls, which nobody repeats or holds back when the
// playground says no.
type visitor struct {
	issued
	api pipberryv1connect.LogServiceClient
}

func bare(t *testing.T, url string, connections int) visitor {
	t.Helper()
	_, mine := visit(t, url)
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = connections
	return visitor{mine, pipberryv1connect.NewLogServiceClient(&http.Client{Transport: tr}, url)}
}

func (v visitor) write(ctx context.Context, partition, producer int, seq uint64, value []byte) error {
	id := slices.Concat([]byte{1, 0x95}, make([]byte, 13), []byte{byte(producer)})
	req := connect.NewRequest(&pipberryv1.ProduceRequest{Topic: v.Topic, Partition: uint32(partition), ProducerId: id, Sequence: seq, Records: []*pipberryv1.Record{{Value: value}}})
	req.Header().Set("Authorization", "Bearer "+v.Token)
	res, err := v.api.Produce(ctx, req)
	if err == nil && res.Msg.Result != pipberryv1.Result_RESULT_COMMITTED {
		err = errors.New(res.Msg.Result.String())
	}
	return err
}

func (v visitor) read(ctx context.Context, partition int) ([]*pipberryv1.FetchedRecord, error) {
	req := connect.NewRequest(&pipberryv1.FetchRequest{Topic: v.Topic, Partition: uint32(partition), Mode: pipberryv1.ReadMode_READ_MODE_FRESH})
	req.Header().Set("Authorization", "Bearer "+v.Token)
	res, err := v.api.Fetch(ctx, req)
	if err != nil {
		return nil, err
	}
	return res.Msg.Records, nil
}

// greed is what somebody who takes all they can get went away with.
type greed struct{ calls, refused, written, read atomic.Int64 }

// takeAll writes and reads on many connections at once until stop is closed, and
// never waits when it is told to.
func takeAll(t *testing.T, url string, stop <-chan struct{}) *greed {
	const connections = 64
	v, got, value := bare(t, url, connections), &greed{}, bytes.Repeat([]byte("x"), 100<<10)
	var all sync.WaitGroup
	for i := range connections {
		all.Go(func() {
			for seq := uint64(0); ; {
				select {
				case <-stop:
					return
				default:
				}
				got.calls.Add(1)
				var err error
				if i%2 == 0 {
					if err = v.write(t.Context(), i%partitions, i, seq, value); err == nil {
						got.written.Add(int64(len(value)))
						seq++
					}
				} else {
					var records []*pipberryv1.FetchedRecord
					records, err = v.read(t.Context(), i%partitions)
					got.read.Add(int64(len(records) * len(value)))
				}
				if connect.CodeOf(err) == connect.CodeResourceExhausted {
					got.refused.Add(1)
				}
			}
		})
	}
	t.Cleanup(all.Wait)
	return got
}

// Three visitors on 64 connections each take all they can get, and none of them
// gets more than a token is good for. A fourth who asks for little is not
// refused a single time.
func TestOneCannotUseUpWhatIsAnothers(t *testing.T) {
	p, _ := open(t, &disk{}, func(s *settings) { s.PerAddress = 10 })
	srv := up(t, p)
	stop := make(chan struct{})
	var greedy []*greed
	for range 3 {
		greedy = append(greedy, takeAll(t, srv.URL, stop))
	}
	defer close(stop)
	began := time.Now()

	const records = 25
	modest, ctx := bare(t, srv.URL, 1), t.Context()
	var waits []time.Duration
	for i := range records {
		start := time.Now()
		if err := modest.write(ctx, 0, 1, uint64(i), []byte{byte(i)}); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		waits = append(waits, time.Since(start))
		time.Sleep(100 * time.Millisecond)
	}
	got, err := modest.read(ctx, 0)
	for i, r := range got {
		if r.Value[0] != byte(i) {
			t.Errorf("offset %d holds record %d", i, r.Value[0])
		}
	}
	if err != nil || len(got) != records {
		t.Errorf("read %d of %d: %v", len(got), records, err)
	}
	took := time.Since(began).Seconds()
	slices.Sort(waits)
	t.Logf("the modest one waited %v for half of its writes and never more than %v", waits[records/2], waits[records-1])
	for i, g := range greedy {
		// A second's worth comes at once, a second's worth waits for its turn, and
		// one batch may go over that.
		write, read := (took+3)*(256<<10), (took+3)*(1<<20)
		if w, r := float64(g.written.Load()), float64(g.read.Load()); w > write || r > read || w < 256<<10 || r < 1<<20 {
			t.Errorf("greedy %d wrote %.0f and read %.0f bytes in %.1f s", i, w, r, took)
		}
		if g.refused.Load() < g.calls.Load()/2 {
			t.Errorf("greedy %d was refused %d of %d calls", i, g.refused.Load(), g.calls.Load())
		}
		t.Logf("greedy %d: %d calls, %d refused, %d KiB written, %d KiB read", i, g.calls.Load(), g.refused.Load(), g.written.Load()>>10, g.read.Load()>>10)
	}
}
