package bench

import (
	"context"
	"errors"
	"maps"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// slowLog takes a fixed time for each append, except that it stands still
// for a while.
type slowLog struct {
	takes            time.Duration
	stopped, resumes time.Duration
	started          time.Time
	fail             func(n int) error

	mu               sync.Mutex
	appends, clients int
	perPartition     map[uint32]int
	records, bytes   int
}

func (l *slowLog) Client() Client {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.clients++
	return &slowClient{l: l}
}

type slowClient struct {
	l    *slowLog
	busy bool
}

func (c *slowClient) Close() {}

func (c *slowClient) Append(ctx context.Context, p uint32, values [][]byte) error {
	l := c.l
	l.mu.Lock()
	if c.busy {
		panic("two appends at once on one client")
	}
	c.busy = true
	l.appends++
	n := l.appends
	l.perPartition[p]++
	for _, v := range values {
		l.records++
		l.bytes += len(v)
	}
	l.mu.Unlock()
	defer func() { l.mu.Lock(); c.busy = false; l.mu.Unlock() }()
	wait := l.takes
	if at := time.Since(l.started); at >= l.stopped && at < l.resumes {
		wait += l.resumes - at
	}
	select {
	case <-time.After(wait):
	case <-ctx.Done():
		return ctx.Err()
	}
	if l.fail != nil {
		return l.fail(n)
	}
	return nil
}

func due(l Load, from, until time.Duration) (all, counted int, perPartition map[uint32]int) {
	perPartition = map[uint32]int{}
	for a := l.arrivals(); ; {
		at, p := a.next()
		if at >= until {
			return all, counted, perPartition
		}
		all++
		perPartition[uint32(p)]++
		if at >= from {
			counted++
		}
	}
}

func TestArrivalsAreRandomAndTheSameEachTime(t *testing.T) {
	l := Load{Partitions: 5, Rate: 1000, Seed: 7}
	a, b := l.arrivals(), l.arrivals()
	var gaps, squares, last float64
	const n = 100_000
	for range n {
		at, p := a.next()
		if at2, p2 := b.next(); at2 != at || p2 != p {
			t.Fatal("the same seed gave another schedule")
		}
		gap := at.Seconds() - last
		gaps, squares, last = gaps+gap, squares+gap*gap, at.Seconds()
	}
	mean := gaps / n
	if dev := math.Sqrt(squares/n - mean*mean); math.Abs(mean-0.001) > 2e-5 || math.Abs(dev/mean-1) > 0.02 {
		t.Fatalf("gaps of %v s, give or take %v", mean, dev)
	}
	_, _, per := due(l, 0, 100*time.Second)
	for p := range uint32(5) {
		if per[p] < 19_000 || per[p] > 21_000 {
			t.Fatalf("partition %d gets %d of 100000", p, per[p])
		}
	}
	l.Seed++
	if at, _ := l.arrivals().next(); at == time.Duration(last) {
		t.Fatal("another seed changes nothing")
	}
}

func TestTheScheduleIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &slowLog{takes: 30 * time.Millisecond, started: time.Now(), perPartition: map[uint32]int{}}
		load := Load{Partitions: 4, Rate: 1000, Records: 3, Bytes: 100}
		all, counted, per := due(load, time.Second, 3*time.Second)
		got := newGenerator(l, load, time.Second, 3*time.Second).run(t.Context())
		if l.appends != all || l.records != 3*all || l.bytes != 300*all || !maps.Equal(l.perPartition, per) {
			t.Fatalf("%d appends of %d records, %d bytes, want %d", l.appends, l.records, l.bytes, all)
		}
		if got.Due != uint64(counted) || got.Acked != uint64(counted) || got.Latency.Count() != uint64(counted) || len(got.Failed) != 0 {
			t.Fatalf("%+v, want %d", got, counted)
		}
		if p50, p100 := got.Latency.Quantile(0.5), got.Latency.Max(); p50 != 30*time.Millisecond || p100 != 30*time.Millisecond {
			t.Fatalf("p50 %v, max %v", p50, p100)
		}
		// 250 appends a second for 30 ms each are 7.5 at a time for each of
		// four partitions, and more than that when many come at once.
		if l.clients < 32 || l.clients > 100 {
			t.Fatalf("%d clients", l.clients)
		}
	})
}

// While the log stands still arrivals go on, and all of them wait. A
// generator that waits for answers would report one slow append.
func TestAStandstillIsFeltByAllWhoArriveInIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &slowLog{takes: 10 * time.Millisecond, stopped: time.Second, resumes: 2 * time.Second, started: time.Now(), perPartition: map[uint32]int{}}
		load := Load{Partitions: 1, Rate: 100, Records: 1, Bytes: 10}
		all, _, _ := due(load, 0, 4*time.Second)
		_, waits, _ := due(load, time.Second, 2*time.Second)
		got := newGenerator(l, load, 0, 4*time.Second).run(t.Context())
		slow := 0
		for q := range all {
			if got.Latency.Quantile((float64(q)+0.5)/float64(all)) > 20*time.Millisecond {
				slow++
			}
		}
		// Those of the last 10 ms wait no longer than any other.
		if slow > waits || slow < waits-5 || got.Latency.Max() < 900*time.Millisecond {
			t.Fatalf("%d of %d appends were slow, %d came while it stood still, the slowest took %v", slow, all, waits, got.Latency.Max())
		}
	})
}

func TestFailuresAreNamedAndTheirClientIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gone := errors.New("gone")
		l := &slowLog{takes: time.Millisecond, started: time.Now(), perPartition: map[uint32]int{}, fail: func(n int) error {
			if n%10 == 0 {
				return gone
			}
			return nil
		}}
		load := Load{Partitions: 1, Rate: 100, Records: 1, Bytes: 10}
		all, _, _ := due(load, 0, time.Second)
		got := newGenerator(l, load, 0, time.Second).run(t.Context())
		lost := uint64(all / 10)
		if got.Due != uint64(all) || got.Acked != uint64(all)-lost || got.Failed["gone"] != lost || got.Latency.Count() != got.Acked || l.clients < int(lost) || l.clients > int(lost)+5 {
			t.Fatalf("%+v with %d clients", got, l.clients)
		}
	})
}

func TestACutRunEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &slowLog{takes: time.Hour, started: time.Now(), perPartition: map[uint32]int{}}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		newGenerator(l, Load{Partitions: 2, Rate: 100, Records: 1, Bytes: 10}, 0, time.Hour).run(ctx)
		if took := time.Since(l.started); took != time.Second {
			t.Fatalf("it ended after %v", took)
		}
	})
}
