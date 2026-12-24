package simreal

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/profiles"
)

func scenario(t *testing.T, id string) sim.Scenario {
	t.Helper()
	sc, ok := sim.Lookup(id)
	if !ok {
		t.Fatal(id)
	}
	return sc
}

func inMemory(string) func(context.Context) (store.Store, error) {
	m := memory.New(memory.Config{})
	return func(context.Context) (store.Store, error) { return m, nil }
}

func calibration(t *testing.T) *sim.Calibration {
	t.Helper()
	raw, err := profiles.Calibration("minio")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := sim.ParseCalibration(raw)
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

func TestBothSidesRunTheSameWorkload(t *testing.T) {
	for _, id := range []string{"SC-01", "SC-09"} {
		t.Run(id, func(t *testing.T) {
			t.Parallel()
			row, err := Compare(t.Context(), scenario(t, id), calibration(t), 2, 1, inMemory)
			if err != nil {
				t.Fatal(err)
			}
			for name, s := range map[string]Side{"simulator": row.Sim, "real": row.Real} {
				if s.Acked == 0 || len(s.Acks) != s.Acked || s.Commits == 0 || s.Commits > s.Acked+20 || s.Sent.Put < uint64(s.Commits) || s.Sent.Get == 0 || s.Took <= 0 {
					t.Errorf("%s: %+v", name, s)
				}
			}
		})
	}
}

func TestAWorkloadAsksForNothingAgentsCannotDo(t *testing.T) {
	sizes := map[uint32]bool{}
	for seed := range uint64(30) {
		cfg := Workload(scenario(t, "SC-09"), seed, 3)
		top := cfg.Topics[0]
		sizes[top.CGSize] = true
		if top.Partitions == 0 || top.Partitions%top.CGSize != 0 || cfg.Slow != (sim.SlowNodes{}) || cfg.Batches[1] != 3*scenario(t, "SC-09").Build(seed).Batches[1] {
			t.Fatalf("seed %d: %+v", seed, cfg)
		}
	}
	if !sizes[1] || !sizes[2] {
		t.Fatalf("group sizes %v", sizes)
	}
}

// The simulated store and the shaper around a real one refuse the same
// requests when these arrive at the same times.
func TestTheShaperRefusesWhatTheSimulatorDoes(t *testing.T) {
	h := &shaper{quiet: time.Hour, faults: sim.StoreFaults{ThrottleRate: 10, Windows: []sim.Window{{Kind: sim.Spike, Until: time.Hour, Factor: 7}}}, start: time.Now(), buckets: map[string]*bucket{}, calm: map[store.Op]*calm{}}
	ok := 0
	for range 25 {
		f, in := h.admit(store.OpPut, "cg/orders-0/log/1.json")
		if f != 7 {
			t.Fatalf("spike of %d", f)
		}
		if in {
			ok++
		}
	}
	if _, in := h.admit(store.OpPut, "cg/orders-1/log/1.json"); !in {
		t.Error("another prefix has its own rate")
	}
	// A second may turn while this runs.
	if ok != 10 && ok != 20 {
		t.Errorf("%d of 25 requests went through at 10 a second", ok)
	}
	h.quiet = 0
	for range 25 {
		if f, in := h.admit(store.OpGet, "cg/orders-0/log/1.json"); f != 1 || !in {
			t.Fatal("a fault after the world went quiet")
		}
	}
	if u, _, refused := h.upTo(time.Hour); u.Put != 26 || refused != 25-ok {
		t.Errorf("%d put, %d refused", u.Put, refused)
	}
}

func TestASpikeMultipliesWhatRequestsTakeInCalmTimes(t *testing.T) {
	h := &shaper{quiet: time.Hour, start: time.Now(), buckets: map[string]*bucket{}, calm: map[store.Op]*calm{}}
	s := &shaped{sh: h}
	get := func(takes time.Duration) time.Duration {
		start := time.Now()
		s.do(t.Context(), store.OpGet, "x", func() store.Result { time.Sleep(takes); return store.Result{Outcome: store.OK} })
		return time.Since(start)
	}
	for range 5 {
		get(10 * time.Millisecond)
	}
	h.faults.Windows = []sim.Window{{Kind: sim.Spike, Until: time.Hour, Factor: 5}}
	if took := get(30 * time.Millisecond); took < 70*time.Millisecond || took > 140*time.Millisecond {
		t.Errorf("30ms and four times 10ms took %v", took)
	}
}

func TestTheReportSaysWhatIsOff(t *testing.T) {
	side := func(ack time.Duration, commits int) Side {
		return Side{Batches: 2, Acked: 2, Acks: []time.Duration{ack, ack}, Commits: commits, Sent: store.Usage{Put: 10, Get: 5}, Took: time.Second}
	}
	near := Row{ID: "SC-01", Name: "a", Sim: side(4*time.Millisecond, 10), Real: side(7*time.Millisecond, 9)}
	far := Row{ID: "SC-02", Name: "b", Sim: side(4*time.Millisecond, 10), Real: side(9*time.Millisecond, 10)}
	if !near.Close() || far.Close() {
		t.Errorf("near %v, far %v", near.Close(), far.Close())
	}
	if (Row{Sim: Side{}, Real: near.Real}).Close() {
		t.Error("a side that did nothing agrees")
	}
	var b bytes.Buffer
	Write(&b, calibration(t), "a laptop", 2, 20, []Row{near, far})
	for _, want := range []string{"| wait for an ack, median | 4.0 ms | 7.0 ms | 1.75 | agrees |", "| wait for an ack, median | 4.0 ms | 9.0 ms | 2.25 | **off** |", "| requests refused with 503 | 0 | 0 |  |  |"} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("no %q in\n%s", want, b.String())
		}
	}
}
