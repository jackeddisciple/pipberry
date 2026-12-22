package sim

import (
	"bytes"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
)

var measured = Calibration{
	Provider: "somewhere", SuiteRevision: "abc1234", Date: "2026-12-23", Samples: 1000,
	Store: MeasuredSpec{
		Get:    Micros{500, 600, 700, 1000, 1500, 2000, 3000, 9000, 40000, 90000},
		Put:    Micros{900, 1000, 1200, 2000, 2500, 4000, 6000, 20000, 60000, 100000},
		List:   Micros{800, 900, 1000, 1300, 1600, 2000, 2500, 5000, 9000, 10000},
		PerMiB: 4000,
	},
}

func TestMeasuredLatencyComesBackWithItsTail(t *testing.T) {
	l := Latency{Measured: measured.Store.Put.quantiles()}
	s := NewEntropy(1).Stream("t")
	const n = 200_000
	got := make([]time.Duration, n)
	for i := range got {
		got[i] = l.Draw(s)
	}
	slices.Sort(got)
	for i, p := range Points[:len(Points)-1] {
		want := l.Measured[i]
		have := got[min(p*n/10000, n-1)]
		// The last thousandth has 200 draws in it.
		slack := want / 20
		if p > 9900 {
			slack = want / 5
		}
		if have < want-slack || have > want+slack {
			t.Errorf("quantile %d is %v, measured %v", p, have, want)
		}
	}
	if got[n-1] > l.Measured[len(Points)-1] {
		t.Errorf("%v is slower than anything measured", got[n-1])
	}
}

// A caller has to see the distribution that was measured, not one that lost
// its tail because each way of a request was drawn by itself.
func TestARoundTripIsOneDraw(t *testing.T) {
	cfg := DefaultStoreConfig()
	measured.Store.apply(&cfg)
	r := newRig(1, cfg)
	const n = 20_000
	var took []time.Duration
	for range n {
		start := r.s.Now()
		r.st.Do("a", core.StoreGet{Key: "missing"}, func(store.Result) { took = append(took, r.s.Now()-start) })
		r.s.Run(nil, Limits{})
	}
	slices.Sort(took)
	for q, want := range map[int]time.Duration{5000: time.Millisecond, 9900: 9 * time.Millisecond} {
		if got := took[q*n/10000]; got < want*8/10 || got > want*12/10 {
			t.Errorf("quantile %d of a round trip is %v, measured %v", q, got, want)
		}
	}
}

func TestACalibratedScenarioCarriesItsNumbers(t *testing.T) {
	throttled := measured
	throttled.Store.ThrottlePerS = 300
	for _, sc := range Scenarios() {
		fast, err := sc.Calibrated(&throttled)
		if err != nil {
			t.Fatalf("%s: %v", sc.ID, err)
		}
		if again, err := fast.Calibrated(&throttled); err != nil || !bytes.Equal(again.Source, fast.Source) {
			t.Errorf("%s: calibrating twice changes it: %v", sc.ID, err)
		}
		got, was := fast.Build(3), sc.Build(3)
		if got.Store.Put.Measured != throttled.Store.Put.quantiles() || got.Store.PerMiB != 4*time.Millisecond {
			t.Errorf("%s: %+v", sc.ID, got.Store)
		}
		wantRate := was.Store.Faults.ThrottleRate
		if !sc.Spec.Strict && wantRate == 0 {
			wantRate = 300
		}
		if got.Store.Faults.ThrottleRate != wantRate {
			t.Errorf("%s: throttled at %d, want %d", sc.ID, got.Store.Faults.ThrottleRate, wantRate)
		}
		// Nothing but the store changes.
		got.Store, was.Store = StoreConfig{}, StoreConfig{}
		if !reflect.DeepEqual(got, was) {
			t.Errorf("%s: more than the store changed\n%+v\n%+v", sc.ID, got, was)
		}
	}
	sc, _ := Lookup("SC-01")
	fast, err := sc.Calibrated(&throttled)
	if err != nil {
		t.Fatal(err)
	}
	a, b := fast.Run(1), fast.Run(1)
	if !a.OK() || a.TraceHash != b.TraceHash || a.TraceHash == sc.Run(1).TraceHash {
		t.Errorf("ok %v, traces %s and %s", a.OK(), a.TraceHash, b.TraceHash)
	}
}

func TestBadMeasurementsAreRefused(t *testing.T) {
	good := `
provider: x
suite_revision: abc1234
date: "2026-12-23"
samples: 10
store:
  get_us: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
  put_us: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
  list_us: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
  per_mib_us: 5
  throttle_per_s: 7
`
	if _, err := ParseCalibration([]byte(good)); err != nil {
		t.Fatal(err)
	}
	for want, change := range map[string][2]string{
		"there are 10 quantiles": {"get_us: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]", "get_us: [1, 2]"},
		"must rise":              {"put_us: [1, 2,", "put_us: [2, 1,"},
		"is all zero":            {"list_us: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]", "list_us: [0, 0, 0, 0, 0, 0, 0, 0, 0, 0]"},
		"per_mib_us -5":          {"per_mib_us: 5", "per_mib_us: -5"},
		"throttle_per_s":         {"throttle_per_s: 7", "throttle_per_s: -1"},
		"not found":              {"samples: 10", "sample: 10"},
	} {
		if _, err := ParseCalibration([]byte(strings.Replace(good, change[0], change[1], 1))); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want %q, got %v", want, err)
		}
	}
}
