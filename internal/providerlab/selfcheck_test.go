package providerlab

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func small() Params { return Params{Trials: 40, Writers: 8, Seed: 1} }

func runOn(t *testing.T, tgt Target, p Params, ids ...string) map[string]Result {
	t.Helper()
	suites, err := Select(ids)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]Result{}
	for _, s := range suites {
		out[s.ID] = Run(context.Background(), tgt, p, s, "lab")
	}
	return out
}

// The lab is worth something only if each broken store fails the suites
// that look at what it breaks, and no others.
func TestEveryBrokenStoreFailsItsSuitesAndNoOthers(t *testing.T) {
	// The same fault seen from another side: a create right behind another
	// one still races it, and a stale read hides the winner of a race.
	also := map[memory.Profile][]string{memory.NonatomicCreate: {"PL-02", "PL-07"}, memory.StaleGet: {"PL-01", "PL-01Q", "PL-02", "PL-03", "PL-07", "PL-08"}}
	for profile, broken := range map[memory.Profile][]string{
		memory.S3Strong:        nil,
		memory.NonatomicCreate: {"PL-01", "PL-01Q"},
		memory.StaleGet:        {"PL-04", "PL-05"},
		memory.ListLag:         {"PL-06"},
		memory.QuorumSkip:      {"PL-01Q"},
	} {
		t.Run(profile.String(), func(t *testing.T) {
			t.Parallel()
			var failed []string
			for id, r := range runOn(t, Simulated(profile, 7), small()) {
				switch r.Status {
				case Fail:
					failed = append(failed, id)
					if r.Violations == 0 || len(r.Messages) == 0 {
						t.Errorf("%s fails without saying why: %+v", id, r)
					}
				case Pass:
				default:
					t.Errorf("%s: %s %q", id, r.Status, r.Messages)
				}
			}
			slices.Sort(failed)
			failed = slices.DeleteFunc(failed, func(id string) bool { return slices.Contains(also[profile], id) })
			if !slices.Equal(failed, broken) {
				t.Errorf("fails %q, want %q", failed, broken)
			}
		})
	}
}

// A store that stops looking at conditions has to fail every suite that
// relies on one, the ones with faults on the wire included.
func TestAStoreThatIgnoresConditionsFails(t *testing.T) {
	tgt := Simulated(memory.QuorumSkip, 1)
	if err := tgt.Degrade(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	for id, r := range runOn(t, tgt, small(), "PL-01", "PL-02", "PL-03", "PL-07", "PL-08") {
		if r.Status != Fail {
			t.Errorf("%s: %s %v", id, r.Status, r.Counts)
		}
	}
}

func TestSuitesSendWhatTheyProject(t *testing.T) {
	for _, p := range []Params{small(), {Trials: 3, Writers: 2}, {Trials: 100, Writers: 5}} {
		tgt := Simulated(memory.S3Strong, 1)
		for id, r := range runOn(t, tgt, p) {
			if r.Status == Pass && r.Used != r.Projected {
				t.Errorf("%+v %s used %v, projected %v", p, id, r.Used, r.Projected)
			}
		}
	}
}

func TestABudgetEndsASuiteWithoutAPass(t *testing.T) {
	tgt := Simulated(memory.S3Strong, 1)
	inner := tgt.Open
	m := store.NewMeter(store.Budget{ClassA: 100})
	tgt.Meter = m
	tgt.Open = func(ctx context.Context, c ClientConfig) (Client, error) {
		s, err := inner(ctx, c)
		s.(*simClient).w.meter = m
		return s, err
	}
	r := runOn(t, tgt, small(), "PL-01")["PL-01"]
	if r.Status != Inconclusive || !strings.Contains(strings.Join(r.Messages, " "), "budget") || r.Used.Put != 100 {
		t.Fatalf("%+v", r)
	}
}

func TestAnInterruptedSuiteIsNotAPass(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, s := range Suites() {
		if r := Run(ctx, Simulated(memory.S3Strong, 1), small(), s, "lab"); r.Status != Inconclusive && r.Status != Skipped {
			t.Errorf("%s: %+v", s.ID, r)
		}
	}
}

// flaky answers a share of requests with an outcome that decides nothing,
// before or after applying them.
type flaky struct {
	Client
	n atomic.Int64
}

func (f *flaky) Put(ctx context.Context, req store.PutRequest) store.Result {
	switch f.n.Add(1) % 3 {
	case 0:
		return store.Result{Outcome: store.Throttled, Status: 503}
	case 1:
		f.Client.Put(ctx, req)
		return store.Result{Outcome: store.Ambiguous}
	}
	return f.Client.Put(ctx, req)
}

// Doubtful answers are part of life with a real store. They cost retries
// and change no verdict.
func TestUndecidedAnswersAreSettledNotJudged(t *testing.T) {
	tgt := Simulated(memory.S3Strong, 1)
	inner := tgt.Open
	tgt.Open = func(ctx context.Context, c ClientConfig) (Client, error) {
		s, err := inner(ctx, c)
		return &flaky{Client: s}, err
	}
	for id, r := range runOn(t, tgt, Params{Trials: 8, Writers: 3, Seed: 1}, "PL-01", "PL-03") {
		if r.Status != Pass || r.Counts["throttled"] == 0 || r.Counts["ambiguous"] == 0 {
			t.Errorf("%s: %+v", id, r)
		}
	}
}

func TestSelectAndParams(t *testing.T) {
	got, err := Select([]string{"PL-04", "PL-01"})
	if err != nil || !slices.Equal(IDs(got), []string{"PL-01", "PL-04"}) {
		t.Fatalf("%v %v", IDs(got), err)
	}
	if all, _ := Select([]string{"all"}); len(all) != len(Suites()) {
		t.Fatal("all is not all")
	}
	if _, err := Select([]string{"PL-99"}); err == nil || !strings.Contains(err.Error(), "PL-01, PL-01Q") {
		t.Fatal(err)
	}
	for _, p := range []Params{{}, {Trials: 1, Writers: 1}, {Trials: 1, Writers: 2, Ramp: -1}, {Trials: 1, Writers: 2, EndToEnd: 1 << 60}} {
		if p.Validate() == nil {
			t.Errorf("%+v is accepted", p)
		}
	}
	if err := DefaultParams().Validate(); err != nil {
		t.Fatal(err)
	}
}
