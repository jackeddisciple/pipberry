package providerlab

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func small() Params { return Params{Trials: 40, Writers: 8, Ramp: 100, Seed: 1} }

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
	t.Parallel()
	// The same fault seen from another side: a create right behind another
	// one still races it, and a stale read hides what the others wrote.
	also := map[memory.Profile][]string{
		memory.NonatomicCreate: {"PL-02", "PL-07", "PL-10"},
		memory.StaleGet:        {"PL-01", "PL-01Q", "PL-02", "PL-03", "PL-07", "PL-08", "PL-09", "PL-10", "PL-12", "PL-13", "PL-14"},
	}
	for profile, broken := range map[memory.Profile][]string{
		memory.S3Strong:        nil,
		memory.NonatomicCreate: {"PL-01", "PL-01Q", "PL-09"},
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
					// The chaos run fails a store of its own, elsewhere.
					if id != "PL-15" && !slices.Contains(also[profile], id) {
						t.Errorf("%s: %s %q", id, r.Status, r.Messages)
					}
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
	t.Parallel()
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

// odd is a store with one habit no memory profile has.
type odd struct {
	Client
	habit string
}

func (o *odd) Put(ctx context.Context, req store.PutRequest) store.Result {
	if o.habit == "ignores checksums" {
		req.SHA256 = [32]byte{}
	}
	return o.Client.Put(ctx, req)
}

func (o *odd) Get(ctx context.Context, req store.GetRequest) store.Result {
	r := o.Client.Get(ctx, req)
	if o.habit == "renames etags" {
		r.ETag = "W/" + r.ETag
	}
	return r
}

func (o *odd) CompleteUpload(ctx context.Context, key, upload string, etags []string) store.Result {
	if o.habit == "has no conditional completion" {
		return store.Result{Outcome: store.Fatal, Status: 501, Code: "NotImplemented"}
	}
	return o.Client.CompleteUpload(ctx, key, upload, etags)
}

func (o *odd) Delete(ctx context.Context, key string) store.Result {
	if o.habit == "forgets deletes" {
		return store.Result{Outcome: store.OK, Status: 204}
	}
	return o.Client.Delete(ctx, key)
}

func TestOddHabitsAreNoticed(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		habit, suite string
		want         Status
		says         string
	}{
		{"ignores checksums", "PL-12", Recorded, "accepted"},
		{"renames etags", "PL-13", Fail, "GET says"},
		{"has no conditional completion", "PL-09", Recorded, "unsupported: 501 NotImplemented"},
		{"has no conditional completion", "PL-13", Pass, "conditional completion unsupported"},
		{"forgets deletes", "PL-10", Fail, "the delete done, and it holds"},
	} {
		tgt := Simulated(memory.S3Strong, 1)
		inner := tgt.Open
		tgt.Open = func(ctx context.Context, cc ClientConfig) (Client, error) {
			s, err := inner(ctx, cc)
			return &odd{Client: s, habit: c.habit}, err
		}
		r := runOn(t, tgt, small(), c.suite)[c.suite]
		said := strings.Join(r.Messages, " ")
		for _, f := range r.Facts {
			said += " " + f
		}
		if r.Status != c.want || !strings.Contains(said, c.says) {
			t.Errorf("a store that %s: %s is %s, %q", c.habit, c.suite, r.Status, said)
		}
	}
}

func TestSuitesSendWhatTheyProject(t *testing.T) {
	t.Parallel()
	for _, p := range []Params{small(), {Trials: 3, Writers: 2}, {Trials: 100, Writers: 5, Ramp: 60}} {
		t.Run(fmt.Sprint(p.Trials), func(t *testing.T) {
			t.Parallel()
			for id, r := range runOn(t, Simulated(memory.S3Strong, 1), p) {
				if r.Status == Pass && r.Used != r.Projected {
					t.Errorf("%s used %v, projected %v", id, r.Used, r.Projected)
				}
			}
		})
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
	t.Parallel()
	for _, s := range Suites() {
		for _, after := range []time.Duration{0, 30 * time.Millisecond} {
			t.Run(fmt.Sprintf("%s after %v", s.ID, after), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), after)
				defer cancel()
				p := Params{Trials: 50_000, Writers: 8, Ramp: 10_000, Seed: 1}
				r := Run(ctx, Simulated(memory.S3Strong, 1), p, s, "lab")
				// A small suite may get everything done just in time.
				done := r.Status == Pass && r.Used == r.Projected
				if r.Status != Inconclusive && r.Status != Skipped && !done {
					t.Errorf("%s: %+v", s.ID, r)
				}
				if s.ID != "PL-08" && r.TookMs > 1000 {
					t.Errorf("%s went on for %dms", s.ID, r.TookMs)
				}
			})
		}
	}
}

// mute answers a share of reads with nothing.
type mute struct {
	Client
	n     atomic.Int64
	every int64
}

func (m *mute) Get(ctx context.Context, req store.GetRequest) store.Result {
	if m.n.Add(1)%m.every == 0 {
		return store.Result{Outcome: store.Ambiguous}
	}
	return m.Client.Get(ctx, req)
}

func TestTooManyUnansweredReadsAreNoPass(t *testing.T) {
	t.Parallel()
	for every, want := range map[int64]Status{3: Inconclusive, 30: Pass} {
		tgt := Simulated(memory.S3Strong, 1)
		inner := tgt.Open
		tgt.Open = func(ctx context.Context, c ClientConfig) (Client, error) {
			s, err := inner(ctx, c)
			return &mute{Client: s, every: every}, err
		}
		if r := runOn(t, tgt, Params{Trials: 200, Writers: 2}, "PL-04")["PL-04"]; r.Status != want || r.Counts["unanswered"] == 0 {
			t.Errorf("one read in %d unanswered: %+v", every, r)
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
	t.Parallel()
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
