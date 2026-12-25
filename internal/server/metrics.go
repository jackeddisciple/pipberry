package server

import (
	"time"

	"github.com/jackeddisciple/pipberry/internal/metrics"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Requests are the metrics of what went to the store: how many requests,
// and what they cost at the list prices of each provider, whoever got them.
func Requests(t *store.Tally, lists ...*store.Profile) metrics.Source {
	return func(w *metrics.Writer) {
		const requests, size, usd = "pipberry_store_requests_total", "pipberry_store_bytes_total", "pipberry_estimated_cost_usd_total"
		w.Counter(requests, "Requests sent to the store, retries included.")
		t.Each(func(op store.Op, k store.Kind, o store.Outcome, n uint64) {
			w.Sample(requests, float64(n), "op", op.String(), "outcome", o.String(), "prefix_class", k.String(), "billing_class", op.Class().String())
		})
		w.Counter(size, "Object bytes sent to the store and received from it.")
		t.EachBytes(func(op store.Op, k store.Kind, n uint64) {
			w.Sample(size, float64(n), "op", op.String(), "prefix_class", k.String())
		})
		w.Counter(usd, "What those requests cost at list prices, before any free tier.")
		used := t.Usage()
		for _, p := range lists {
			if p.Prices == nil {
				continue
			}
			for _, op := range store.Ops() {
				w.Sample(usd, float64(used.Count(op))*p.Prices.PerMillion(op.Class())/1e6, "op", op.String(), "provider", p.Provider)
			}
		}
	}
}

// StoreTimes is how long the store took to answer, by what it was asked.
type StoreTimes struct {
	took map[storeCall]*metrics.Histogram
}

type storeCall struct {
	op   store.Op
	kind store.Kind
}

func NewStoreTimes() *StoreTimes {
	t := &StoreTimes{took: map[storeCall]*metrics.Histogram{}}
	for _, op := range store.Ops() {
		for _, k := range store.Kinds() {
			t.took[storeCall{op, k}] = metrics.NewHistogram(storeBounds...)
		}
	}
	return t
}

var storeBounds = []time.Duration{
	5 * time.Millisecond, 10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond,
	250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2500 * time.Millisecond, 5 * time.Second,
}

func (t *StoreTimes) Observe(x store.Exchange) {
	if h := t.took[storeCall{x.Op, x.Kind}]; h != nil {
		h.Observe(x.Took)
	}
}

func (t *StoreTimes) Metrics(w *metrics.Writer) {
	const name = "pipberry_store_latency_seconds"
	w.Histogram(name, "Time until the store began to answer a request, or until it was given up.")
	for _, op := range store.Ops() {
		for _, k := range store.Kinds() {
			if h := t.took[storeCall{op, k}]; h.Count() > 0 {
				w.Distribution(name, h, "op", op.String(), "prefix_class", k.String())
			}
		}
	}
}

// Capped is a budget that knows how much of it is used.
type Capped interface {
	Used(c store.Class) (share float64, capped bool)
}

// BudgetUse is the metric of how much of a run's caps and of the month's
// limit is gone. Either may be nil.
func BudgetUse(provider string, run, month Capped) metrics.Source {
	return func(w *metrics.Writer) {
		const name = "pipberry_budget_used_ratio"
		w.Gauge(name, "Share of the request budget that is used up.")
		for _, by := range []struct {
			window string
			budget Capped
		}{{"run", run}, {"month", month}} {
			if by.budget == nil {
				continue
			}
			for _, c := range []store.Class{store.ClassA, store.ClassB} {
				if share, capped := by.budget.Used(c); capped {
					w.Sample(name, share, "provider", provider, "billing_class", c.String(), "window", by.window)
				}
			}
		}
	}
}
