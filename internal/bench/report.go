package bench

import (
	"fmt"
	"maps"
	"math"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// column is a number each run of a point has.
type column struct {
	head string
	of   func(p *PointResult, r *Run) float64
	text func(float64) string
}

// Columns are the names a plan can show, next to cost, which is a column for
// each provider with prices.
func Columns() []string { return append(slices.Sorted(maps.Keys(columns)), "cost") }

var columns = map[string]column{
	"mib":     {"MiB/s", func(p *PointResult, r *Run) float64 { return r.gib(p) * 1024 / r.Seconds }, figure},
	"core":    {"MiB/s per core", func(p *PointResult, r *Run) float64 { return r.gib(p) * 1024 / r.CPUSeconds }, figure},
	"acked":   {"committed", func(_ *PointResult, r *Run) float64 { return share(float64(r.Acked), float64(r.Due)) }, percent},
	"p50":     quantile("p50", 0.5),
	"p95":     quantile("p95", 0.95),
	"p99":     quantile("p99", 0.99),
	"p999":    quantile("p99.9", 0.999),
	"max":     {"slowest", func(_ *PointResult, r *Run) float64 { return ms(r.Latency.Max()) }, milliseconds},
	"commits": {"commits/s per group", func(p *PointResult, r *Run) float64 { return r.Sent["put commit"] / r.Seconds / float64(p.Groups()) }, figure},
	"counted": {"requests/s", func(_ *PointResult, r *Run) float64 { return r.requests() / r.Seconds }, figure},
	"model":   {"model", func(p *PointResult, _ *Run) float64 { return p.model() }, figure},
	"off":     {"counted against model", func(p *PointResult, r *Run) float64 { return 100 * p.Off(r) }, signed},
	"puts":    {"PUT per GiB", func(p *PointResult, r *Run) float64 { return r.op("put") / r.gib(p) }, figure},
	"gets":    {"GET per GiB", func(p *PointResult, r *Run) float64 { return r.op("get") / r.gib(p) }, figure},
	"each":    {"GETs each", func(_ *PointResult, r *Run) float64 { return r.op("get") / float64(r.Acked) }, figure},
	"hits":    {"cache hits", func(_ *PointResult, r *Run) float64 { return share(r.Hits, r.Hits+r.Misses) }, percent},
	"read":    {"bytes read per byte asked for", func(_ *PointResult, r *Run) float64 { return r.read() / float64(r.Delivered) }, figure},
	"lost":    {"commits without an answer", func(_ *PointResult, r *Run) float64 { return share(r.Unclear["put commit"], r.Sent["put commit"]) }, percent},
	"settled": {"commits read back", func(_ *PointResult, r *Run) float64 { return share(r.Sent["get commit"], r.Sent["put commit"]) }, percent},
	"crashes": {"crashes", func(_ *PointResult, r *Run) float64 { return float64(r.Crashes) }, figure},
	"gap":     {"no commits for", func(_ *PointResult, r *Run) float64 { return r.gap(0.5) }, milliseconds},
	"longest": {"at most for", func(_ *PointResult, r *Run) float64 { return r.gap(1) }, milliseconds},
	"cores":   {"cores used", func(_ *PointResult, r *Run) float64 { return r.CPUSeconds / r.Seconds }, figure},
	"memory":  {"memory of an agent", func(_ *PointResult, r *Run) float64 { return r.MaxMemory / (1 << 20) }, func(v float64) string { return figure(v) + " MiB" }},
}

func quantile(name string, q float64) column {
	return column{name, func(_ *PointResult, r *Run) float64 {
		if r.Latency.Count() == 0 {
			return math.NaN()
		}
		return ms(r.Latency.Quantile(q))
	}, milliseconds}
}

func share(part, all float64) float64 { return 100 * part / all }

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func milliseconds(v float64) string { return figure(v) + " ms" }

func percent(v float64) string { return strconv.FormatFloat(v, 'f', 2, 64) + "%" }

func signed(v float64) string { return strconv.FormatFloat(v, 'f', 1, 64) + "%" }

// figure writes three significant digits, and whole numbers from 100 on.
func figure(v float64) string {
	if v == 0 || math.Abs(v) >= 100 {
		s := strconv.FormatFloat(v, 'f', 0, 64)
		for i := len(s) - 3; i > 0 && math.Abs(v) >= 10_000 && s[i-1] != '-'; i -= 3 {
			s = s[:i] + "," + s[i:]
		}
		return s
	}
	return strconv.FormatFloat(v, 'f', max(0, 2-int(math.Floor(math.Log10(math.Abs(v))))), 64)
}

// gib is how much was committed while requests were counted, or delivered.
func (r *Run) gib(p *PointResult) float64 {
	if p.Do != Append {
		return float64(r.Delivered) / (1 << 30)
	}
	return float64(r.Done) * float64(p.Records) * float64(p.Bytes) / (1 << 30)
}

// read is how many bytes the agents got from the store.
func (r *Run) read() float64 {
	var n float64
	for what, bytes := range r.Bytes {
		if strings.HasPrefix(what, "get ") {
			n += bytes
		}
	}
	return n
}

func (r *Run) gap(q float64) float64 {
	if r.Gaps == nil {
		return math.NaN()
	}
	return ms(r.Gaps.Quantile(q))
}

func (r *Run) op(name string) float64 { return Totals{Sent: r.Sent}.Op(name) }

func (r *Run) requests() float64 { return r.op("put") + r.op("list") + r.op("get") }

// Off is how far what was counted is from the model, as a share of it.
// Deletes cost nothing and are left out.
func (p *PointResult) Off(r *Run) float64 { return r.requests()/(p.model()*r.Seconds) - 1 }

// model is in requests a second. There is none for anything but appends to
// pipberry.
func (p *PointResult) model() float64 {
	if r := p.Model.ClassA() + p.Model.ClassB(); r > 0 && p.Do == Append {
		return r
	}
	return math.NaN()
}

// usd is what the requests for a GiB cost at the list price.
func usd(prices *store.Profile) column {
	return column{"$ per GiB on " + prices.Provider, func(p *PointResult, r *Run) float64 {
		a, b := r.op("put")+r.op("list"), r.op("get")
		return (a*prices.Prices.ClassAPerMillionUSD + b*prices.Prices.ClassBPerMillionUSD) / 1e6 / r.gib(p)
	}, func(v float64) string { return "$" + figure(v) }}
}

func shown(names []string, prices []*store.Profile) ([]column, error) {
	var out []column
	for _, n := range names {
		if n == "cost" {
			for _, p := range prices {
				if p.Prices != nil {
					out = append(out, usd(p))
				}
			}
			continue
		}
		c, ok := columns[n]
		if !ok {
			return nil, fmt.Errorf("nothing to show is called %s, only %s", n, strings.Join(Columns(), ", "))
		}
		out = append(out, c)
	}
	return out, nil
}

// cell is the median over the runs, with the range unless all are the same.
func (c column) cell(p *PointResult) string {
	v := c.values(p)
	if len(v) == 0 {
		return "-"
	}
	low, high := c.text(v[0]), c.text(v[len(v)-1])
	if low == high {
		return low
	}
	unit := func(s string) string { return strings.TrimSuffix(strings.TrimSuffix(s, " ms"), " MiB") }
	return fmt.Sprintf("%s (%s to %s)", c.text(median(v)), unit(low), unit(high))
}

// values has the number of each run that has one, in order of size.
func (c column) values(p *PointResult) []float64 {
	var v []float64
	for _, r := range p.Runs {
		if x := c.of(p, r); !math.IsNaN(x) && !math.IsInf(x, 0) {
			v = append(v, x)
		}
	}
	slices.Sort(v)
	return v
}

func median(sorted []float64) float64 {
	n := len(sorted)
	return (sorted[(n-1)/2] + sorted[n/2]) / 2
}

// Table shows the points of a result in Markdown that also reads well as it
// is.
func (r *Result) Table(prices []*store.Profile) (string, error) {
	cols, err := shown(r.Show, prices)
	if err != nil {
		return "", err
	}
	rows := [][]string{slices.Clone(r.Axes)}
	for _, c := range cols {
		rows[0] = append(rows[0], c.head)
	}
	for i := range r.Points {
		p := &r.Points[i]
		if len(p.Runs) == 0 {
			continue
		}
		row := slices.Clone(p.Values)
		for _, c := range cols {
			row = append(row, c.cell(p))
		}
		rows = append(rows, row)
	}
	return grid(rows), nil
}

func grid(rows [][]string) string {
	wide := make([]int, len(rows[0]))
	for _, row := range rows {
		for i, c := range row {
			wide[i] = max(wide[i], utf8.RuneCountInString(c), 3)
		}
	}
	var b strings.Builder
	line := func(cell func(i int) string) {
		for i := range wide {
			b.WriteString("| " + cell(i) + " ")
		}
		b.WriteString("|\n")
	}
	for n, row := range rows {
		line(func(i int) string { return row[i] + strings.Repeat(" ", wide[i]-utf8.RuneCountInString(row[i])) })
		if n == 0 {
			line(func(i int) string { return strings.Repeat("-", wide[i]) })
		}
	}
	return b.String()
}

// Conditions says where and how a result came about.
func (r *Result) Conditions() string {
	e := r.Environment
	machine := fmt.Sprintf("%d cores", e.Cores)
	if e.Machine != "" {
		machine = e.Machine + ", " + machine
	}
	if e.Memory > 0 {
		machine += fmt.Sprintf(", %s GiB", figure(e.Memory))
	}
	where := e.Store
	if e.Where != "" {
		where += " (" + e.Where + ")"
	}
	runs, cut := 0, 0
	for _, p := range r.Points {
		runs = max(runs, len(p.Runs))
	}
	for _, p := range r.Points {
		if len(p.Runs) < runs {
			cut++
		}
	}
	times := fmt.Sprintf("%d runs", runs)
	if runs == 1 {
		times = "1 run"
	}
	text := fmt.Sprintf("%s, %s on %s. Load on %s, round trip %s. %s of %v a point after %v of warmup",
		r.Started.Format(time.DateOnly), e.Engine, where, machine, short(e.RoundTrip.D()), times, r.Measure, r.Warmup)
	if off, of := r.spread(); of != "" {
		text += fmt.Sprintf(", the median and the range. A run is at most %.1f%% off the median %s", 100*off, of)
	}
	if cut > 0 {
		text += fmt.Sprintf(". Stopped early: %d of %d points did not get all runs", cut, len(r.Points))
	}
	return text + "."
}

// spread is how far a run is off the median of its point at most, in how long
// things took or else how much was read.
func (r *Result) spread() (off float64, of string) {
	for _, name := range []string{"p50", "mib"} {
		c := columns[name]
		for i := range r.Points {
			if v := c.values(&r.Points[i]); len(v) > 1 {
				m := median(v)
				off, of = max(off, v[len(v)-1]/m-1, 1-v[0]/m), c.head
			}
		}
		if of != "" {
			break
		}
	}
	return off, of
}

func short(d time.Duration) string { return milliseconds(ms(d)) }

// Report is a document and the charts it shows, by the name of their files.
type Report struct {
	Text   string
	Charts map[string]string
}

// NewReport describes all results. Its charts are below dir.
func NewReport(results []*Result, prices []*store.Profile, how, dir string) (*Report, error) {
	rep := &Report{Charts: map[string]string{}}
	var b strings.Builder
	b.WriteString("# Benchmarks\n\n" + how + "\n")
	for len(results) > 0 {
		first := results[0]
		n := 1
		for n < len(results) && results[n].ID == first.ID && results[n].Plan == first.Plan {
			n++
		}
		same := results[:n]
		results = results[n:]
		fmt.Fprintf(&b, "\n## %s %s\n", first.ID, first.Title)
		if first.About != "" {
			b.WriteString("\n" + first.About + "\n")
		}
		for i, c := range first.Charts {
			svg, err := c.SVG(same, prices)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", first.ID, err)
			}
			name := fmt.Sprintf("%s-%d.svg", first.Plan, i+1)
			rep.Charts[name] = svg
			fmt.Fprintf(&b, "\n![%s](%s)\n", c.Title, path.Join(dir, name))
		}
		for _, r := range same {
			t, err := r.Table(prices)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", r.ID, err)
			}
			fmt.Fprintf(&b, "\n%s\n\n%s", r.Conditions(), t)
		}
	}
	rep.Text = b.String()
	return rep, nil
}
