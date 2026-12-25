package bench

import (
	"errors"
	"fmt"
	"html"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// Chart draws medians of a result as columns.
type Chart struct {
	Title string `yaml:"title" json:"title"`
	// X is the axis along the bottom.
	X string `yaml:"x" json:"x"`
	// Y is what the table shows too. Each of several is a series, or if By
	// names an axis each of its values. By system compares what several
	// logs made of the same plan.
	Y  []string `yaml:"y" json:"y"`
	By string   `yaml:"by" json:"by,omitempty"`
	// At picks one value of every other axis.
	At map[string]string `yaml:"at" json:"at,omitempty"`
}

const bySystem = "system"

// check finds out whether the chart fits the points of a plan.
func (c Chart) check(axes []string, points []Point) error {
	rest := slices.DeleteFunc(slices.Clone(axes), func(a string) bool { return a == c.X || a == c.By })
	switch {
	case c.Title == "" || len(c.Y) == 0 || c.By != "" && len(c.Y) > 1:
		return errors.New("a chart needs a title and what to draw, which is one thing if it is split by another")
	case !slices.Contains(axes, c.X) || c.By != "" && c.By != bySystem && !slices.Contains(axes, c.By):
		return fmt.Errorf("%s: x and by are axes of the plan", c.Title)
	}
	for _, a := range rest {
		if c.At[a] == "" {
			return fmt.Errorf("%s: at does not say which %s", c.Title, a)
		}
	}
	if !slices.ContainsFunc(points, func(p Point) bool { return c.shows(axes, &p) }) {
		return fmt.Errorf("%s: there is no point like that", c.Title)
	}
	_, err := shown(c.Y, nil)
	return err
}

func (c Chart) shows(axes []string, p *Point) bool {
	for i, a := range axes {
		if want, fixed := c.At[a]; fixed && p.Values[i] != want {
			return false
		}
	}
	return true
}

// series are columns of one color, one for each place along the bottom.
type series struct {
	name   string
	values map[string]float64
}

func (c Chart) data(results []*Result, prices []*store.Profile) (places []string, all []series, unit column, err error) {
	cols, err := shown(c.Y, prices)
	if err != nil || len(cols) == 0 {
		return nil, nil, unit, errors.Join(err, fmt.Errorf("%s: nothing to draw", c.Title))
	}
	add := func(name, place string, v float64) {
		i := slices.IndexFunc(all, func(s series) bool { return s.name == name })
		if i < 0 {
			i = len(all)
			all = append(all, series{name, map[string]float64{}})
		}
		all[i].values[place] = v
		if !slices.Contains(places, place) {
			places = append(places, place)
		}
	}
	for _, r := range results {
		for i := range r.Points {
			p := &r.Points[i]
			if !c.shows(r.Axes, &p.Point) {
				continue
			}
			place := p.Values[slices.Index(r.Axes, c.X)]
			for _, col := range cols {
				v := col.values(p)
				if len(v) == 0 {
					continue
				}
				name := col.head
				switch {
				case c.By == bySystem:
					name = r.Environment.Engine
				case c.By != "":
					name = p.Values[slices.Index(r.Axes, c.By)]
				}
				add(name, place, median(v))
			}
		}
	}
	if len(all) == 0 {
		return nil, nil, unit, fmt.Errorf("%s: nothing was measured", c.Title)
	}
	return places, all, cols[0], nil
}

const (
	chartWidth, plotTop, plotHeight = 760.0, 78.0, 200.0
	plotLeft, plotRight             = 64.0, 744.0
	thickest, between               = 24.0, 2.0
)

// The colors are told apart with any kind of color vision, next to each
// other and on both backgrounds.
const chartStyle = `text{font:12px system-ui,sans-serif;fill:#666}.t{font-size:15px;font-weight:600;fill:#191919}.v{font-size:11px;fill:#191919}` +
	`.b{fill:#fff}.g{stroke:#e7e7e7}.o{stroke:#c2c2c2}.s0{fill:#257de0}.s1{fill:#f47230}.s2{fill:#00b894}.s3{fill:#f2a600}` +
	`@media(prefers-color-scheme:dark){text{fill:#9c9c9c}.t,.v{fill:#efefef}.b{fill:#191919}.g{stroke:#303030}.o{stroke:#474747}` +
	`.s0{fill:#338ced}.s1{fill:#e76624}.s2{fill:#00a888}.s3{fill:#d28e05}}`

// SVG draws the chart. It adapts to a dark page.
func (c Chart) SVG(results []*Result, prices []*store.Profile) (string, error) {
	places, all, unit, err := c.data(results, prices)
	if err != nil {
		return "", err
	}
	if len(all) > 4 {
		return "", fmt.Errorf("%s: %d series are more than one can tell apart", c.Title, len(all))
	}
	top := 0.0
	for _, s := range all {
		for _, v := range s.values {
			top = max(top, v)
		}
	}
	step := tick(top)
	top = math.Ceil(top/step) * step
	y := func(v float64) float64 { return plotTop + plotHeight*(1-v/top) }

	var b strings.Builder
	height := plotTop + plotHeight + 34
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %.0f %.0f" role="img" aria-label="%s"><style>%s</style>`+"\n", chartWidth, height, html.EscapeString(c.Title), chartStyle)
	fmt.Fprintf(&b, `<rect class="b" width="%.0f" height="%.0f" rx="6"/><text class="t" x="16" y="26">%s</text>`+"\n", chartWidth, height, html.EscapeString(c.Title))
	if len(all) > 1 {
		x := 16.0
		for i, s := range all {
			fmt.Fprintf(&b, `<rect class="s%d" x="%.0f" y="40" width="10" height="10" rx="2"/><text x="%.0f" y="49.5">%s</text>`+"\n", i, x, x+15, html.EscapeString(s.name))
			x += 15 + 6.7*float64(utf8.RuneCountInString(s.name)) + 18
		}
	}
	for v := 0.0; v <= top+step/2; v += step {
		class := "g"
		if v == 0 {
			class = "o"
		}
		fmt.Fprintf(&b, `<path class="%s" d="M%.0f %.1fH%.0f"/><text x="%.0f" y="%.1f" text-anchor="end">%s</text>`+"\n", class, plotLeft, y(v), plotRight, plotLeft-8, y(v)+4, html.EscapeString(strings.Replace(unit.text(v), figure(v), mark(v), 1)))
	}
	slot := (plotRight - plotLeft) / float64(len(places))
	thick := min(thickest, (slot*0.8-between*float64(len(all)-1))/float64(len(all)))
	// A number on every column is only readable if there is room for it.
	numbers := thick+between >= 26 || len(all) == 1 && slot > 50
	for i, place := range places {
		middle := plotLeft + slot*(float64(i)+0.5)
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" text-anchor="middle">%s</text>`+"\n", middle, plotTop+plotHeight+20, html.EscapeString(place))
		x := middle - (thick*float64(len(all))+between*float64(len(all)-1))/2
		for n, s := range all {
			v, ok := s.values[place]
			if ok {
				fmt.Fprintf(&b, `<path class="s%d" d="%s"/>`, n, bar(x, y(v), thick, y(0)))
				if numbers {
					fmt.Fprintf(&b, `<text class="v" x="%.1f" y="%.1f" text-anchor="middle">%s</text>`, x+thick/2, y(v)-5, html.EscapeString(brief(v)))
				}
				b.WriteByte('\n')
			}
			x += thick + between
		}
	}
	b.WriteString("</svg>\n")
	return b.String(), nil
}

// brief is a figure that fits above a column. The table has all of it.
func brief(v float64) string {
	switch {
	case v >= 999_500:
		return strings.TrimSuffix(strconv.FormatFloat(v/1e6, 'f', 1, 64), ".0") + "M"
	case v >= 10_000:
		return strconv.FormatFloat(v/1e3, 'f', 0, 64) + "k"
	}
	return figure(v)
}

// mark is a figure on the axis, where all of them are round.
func mark(v float64) string {
	s := brief(v)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	}
	return s
}

// bar is a column with round corners at its data end.
func bar(x, top, wide, base float64) string {
	r := min(4, wide/2, base-top)
	return fmt.Sprintf("M%.1f %.1fV%.1fq0 -%.1f %.1f -%.1fh%.1fq%.1f 0 %.1f %.1fV%.1fz", x, base, top+r, r, r, r, wide-2*r, r, r, r, base)
}

// tick is a round step that takes three to six to the top.
func tick(top float64) float64 {
	if !(top > 0) {
		return 1
	}
	unit := math.Pow(10, math.Floor(math.Log10(top/3)))
	for _, m := range []float64{1, 2, 2.5, 5, 10} {
		if top/(unit*m) <= 5 {
			return unit * m
		}
	}
	return unit * 10
}
