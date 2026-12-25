package bench

import (
	"fmt"
	"html"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Line is one series over time. A value that is not a number is a gap.
type Line struct {
	Name   string
	Values []float64
}

// Lines draws up to four series over the hours they were taken at, in the
// style of the other charts.
func Lines(title string, hours []float64, all []Line, format func(float64) string) (string, error) {
	if len(hours) < 2 || len(all) == 0 || len(all) > 4 {
		return "", fmt.Errorf("%s: %d series of %d points", title, len(all), len(hours))
	}
	top := 0.0
	for _, l := range all {
		if len(l.Values) != len(hours) {
			return "", fmt.Errorf("%s: %s has %d points of %d", title, l.Name, len(l.Values), len(hours))
		}
		for _, v := range l.Values {
			if v > top {
				top = v
			}
		}
	}
	step := tick(top)
	top = math.Ceil(top/step) * step
	last := hours[len(hours)-1]
	x := func(h float64) float64 { return plotLeft + (plotRight-plotLeft)*h/last }
	y := func(v float64) float64 { return plotTop + plotHeight*(1-v/top) }

	var b strings.Builder
	height := plotTop + plotHeight + 34
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %.0f %.0f" role="img" aria-label="%s"><style>%s%s</style>`+"\n", chartWidth, height, html.EscapeString(title), chartStyle, lineStyle)
	fmt.Fprintf(&b, `<rect class="b" width="%.0f" height="%.0f" rx="6"/><text class="t" x="16" y="26">%s</text>`+"\n", chartWidth, height, html.EscapeString(title))
	if at := 16.0; len(all) > 1 {
		for i, l := range all {
			fmt.Fprintf(&b, `<rect class="s%d" x="%.0f" y="44" width="14" height="3" rx="1.5"/><text x="%.0f" y="49.5">%s</text>`+"\n", i, at, at+19, html.EscapeString(l.Name))
			at += 19 + 6.7*float64(utf8.RuneCountInString(l.Name)) + 18
		}
	}
	for v := 0.0; v <= top+step/2; v += step {
		class := "g"
		if v == 0 {
			class = "o"
		}
		fmt.Fprintf(&b, `<path class="%s" d="M%.0f %.1fH%.0f"/><text x="%.0f" y="%.1f" text-anchor="end">%s</text>`+"\n", class, plotLeft, y(v), plotRight, plotLeft-8, y(v)+4, html.EscapeString(format(v)))
	}
	for h, every := 0.0, hourly(last); h <= last*1.001; h += every {
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" text-anchor="middle">%s h</text>`+"\n", x(h), plotTop+plotHeight+20, strconv.FormatFloat(h, 'g', 3, 64))
	}
	// The first is the one to look at, so it is on top.
	for i := len(all) - 1; i >= 0; i-- {
		fmt.Fprintf(&b, `<path class="l l%d" d="%s"/>`+"\n", i, stroke(hours, all[i].Values, x, y))
	}
	b.WriteString("</svg>\n")
	return b.String(), nil
}

const lineStyle = `.l{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}.l0{stroke:#257de0}.l1{stroke:#f47230}.l2{stroke:#00b894}.l3{stroke:#f2a600}` +
	`@media(prefers-color-scheme:dark){.l0{stroke:#338ced}.l1{stroke:#e76624}.l2{stroke:#00a888}.l3{stroke:#d28e05}}`

// hourly is a step that a day is a multiple of.
func hourly(last float64) float64 {
	for _, step := range []float64{1, 2, 3, 4, 6, 12, 24} {
		if last >= step && last/step <= 8 {
			return step
		}
	}
	return tick(last)
}

func stroke(hours, values []float64, x, y func(float64) float64) string {
	var b strings.Builder
	down := false
	for i, v := range values {
		if math.IsNaN(v) {
			down = false
			continue
		}
		op := "M"
		if down {
			op = "L"
		}
		fmt.Fprintf(&b, "%s%.1f %.1f", op, x(hours[i]), y(v))
		down = true
	}
	return b.String()
}
