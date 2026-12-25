package bench

import (
	"math"
	"strings"
	"testing"
)

func TestLines(t *testing.T) {
	svg, err := Lines("Memory & more", []float64{0, 6, 12, 18, 24}, []Line{
		{"a", []float64{1, 2, 3, 4, 90}}, {"b", []float64{10, math.NaN(), 30, 40, math.NaN()}},
	}, mark)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`aria-label="Memory &amp; more"`, `>100</text>`, `>0 h</text>`, `>3 h</text>`, `>24 h</text>`,
		// A gap ends a line, and another starts after it.
		`<path class="l l1" d="M64.0 258.0M404.0 218.0L574.0 198.0"/>`,
	} {
		if !strings.Contains(svg, want) {
			t.Errorf("%s is not in %s", want, svg)
		}
	}
	if strings.Index(svg, `class="l l1"`) > strings.Index(svg, `class="l l0"`) {
		t.Error("the first line is not on top")
	}
	for name, all := range map[string][]Line{"none": nil, "five": make([]Line, 5), "one that is short": {{"a", []float64{1}}}} {
		if _, err := Lines("x", []float64{0, 1}, all, mark); err == nil {
			t.Errorf("%s were drawn", name)
		}
	}
	if _, err := Lines("x", []float64{0}, []Line{{"a", []float64{1}}}, mark); err == nil {
		t.Error("a point was drawn as a line")
	}
}
