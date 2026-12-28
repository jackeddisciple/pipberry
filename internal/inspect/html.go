package inspect

import (
	"bufio"
	_ "embed"
	"html/template"
	"io"
	"slices"
)

//go:embed timeline.html.tmpl
var pageSource string

var page = template.Must(template.New("timeline").Parse(pageSource))

type pageRow struct {
	At, Lane, Mark, Text, Row string
	Class                     Class
	Col                       int
	Anchor                    bool
}

type pageMark struct {
	Class      Class
	Mark, Name string
}

// most is how many routine entries a page takes that did not ask for them.
const most = 10_000

// HTML writes the timeline as one page that needs nothing else: no scripts
// and nothing to fetch. Routine entries are in the page, and hidden until
// asked for unless all is set. A page with too many is written without.
func (t *Timeline) HTML(out io.Writer, all bool) error {
	data := struct {
		Title     string
		Facts     []Fact
		Lanes     []string
		Legend    []pageMark
		Rows      []pageRow
		Violation bool
		All       bool
		Left      int
	}{Title: t.Title, Facts: t.Facts, Lanes: t.Lanes, All: all}
	for i := range t.Entries {
		if t.Entries[i].Detail {
			data.Left++
		}
	}
	if all || data.Left <= most {
		data.Left = 0
	}
	for _, l := range legend {
		data.Legend = append(data.Legend, pageMark{Class: l.class, Mark: markOf(l.class), Name: l.name})
	}
	for i := range t.Entries {
		e := &t.Entries[i]
		if e.Detail && data.Left > 0 {
			continue
		}
		r := pageRow{At: seconds(e.At), Lane: e.Lane, Mark: markOf(e.Class), Text: e.Text, Class: e.Class, Col: slices.Index(t.Lanes, e.Lane)}
		switch {
		case e.Class == Violation:
			r.Row, r.Anchor = "violation", !data.Violation
			data.Violation = true
		case e.Detail:
			r.Row = "routine"
		}
		data.Rows = append(data.Rows, r)
	}
	w := bufio.NewWriter(out)
	if err := page.Execute(w, data); err != nil {
		return err
	}
	return w.Flush()
}
