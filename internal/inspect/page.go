package inspect

import (
	"bufio"
	"bytes"
	"cmp"
	"compress/gzip"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"slices"
	"strings"
)

// The viewer is built from web/inspector and committed, so that building
// pipberry takes no Node.
var (
	//go:embed web/dist/inspector.js
	script string
	//go:embed web/dist/inspector.css
	style string
	//go:embed page.html.tmpl
	pageSource string

	page = template.Must(template.New("page").Parse(pageSource))
)

type pageHead struct {
	Title, Note, Violation string
	Facts                  []Fact
}

type pageData struct {
	Classes [][2]string `json:"classes"`
	All     bool        `json:"all"`
	Runs    []pageRun   `json:"runs"`
	// Same holds the stretches two runs share: where they start in either,
	// and how many entries they are.
	Same [][3]int `json:"same,omitempty"`
}

// pageRun is a timeline in columns, which pack far better than entries.
// Times, lines and causes are counted back from the entry they belong to.
type pageRun struct {
	Name    string   `json:"name,omitempty"`
	Lines   int      `json:"lines"`
	Lanes   []string `json:"lanes"`
	At      []int64  `json:"at"`
	Lane    []int    `json:"lane"`
	Class   string   `json:"class"`
	Routine string   `json:"routine"`
	Text    []string `json:"text"`
	Line    []int    `json:"line"`
	From    [][]int  `json:"from"`
	Raw     []string `json:"raw"`
}

// HTML writes the timeline as one page that needs nothing else. Every entry
// is in it, and all has it show the routine ones from the start.
func (t *Timeline) HTML(out io.Writer, all bool) error {
	return writePage(out, t.head(), pageData{All: all, Runs: []pageRun{t.columns("")}})
}

// Side is one of two runs that are compared: what it is, and a word or two
// to call it by.
type Side struct {
	*Timeline
	Name, Short string
}

// DiffHTML writes two timelines side by side, as HTML writes one.
func DiffHTML(out io.Writer, a, b Side, all bool) error {
	head := a.head()
	head.Title = cmp.Or(head.Title, "Two runs, side by side")
	head.Facts = append([]Fact{{a.Short, a.Name}, {b.Short, b.Name}}, head.Facts...)
	return writePage(out, head, pageData{All: all, Runs: []pageRun{a.columns(a.Short), b.columns(b.Short)}, Same: stretches(a.Timeline, b.Timeline)})
}

func (t *Timeline) head() pageHead {
	head := pageHead{Title: t.Title}
	for _, f := range t.Facts {
		switch f.Name {
		case "note":
			head.Note = f.Text
		case "violation":
			head.Violation = f.Text
		case "run": // The title, and what was planted.
			if _, plant, ok := strings.Cut(f.Text, ", plant "); ok {
				head.Facts = append(head.Facts, Fact{"planted bug", plant})
			}
		default:
			head.Facts = append(head.Facts, f)
		}
	}
	return head
}

func writePage(out io.Writer, head pageHead, data pageData) error {
	for _, l := range legend {
		data.Classes = append(data.Classes, [2]string{string(l.class), l.name})
	}
	var packed bytes.Buffer
	z := gzip.NewWriter(&packed)
	if err := json.NewEncoder(z).Encode(data); err != nil {
		return err
	}
	if err := z.Close(); err != nil {
		return err
	}
	hash := func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return base64.StdEncoding.EncodeToString(sum[:])
	}
	w := bufio.NewWriter(out)
	err := page.Execute(w, struct {
		pageHead
		Policy string
		Style  template.CSS
		Script template.JS
		Data   template.HTML
	}{
		head,
		fmt.Sprintf("default-src 'none'; script-src 'sha256-%s'; style-src 'sha256-%s'; base-uri 'none'; form-action 'none'", hash(script), hash(style)),
		template.CSS(style), template.JS(script), template.HTML(base64.StdEncoding.EncodeToString(packed.Bytes())), //nolint:gosec // Built here.
	})
	if err != nil {
		return err
	}
	return w.Flush()
}

func (t *Timeline) columns(name string) pageRun {
	r := pageRun{Name: name, Lines: t.Lines, Lanes: t.Lanes, At: []int64{}, Lane: []int{}, Text: []string{}, Line: []int{}, From: [][]int{}, Raw: []string{}}
	at := map[int]int{}
	for i := range t.Entries {
		if e := &t.Entries[i]; e.covers > 0 {
			at[e.Line] = i
		}
	}
	var class, routine strings.Builder
	last := Entry{}
	for i := range t.Entries {
		e := &t.Entries[i]
		r.At, r.Line = append(r.At, int64(e.At-last.At)), append(r.Line, e.Line-last.Line)
		r.Lane = append(r.Lane, slices.Index(t.Lanes, e.Lane))
		r.Text = append(r.Text, e.Text)
		class.WriteByte(byte('0' + slices.IndexFunc(legend, func(l legendEntry) bool { return l.class == e.Class || l.class == Step })))
		if e.Detail {
			routine.WriteByte('1')
		} else {
			routine.WriteByte('0')
		}
		from := []int{}
		for _, l := range e.From {
			if j, ok := at[l]; ok {
				from = append(from, i-j)
			}
		}
		r.From = append(r.From, from)
		r.Raw = append(r.Raw, t.raw(e))
		last = *e
	}
	r.Class, r.Routine = class.String(), routine.String()
	return r
}

// raw is what the trace says of an entry, but for its time and lane.
func (t *Timeline) raw(e *Entry) string {
	var out []string
	for i := range e.covers {
		s := t.events[e.Line-1+i].String()
		for range 2 {
			_, s, _ = strings.Cut(s, " ")
		}
		out = append(out, s)
	}
	return strings.Join(out, "\n")
}
