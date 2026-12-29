package inspect

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/bundle"
)

func html(t *testing.T, write func(io.Writer) error) string {
	t.Helper()
	var b bytes.Buffer
	if err := write(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func one(tl *Timeline, all bool) func(io.Writer) error {
	return func(out io.Writer) error { return tl.HTML(out, all) }
}

// between cuts out what a page holds between two marks it has once.
func between(t *testing.T, page, from, to string) string {
	t.Helper()
	if strings.Count(page, from) != 1 {
		t.Fatalf("%d times %s", strings.Count(page, from), from)
	}
	_, rest, _ := strings.Cut(page, from)
	inside, _, ok := strings.Cut(rest, to)
	if !ok {
		t.Fatalf("no %s after %s", to, from)
	}
	return inside
}

// unpack reads the data out of a page as its viewer does.
func unpack(t *testing.T, page string) (raw []byte, data pageData) {
	t.Helper()
	packed, err := base64.StdEncoding.DecodeString(between(t, page, `<template id="data">`, "</template>"))
	if err != nil {
		t.Fatal(err)
	}
	z, err := gzip.NewReader(bytes.NewReader(packed))
	if err != nil {
		t.Fatal(err)
	}
	if raw, err = io.ReadAll(z); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		t.Fatal(err)
	}
	return raw, data
}

// parted is the sample beside a run without its epoch change, where the
// violation does not happen.
func parted(t *testing.T) (a, b *Timeline) {
	t.Helper()
	a, b = timeline(t), timeline(t)
	for i := range b.Entries {
		b.Entries[i].At += time.Millisecond
	}
	b.Entries = slices.DeleteFunc(b.Entries, func(e Entry) bool { return e.Class == Epoch || e.Class == Violation })
	b.Entries = append(b.Entries, Entry{At: 6 * time.Second, Lane: "producer-0", Class: Ack, Text: "batch 1 is committed: orders/0 offsets 3..3, says agent-b", Line: b.Lines})
	return a, b
}

func side(t *testing.T) func(io.Writer) error {
	a, b := parted(t)
	return func(out io.Writer) error {
		return DiffHTML(out, Side{a, "a/bundle", "before"}, Side{b, "a replay", "after"}, false)
	}
}

// The viewer's own tests read these files too.
func TestGoldenPageData(t *testing.T) {
	for name, write := range map[string]func(io.Writer) error{"page.json": one(timeline(t), false), "page_diff.json": side(t)} {
		raw, _ := unpack(t, html(t, write))
		var nice bytes.Buffer
		if err := json.Indent(&nice, raw, "", " "); err != nil {
			t.Fatal(err)
		}
		golden(t, name, nice.Bytes())
	}
}

// A page fetches nothing and runs nothing but its viewer: a browser holds
// it to that, whatever a trace may hold.
func TestAPageStandsAlone(t *testing.T) {
	bad := `<script>alert(1)</script><img src=x onerror=alert(1)>`
	odd := timeline(t)
	odd.Title, odd.Lanes[0] = bad, bad
	odd.Facts = append(odd.Facts, Fact{bad, bad})
	for i := range odd.Entries {
		odd.Entries[i].Text = bad
	}
	for name, write := range map[string]func(io.Writer) error{
		"one": one(timeline(t), false), "two": side(t), "a hostile trace": one(odd, true),
		"two hostile traces": func(out io.Writer) error { return DiffHTML(out, Side{odd, bad, bad}, Side{odd, bad, bad}, true) },
	} {
		t.Run(name, func(t *testing.T) {
			page := html(t, write)
			policy := between(t, page, `<meta http-equiv="Content-Security-Policy" content="`, `"`)
			hash := func(s string) string {
				sum := sha256.Sum256([]byte(s))
				return base64.StdEncoding.EncodeToString(sum[:])
			}
			want := fmt.Sprintf("default-src 'none'; script-src 'sha256-%s'; style-src 'sha256-%s'; base-uri 'none'; form-action 'none'",
				hash(between(t, page, "<script>", "</script>")), hash(between(t, page, "<style>", "</style>")))
			if got := strings.NewReplacer("&#39;", "'", "&#43;", "+").Replace(policy); got != want {
				t.Errorf("policy\n%s, want\n%s", got, want)
			}
			if n := strings.Count(page, "<script"); n != 1 {
				t.Errorf("%d scripts", n)
			}
			markup := strings.ReplaceAll(page, template.HTMLEscapeString(bad), "")
			for _, bad := range []string{"src=", "href=", "http:", "https:", "@import", "url(", "ZgotmplZ", "alert"} {
				if strings.Contains(markup, bad) {
					t.Errorf("the page holds %q", bad)
				}
			}
		})
	}
}

func TestAPageHoldsEveryEntry(t *testing.T) {
	late := sample(t)
	late.Manifest.Violation = &bundle.Violation{Invariant: "INV-03", AtEvent: 28, VirtualMs: 420, Detail: "a fresh read missed an ack"}
	marked, err := OfBundle(late)
	if err != nil {
		t.Fatal(err)
	}
	for _, tl := range []*Timeline{timeline(t), marked} {
		page := html(t, one(tl, true))
		if strings.Count(page, `id="violation"`) != 1 {
			t.Error("want one anchor at the violation")
		}
		_, data := unpack(t, page)
		if !data.All || len(data.Runs) != 1 {
			t.Fatalf("%+v", data)
		}
		r := data.Runs[0]
		at, line := int64(0), 0
		for i, e := range tl.Entries {
			at, line = at+r.At[i], line+r.Line[i]
			if at != int64(e.At) || line != e.Line || r.Text[i] != e.Text || r.Lanes[r.Lane[i]] != e.Lane || (r.Routine[i] == '1') != e.Detail {
				t.Fatalf("entry %d: %d %d %q %q, want %+v", i, at, line, r.Text[i], r.Lanes[r.Lane[i]], e)
			}
			var from []int
			for _, back := range r.From[i] {
				if back == 0 {
					t.Fatalf("entry %d follows from itself", i)
				}
				from = append(from, tl.Entries[i-back].Line)
			}
			if !slices.Equal(from, e.From) {
				t.Fatalf("entry %d follows from lines %v, want %v", i, from, e.From)
			}
		}
	}
	if _, data := unpack(t, html(t, one(OfTrace(nil), false))); len(data.Runs) != 1 || len(data.Runs[0].At) != 0 {
		t.Errorf("an empty run gives %+v", data)
	}
}

func TestALongPageStaysSmall(t *testing.T) {
	tl := timeline(t)
	for i := range 40_000 {
		tl.Entries = append(tl.Entries, Entry{At: time.Duration(6e9 + i*7919), Lane: "store", Text: fmt.Sprintf("agent-a get orders.g0 record %d: ok", i%977), Detail: true, Line: 45 + i, From: []int{44 + i}})
	}
	if page := html(t, one(tl, false)); len(page) > 1_000_000 {
		t.Errorf("%d bytes for %d entries", len(page), len(tl.Entries))
	}
}

// The page shows with or without routine entries, and where two runs part
// must not depend on that.
func TestStretchesAgreeWithTheDiff(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		draw := func(name string) *Timeline {
			tl := &Timeline{}
			for _, k := range rapid.SliceOfN(rapid.IntRange(0, 7), 0, 40).Draw(t, name) {
				tl.Entries = append(tl.Entries, Entry{Lane: "store", Text: strconv.Itoa(k), Detail: k > 3})
			}
			return tl
		}
		a, b := draw("a"), draw("b")
		n, routine, lastA, lastB := 0, 0, 0, 0
		for _, s := range append(stretches(a, b), [3]int{len(a.Entries), len(b.Entries), 0}) {
			if s[0] < lastA || s[1] < lastB {
				t.Fatalf("stretch %v after %d, %d", s, lastA, lastB)
			}
			for _, x := range a.Entries[lastA:s[0]] {
				if slices.ContainsFunc(b.Entries[lastB:s[1]], func(y Entry) bool { return x.Key() == y.Key() }) {
					t.Fatalf("%s is in both before stretch %v", x.Text, s)
				}
			}
			for i := range s[2] {
				if x, y := &a.Entries[s[0]+i], &b.Entries[s[1]+i]; x.Key() != y.Key() {
					t.Fatalf("%+v is not %+v", x, y)
				} else if x.Detail {
					routine++
				} else {
					n++
				}
			}
			lastA, lastB = s[0]+s[2], s[1]+s[2]
		}
		if want, _, _ := Count(Diff(a.View(Filter{}), b.View(Filter{}))); n != want {
			t.Errorf("%d in both, want %d", n, want)
		}
		if want, _, _ := Count(Diff(a, b)); n+routine > want {
			t.Errorf("%d in both, and there are only %d", n+routine, want)
		}
	})
}
