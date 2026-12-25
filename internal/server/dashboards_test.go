package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// Every panel asks for what is served and says what it shows.
func TestDashboards(t *testing.T) {
	files, err := filepath.Glob("../../deploy/grafana/dashboards/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no dashboards: %v", err)
	}
	v := whatIsServed(t)
	type panel struct {
		ID          int
		Type, Title string
		Description string
		GridPos     struct{ X, Y, W, H int }
		Targets     []struct{ Expr, RefID string }
	}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var d struct {
			UID, Title string
			Panels     []panel
			Templating struct {
				List []struct {
					Name, Definition string
					Options          []struct{ Value string }
				}
			}
		}
		if err := json.Unmarshal(raw, &d); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if d.UID == "" || d.Title == "" || len(d.Panels) == 0 {
			t.Fatalf("%s is not a dashboard", file)
		}
		for _, l := range d.Templating.List {
			if l.Definition != "" {
				v.check(t, "$"+l.Name, l.Definition)
			}
			for _, o := range l.Options {
				if l.Name == "objective" && !v.values[o.Value] {
					t.Errorf("%s s is an objective and no bound of the histogram, so nothing counts it", o.Value)
				}
			}
		}
		ids := map[int]bool{}
		for i, p := range d.Panels {
			if ids[p.ID] {
				t.Errorf("two panels have the id %d", p.ID)
			}
			ids[p.ID] = true
			for _, q := range d.Panels[:i] {
				a, b := p.GridPos, q.GridPos
				if a.X < b.X+b.W && b.X < a.X+a.W && a.Y < b.Y+b.H && b.Y < a.Y+a.H {
					t.Errorf("%q lies on top of %q", p.Title, q.Title)
				}
			}
			if p.Type == "row" || p.Type == "text" {
				continue
			}
			if p.Title == "" || p.Description == "" || len(p.Targets) == 0 {
				t.Errorf("panel %d, %q, has no title, description or query", p.ID, p.Title)
			}
			for _, q := range p.Targets {
				v.check(t, p.Title, q.Expr)
			}
		}
	}
}
