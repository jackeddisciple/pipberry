package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/env"
)

func TestSimZooMeasuresABug(t *testing.T) {
	dir := t.TempDir()
	doc := filepath.Join(dir, "zoo.md")
	code, out, errs := runCode("sim", "zoo", "--bugs", "BZ-07", "--trials", "3", "--out", dir, "--doc", doc)
	if code != 0 || !strings.Contains(out, "BZ-07 gc-skips-slot-check") || !strings.Contains(out, "INV-10 SC-11  median ") {
		t.Fatalf("exit %d: %s%s", code, out, errs)
	}
	page, err := os.ReadFile(doc)
	if err != nil || !strings.Contains(string(page), "| BZ-07 | [`gc-skips-slot-check`](") {
		t.Fatalf("%v\n%s", err, page)
	}

	code, out, errs = runCode("sim", "zoo", "--json", "--bugs", "BZ-07", "--trials", "3", "--out", dir)
	var rows []zooRow
	if err := json.Unmarshal([]byte(out), &rows); code != 0 || err != nil {
		t.Fatalf("exit %d, %v: %s%s", code, err, out, errs)
	}
	r := rows[0]
	if len(rows) != 1 || !r.Caught || r.Found != 3 || r.Median < 1 || r.After.Events*10 > r.Before.Events {
		t.Fatalf("%+v", rows)
	}
	if code, out, _ := runCode("sim", "replay", "--bundle", r.Bundle); code != 0 {
		t.Fatalf("the counterexample does not replay: %s", out)
	}
}

func TestSimZooRefusesWhatItCannotMeasure(t *testing.T) {
	cases := map[string][]string{
		"unknown bug":  {"--bugs", "BZ-13"},
		"no trials":    {"--bugs", "BZ-07", "--trials", "0"},
		"an argument":  {"BZ-07"},
		"no such flag": {"--bug", "BZ-07"},
	}
	if !env.PlantsBuilt {
		cases["needs the planted build"] = []string{"--bugs", "BZ-01"}
	}
	for name, a := range cases {
		if code, out, errs := runCode(append([]string{"sim", "zoo"}, a...)...); code != 2 || errs == "" {
			t.Errorf("%s: exit %d %s%s", name, code, out, errs)
		}
	}
}
