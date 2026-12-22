package main

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier"
)

const golden = "../../../testdata/formats/snapshot"

func verify(t *testing.T, args ...string) (code verifier.ExitCode, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = run(t.Context(), args, func(string) string { return "" }, strings.NewReader(""), &out, &errOut)
	return code, out.String(), errOut.String()
}

// broken copies the golden snapshot and changes one file.
func broken(t *testing.T, name string, change func([]byte) []byte) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(golden)); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, filepath.FromSlash(name))
	b, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, change(b), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestVersionAndChecks(t *testing.T) {
	if code, out, _ := verify(t, "version"); code != verifier.ExitOK || out != "pipberry-verify "+version+"\n" {
		t.Errorf("version: %d %q", code, out)
	}
	code, out, _ := verify(t, "checks")
	if code != verifier.ExitOK || strings.Count(out, "\n") != 22 || !strings.Contains(out, "V-05") || !strings.Contains(out, "deep") {
		t.Errorf("checks: %d %s", code, out)
	}
}

func TestACleanSnapshot(t *testing.T) {
	for _, args := range [][]string{{golden}, {"--quick", golden}, {golden, "--deep"}, {"--deep-sample", "50%", golden}, {golden, "--strict", "--standard"}} {
		code, out, errOut := verify(t, args...)
		if code != verifier.ExitOK || errOut != "" || !strings.Contains(out, "result    ok") || !strings.Contains(out, "cluster c-golden") {
			t.Errorf("%v: exit %d\n%s%s", args, code, out, errOut)
		}
	}
}

func TestFindingsAndExitCodes(t *testing.T) {
	junk := broken(t, "notes.txt", func([]byte) []byte { return nil })
	if code, out, _ := verify(t, junk); code != verifier.ExitOK || !strings.Contains(out, "warning V-19") {
		t.Errorf("a warning: %d\n%s", code, out)
	}
	if code, _, _ := verify(t, junk, "--strict"); code != verifier.ExitWarnings {
		t.Errorf("a warning, strictly: %d", code)
	}
	link := broken(t, "cg/orders.g0/log/00000000000000000003.json", func(b []byte) []byte { return append(b, '\n') })
	code, out, _ := verify(t, link)
	if code != verifier.ExitErrors || !strings.Contains(out, "error V-05 orders.g0 @3") || !strings.Contains(out, "untrusted from generation 3") || !strings.Contains(out, "result    2 errors") {
		t.Errorf("an error: %d\n%s", code, out)
	}
	future := broken(t, "cluster.json", func(b []byte) []byte { return bytes.Replace(b, []byte(`"format":1`), []byte(`"format":9`), 1) })
	if code, out, _ := verify(t, future); code != verifier.ExitIncomplete || !strings.Contains(out, "incomplete") {
		t.Errorf("an unknown format: %d\n%s", code, out)
	}
}

func TestJSONReport(t *testing.T) {
	file := filepath.Join(t.TempDir(), "report.json")
	code, out, _ := verify(t, golden, "--json", "--report", file)
	var r, saved verifier.Report
	if err := json.Unmarshal([]byte(out), &r); err != nil || code != verifier.ExitOK {
		t.Fatalf("%d %v\n%s", code, err, out)
	}
	if r.Verifier != version || r.Target != golden || r.Mode != verifier.Standard || !r.Complete || r.Summary.Records != 6 || r.Findings == nil {
		t.Errorf("%+v", r)
	}
	raw, err := os.ReadFile(file)
	if err != nil || json.Unmarshal(raw, &saved) != nil || saved.Summary != r.Summary {
		t.Errorf("the report on disk: %s %v", raw, err)
	}
}

func TestBadUsageIsExitThree(t *testing.T) {
	for want, args := range map[string][]string{
		"usage":           nil,
		"one target":      {golden, golden},
		"not defined":     {golden, "--nope"},
		"exclude each":    {golden, "--quick", "--deep"},
		"--deep-sample":   {golden, "--deep-sample", "0"},
		"no such file":    {"/nowhere/at/all"},
		"--allow-spend":   {"s3://b/p", "--endpoint", "https://x.r2.cloudflarestorage.com"},
		"names no bucket": {"s3:///p", "--endpoint", "http://127.0.0.1:1"},
		"is about":        {golden, "--state", stateOf(t)},
	} {
		if code, _, errOut := verify(t, args...); code != verifier.ExitIncomplete || !strings.Contains(errOut, want) {
			t.Errorf("%v: exit %d, %q does not say %q", args, code, errOut, want)
		}
	}
	if code, out, _ := verify(t, "--help"); code != verifier.ExitOK || !strings.Contains(out, "--deep-sample") {
		t.Errorf("help: %d %q", code, out)
	}
}

func stateOf(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.json")
	other := broken(t, "cluster.json", func(b []byte) []byte { return b })
	if code, out, errOut := verify(t, other, "--state", path); code != verifier.ExitOK {
		t.Fatalf("%s%s", out, errOut)
	}
	return path
}

// Keys are whatever someone put in the bucket. They must not reach a
// terminal raw.
func TestKeysCannotDriveATerminal(t *testing.T) {
	dir := broken(t, "\x1b[2Jevil", func([]byte) []byte { return nil })
	if _, out, _ := verify(t, dir); strings.Contains(out, "\x1b") || !strings.Contains(out, `\x1b[2Jevil`) {
		t.Errorf("%q", out)
	}
}

func TestATarIsASnapshotToo(t *testing.T) {
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	if err := w.AddFS(os.DirFS(golden)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "snap.tar")
	if err := os.WriteFile(path, b.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, out, errOut := verify(t, path, "--deep"); code != verifier.ExitOK || !strings.Contains(out, "6 records") {
		t.Errorf("a file: %d %s%s", code, out, errOut)
	}
	var out, errOut bytes.Buffer
	if code := run(t.Context(), []string{"-"}, os.Getenv, &b, &out, &errOut); code != verifier.ExitOK || !strings.Contains(out.String(), "6 records") {
		t.Errorf("standard input: %d %s%s", code, out.String(), errOut.String())
	}
}

func TestTheSnapshotIsNotTouched(t *testing.T) {
	dir := broken(t, "cluster.json", func(b []byte) []byte { return b })
	list := func() (out []string) {
		_ = filepath.WalkDir(dir, func(path string, _ fs.DirEntry, _ error) error {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, path+info.ModTime().String())
			return nil
		})
		return out
	}
	before := strings.Join(list(), "\n")
	verify(t, dir, "--deep")
	if strings.Join(list(), "\n") != before {
		t.Error("an audit changed what it audited")
	}
}

// The default budget guards against a bill, so a local endpoint has none. A
// budget someone asked for holds everywhere.
func TestBudgets(t *testing.T) {
	const local, remote = "http://127.0.0.1:1", "https://s3.example.com"
	for _, tc := range []struct {
		args []string
		want verifier.Requests
	}{
		{[]string{"--endpoint", local}, verifier.Requests{}},
		{[]string{"--endpoint", local, "--max-class-b", "2"}, verifier.Requests{ClassB: 2}},
		{[]string{"--endpoint", local, "--max-class-a", "3", "--max-class-b", "2"}, verifier.Requests{ClassA: 3, ClassB: 2}},
		{[]string{"--endpoint", remote, "--allow-spend"}, verifier.Requests{ClassA: 100_000, ClassB: 1_000_000}},
		{[]string{"--endpoint", remote, "--allow-spend", "--max-class-a", "0"}, verifier.Requests{ClassB: 1_000_000}},
	} {
		var o options
		f := flags(&o)
		if _, err := parse(f, append([]string{"s3://b/p", "--region", "auto"}, tc.args...)); err != nil {
			t.Fatal(err)
		}
		keys := func(string) string { return "k" }
		if _, err := o.open(t.Context(), "s3://b/p", keys, nil); err != nil || o.bucket.Budget != tc.want {
			t.Errorf("%q: %+v, %v", tc.args, o.bucket.Budget, err)
		}
	}
}
