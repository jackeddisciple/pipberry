package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Getenv("PIPBERRYLINT_AS_COMMAND") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

// lint runs this binary as the command over a throwaway module that has the
// engine's module path, exactly as make pipberrylint runs it over the repo.
func lint(t *testing.T, files map[string]string) (string, int) {
	t.Helper()
	dir := t.TempDir()
	files["go.mod"] = "module github.com/jackeddisciple/pipberry\n\ngo 1.27\n"
	for name, body := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command(os.Args[0], "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "PIPBERRYLINT_AS_COMMAND=1", "GOWORK=off", "GOFLAGS=")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return string(out), 0
	case errors.As(err, &exit):
		return string(out), exit.ExitCode()
	}
	t.Fatalf("running pipberrylint: %v\n%s", err, out)
	return "", 0
}

func TestAPlantedClockReadInTheCoreFailsTheRun(t *testing.T) {
	out, code := lint(t, map[string]string{
		"internal/core/leak/leak.go": "package leak\n\nimport \"time\"\n\nfunc Stamp() int64 { return time.Now().UnixMilli() }\n",
	})
	if code == 0 || !strings.Contains(out, "time.Now depends on the real clock") {
		t.Fatalf("exit %d:\n%s", code, out)
	}
}

func TestGlobalRandomnessInTheReferenceModelFailsTheRun(t *testing.T) {
	out, code := lint(t, map[string]string{
		"internal/check/refmodel/pick.go": "package refmodel\n\nimport \"math/rand/v2\"\n\nfunc Pick() int { return rand.IntN(9) }\n",
	})
	if code == 0 || !strings.Contains(out, "rand.IntN") {
		t.Fatalf("exit %d:\n%s", code, out)
	}
}

func TestConcurrencyAndIOInTheSimulatorFailTheRun(t *testing.T) {
	out, code := lint(t, map[string]string{
		"internal/sim/race.go": "package sim\n\nimport \"os\"\n\nfunc Run(fn func()) { go fn(); _ = os.Getpid() }\n",
	})
	if code == 0 || !strings.Contains(out, "go statements run in an order no seed controls") || !strings.Contains(out, "os does I/O") {
		t.Fatalf("exit %d:\n%s", code, out)
	}
}

func TestAMapRangeInTheCoreFailsTheRunUnlessSorted(t *testing.T) {
	out, code := lint(t, map[string]string{
		"internal/core/leak/leak.go": "package leak\n\nfunc First(m map[string]int) string {\n\tfor k := range m {\n\t\treturn k\n\t}\n\treturn \"\"\n}\n",
	})
	if code == 0 || !strings.Contains(out, "map order changes from run to run") {
		t.Fatalf("exit %d:\n%s", code, out)
	}
	out, code = lint(t, map[string]string{
		"internal/core/ok/ok.go": "package ok\n\nimport \"slices\"\n\nfunc Keys(m map[string]int) []string {\n\tvar ks []string\n\tfor k := range m {\n\t\tks = append(ks, k)\n\t}\n\tslices.Sort(ks)\n\treturn ks\n}\n",
	})
	if code != 0 {
		t.Fatalf("exit %d:\n%s", code, out)
	}
}

func TestCleanCoreAndClocksOutsideItPass(t *testing.T) {
	out, code := lint(t, map[string]string{
		"internal/core/ok/ok.go":      "package ok\n\nimport \"time\"\n\nconst Tick = 50 * time.Millisecond\n\nfunc Due(now, at time.Duration) bool { return now >= at }\n",
		"internal/runtime/clock.go":   "package runtime\n\nimport \"time\"\n\nfunc Now() time.Time { return time.Now() }\n",
		"internal/core/ok/ok_test.go": "package ok\n\nimport (\n\t\"testing\"\n\t\"time\"\n)\n\nfunc TestDue(t *testing.T) { _ = time.Now() }\n",
	})
	if code != 0 {
		t.Fatalf("exit %d:\n%s", code, out)
	}
}
