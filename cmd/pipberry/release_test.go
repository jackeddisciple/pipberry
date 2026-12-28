package main

import (
	"os/exec"
	"testing"
)

// A tag that does not say what the programs and the changelog say never
// becomes a release.
func TestAReleaseIsCalledTheSameEverywhere(t *testing.T) {
	check := func(v string) ([]byte, error) {
		return exec.Command("bash", "../../scripts/release-check.sh", v).CombinedOutput()
	}
	for _, v := range []string{version, "--any"} {
		if out, err := check(v); err != nil {
			t.Errorf("%s: %v\n%s", v, err, out)
		}
	}
	if out, err := check("9.9.9"); err == nil {
		t.Errorf("a tag nobody knows is fine:\n%s", out)
	}
}
