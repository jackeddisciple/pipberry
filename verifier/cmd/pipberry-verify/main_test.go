package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/verifier"
)

func TestRun(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"version"}, &stdout, &stderr); code != verifier.ExitOK {
		t.Fatalf("version exit = %d", code)
	}
	if !strings.HasPrefix(stdout.String(), "pipberry-verify "+version) {
		t.Errorf("version output = %q", stdout.String())
	}
	stdout.Reset()
	if code := run([]string{"s3://bucket/prefix"}, &stdout, &stderr); code != verifier.ExitIncomplete {
		t.Errorf("audit exit = %d, want %d", code, verifier.ExitIncomplete)
	}
}
