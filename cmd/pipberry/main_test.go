package main

import (
	"bytes"
	"encoding/json"
	"runtime"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{name: "no args prints usage", args: nil, wantCode: 2, wantStderr: "pipberry [command]"},
		{name: "help", args: []string{"help"}, wantCode: 0, wantStdout: "Run:"},
		{name: "help flag", args: []string{"--help"}, wantCode: 0, wantStdout: "Usage:\n  pipberry [flags]"},
		{name: "version", args: []string{"version"}, wantCode: 0, wantStdout: "pipberry " + version},
		{name: "version bad flag", args: []string{"version", "--nope"}, wantCode: 2, wantStderr: "unknown flag: --nope"},
		{name: "version extra arg", args: []string{"version", "now"}, wantCode: 2, wantStderr: `unexpected argument "now"`},
		{name: "known but unimplemented", args: []string{"provider", "--dir", "x"}, wantCode: 2, wantStderr: "pipberry provider: not yet implemented"},
		{name: "unknown command", args: []string{"frobnicate"}, wantCode: 2, wantStderr: `unknown command "frobnicate"`},
		{name: "bare server", args: []string{"server"}, wantCode: 2, wantStderr: "pipberry server start --config"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(tt.args, &stdout, &stderr)
			if code != tt.wantCode {
				t.Fatalf("exit code = %d, want %d (stderr %q)", code, tt.wantCode, stderr.String())
			}
			if tt.wantStdout != "" && !strings.Contains(stdout.String(), tt.wantStdout) {
				t.Errorf("stdout = %q, want it to contain %q", stdout.String(), tt.wantStdout)
			}
			if tt.wantStderr != "" && !strings.Contains(stderr.String(), tt.wantStderr) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tt.wantStderr)
			}
		})
	}
}

func TestVersionJSON(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"version", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit code = %d, stderr %q", code, stderr.String())
	}
	var got versionInfo
	if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
		t.Fatalf("version --json is not JSON: %v (%q)", err, stdout.String())
	}
	want := versionInfo{Version: version, Go: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH}
	if got != want {
		t.Errorf("version --json = %+v, want %+v", got, want)
	}
}

func TestEveryCommandIsListed(t *testing.T) {
	var stdout bytes.Buffer
	run([]string{"help"}, &stdout, &bytes.Buffer{})
	for _, name := range []string{"dev", "server", "version", "topic", "produce", "consume", "partition", "status", "storage", "debug", "group", "sim", "verify", "provider", "bench", "budget", "gc"} {
		if !strings.Contains(stdout.String(), "\n  "+name+" ") {
			t.Errorf("usage does not list %q:\n%s", name, stdout.String())
		}
	}
}
