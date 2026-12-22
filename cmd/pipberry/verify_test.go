package main

import (
	"bytes"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
)

func TestVerifyArguments(t *testing.T) {
	const minio = "cluster: c\nstorage:\n  provider: s3\n  endpoint: http://127.0.0.1:9000\n  bucket: b\n  prefix: pipberry/a\n  path_style: true\n"
	cfg := writeFile(t, "pipberry.yaml", minio)
	r2 := writeFile(t, "r2.yaml", "cluster: c\nstorage:\n  bucket: b\n  prefix: p\n  path_style: false\n  endpoint: https://acct.r2.cloudflarestorage.com\n  profile: cloudflare-r2\nbudget:\n  enabled: false\ngc:\n  grace: 1h\n")
	mem := writeFile(t, "mem.yaml", "storage:\n  provider: memory\n")
	c := &cli{}
	for _, tc := range []struct {
		in, want []string
		err      string
	}{
		{[]string{"./snap", "--deep"}, []string{"./snap", "--deep"}, ""},
		{[]string{"--help"}, []string{"--help"}, ""},
		{[]string{"--config", cfg, "--deep"}, []string{"s3://b/pipberry/a", "--endpoint", "http://127.0.0.1:9000", "--region", "auto", "--gc-grace", "24h0m0s", "--max-class-a", "100000", "--max-class-b", "1000000", "--path-style", "--deep"}, ""},
		{[]string{"--quick", "--config=" + r2, "--allow-spend"}, []string{"s3://b/p", "--endpoint", "https://acct.r2.cloudflarestorage.com", "--region", "auto", "--gc-grace", "1h0m0s", "--max-class-a", "0", "--max-class-b", "0", "--quick", "--allow-spend"}, ""},
		{[]string{"--config"}, nil, "needs a file"},
		{[]string{"--config", mem}, nil, "in-memory"},
		{[]string{"--config", "/nowhere.yaml"}, nil, "no such file"},
	} {
		got, err := c.verifyArgs(tc.in)
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%q: %v", tc.in, err)
			}
			continue
		}
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("%q becomes %q, %v", tc.in, got, err)
		}
	}
}

func TestVerifyPassesEverythingThrough(t *testing.T) {
	t.Setenv("PIPBERRY_VERIFY", audittest.Program(t))
	golden := filepath.Join("..", "..", "testdata", "formats", "snapshot")
	for _, tc := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"verify", golden, "--deep"}, 0, "result    ok"},
		{[]string{"verify", golden, "--json"}, 0, `"mode": "standard"`},
		{[]string{"verify", "/nowhere"}, 3, "no such file"},
		{[]string{"verify", "--help"}, 0, "--deep-sample"},
		{[]string{"verify"}, 3, "usage:"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tc.args, &stdout, &stderr); code != tc.code || !strings.Contains(stdout.String()+stderr.String(), tc.out) {
			t.Errorf("%q: exit %d\n%s%s", tc.args, code, stdout.String(), stderr.String())
		}
	}
}

func TestVerifyWithoutTheVerifier(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	var stdout, stderr bytes.Buffer
	if code := run([]string{"verify", "x"}, &stdout, &stderr); code != 3 || !strings.Contains(stderr.String(), "make build") {
		t.Errorf("exit %d, %s", code, stderr.String())
	}
}
