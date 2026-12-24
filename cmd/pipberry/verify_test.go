package main

import (
	"bytes"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
)

func TestVerifyArguments(t *testing.T) {
	const minio = "cluster: c\nstorage:\n  provider: s3\n  endpoint: http://127.0.0.1:9000\n  bucket: b\n  prefix: pipberry/a\n  path_style: true\n"
	const remote = "cluster: c\nstorage:\n  bucket: b\n  prefix: p\n  path_style: false\n  endpoint: https://acct.r2.cloudflarestorage.com\n  profile: cloudflare-r2\ngc:\n  grace: 1h\n"
	cfg := writeFile(t, "pipberry.yaml", minio)
	capped := writeFile(t, "capped.yaml", minio+"budget:\n  enabled: true\n")
	r2 := writeFile(t, "r2.yaml", remote+"budget:\n  enabled: false\n")
	billed := writeFile(t, "billed.yaml", remote)
	elsewhere := writeFile(t, "elsewhere.yaml", "storage:\n  endpoint: \"\"\n  bucket: b\n  prefix: p\n")
	mem := writeFile(t, "mem.yaml", "storage:\n  provider: memory\n")
	at := []string{"s3://b/p", "--endpoint", "https://acct.r2.cloudflarestorage.com", "--region", "auto", "--gc-grace", "1h0m0s"}
	c := &cli{}
	for _, tc := range []struct {
		in, want []string
		// bill is who bills, and the caps a run gets.
		bill string
		err  string
	}{
		{in: []string{"./snap", "--deep"}, want: []string{"./snap", "--deep"}},
		{in: []string{"--help"}, want: []string{"--help"}},
		{in: []string{"--config", cfg, "--deep"}, want: []string{"s3://b/pipberry/a", "--endpoint", "http://127.0.0.1:9000", "--region", "auto", "--gc-grace", "24h0m0s", "--max-class-a", "0", "--max-class-b", "0", "--path-style", "--deep"}},
		{in: []string{"--config", capped}, want: []string{"s3://b/pipberry/a", "--endpoint", "http://127.0.0.1:9000", "--region", "auto", "--gc-grace", "24h0m0s", "--max-class-a", "100000", "--max-class-b", "1000000", "--path-style"}},
		// The profile says where the provider is if the config does not.
		{in: []string{"--config", elsewhere}, want: []string{"s3://b/p", "--endpoint", "http://localhost:19000", "--region", "auto", "--gc-grace", "24h0m0s", "--max-class-a", "0", "--max-class-b", "0", "--path-style"}},
		{in: []string{"--quick", "--config=" + r2, "--allow-spend"}, want: append(slices.Clone(at), "--max-class-a", "0", "--max-class-b", "0", "--quick", "--allow-spend")},
		{in: []string{"-config", billed, "--quick"}, want: append(slices.Clone(at), "--quick")},
		{in: []string{"-config", billed, "--allow-spend=false"}, want: append(slices.Clone(at), "--allow-spend=false")},
		{in: []string{"--quick", "--allow-spend", "--config", billed}, want: append(slices.Clone(at), "--quick", "--allow-spend"), bill: "cloudflare-r2/b 100000 1000000"},
		{in: []string{"--config", billed, "--max-class-a", "7", "-max-class-b=0", "-allow-spend"}, want: append(slices.Clone(at), "-allow-spend"), bill: "cloudflare-r2/b 7 0"},
		{in: []string{"s3://lab/x", "--endpoint", "https://acct.r2.cloudflarestorage.com", "--allow-spend"}, want: []string{"s3://lab/x", "--endpoint", "https://acct.r2.cloudflarestorage.com", "--allow-spend"}, bill: "cloudflare-r2/lab 100000 1000000"},
		{in: []string{"--allow-spend=true", "s3://lab"}, want: []string{"--allow-spend=true", "s3://lab"}, bill: "aws-s3/lab 100000 1000000"},
		{in: []string{"s3://lab", "--endpoint", "http://localhost:9000", "--allow-spend"}, want: []string{"s3://lab", "--endpoint", "http://localhost:9000", "--allow-spend"}},
		{in: []string{"s3://lab", "--endpoint", "https://s3.example.com", "--allow-spend"}, err: "nobody knows what https://s3.example.com bills"},
		{in: []string{"--config", billed, "--allow-spend", "--max-class-a", "-3"}, err: "not a number of requests"},
		{in: []string{"--config"}, err: "needs a file"},
		{in: []string{"--config", mem}, err: "in-memory"},
		{in: []string{"--config", "/nowhere.yaml"}, err: "no such file"},
	} {
		got, e, err := c.verifyArgs(tc.in)
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%q: %v", tc.in, err)
			}
			continue
		}
		bill := ""
		if e != nil {
			bill = fmt.Sprintf("%s/%s %d %d", e.profile.Provider, e.bucket, e.limits.PerRunClassA, e.limits.PerRunClassB)
		}
		if err != nil || !slices.Equal(got, tc.want) || bill != tc.bill {
			t.Errorf("%q becomes %q billed %q, %v", tc.in, got, bill, err)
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
