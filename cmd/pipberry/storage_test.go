package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func check(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := run(append([]string{"storage", "check"}, args...), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func checkJSON(t *testing.T, args ...string) (int, checkResult) {
	t.Helper()
	code, out, errOut := check(t, append(args, "--json")...)
	var res checkResult
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("not JSON: %v\nstdout %q\nstderr %q", err, out, errOut)
	}
	return code, res
}

func TestStorageCheckFailsEveryBrokenProfile(t *testing.T) {
	cases := []struct {
		profile string
		code    int
		verdict string
		failed  []string
	}{
		{"s3-strong", 0, "compatible", nil},
		{"list-lag", 0, "LIST lags", []string{"c4/list-after-create", "c4/list-after-delete"}},
		{"stale-get", 1, "authoritative mode is refused", []string{"c2/read-after-create", "c2/head-after-create", "c2/missing-then-create-then-read"}},
		{"nonatomic-create", 1, "authoritative mode is refused", []string{"c1/race-one-winner", "c1/quorum-loss/race-at-most-one-winner"}},
		{"quorum-skip", 1, "authoritative mode is refused", []string{"c1/quorum-loss/create-existing-fails", "c1/quorum-loss/race-at-most-one-winner", "c5/quorum-loss/if-match-stale-fails"}},
	}
	for _, c := range cases {
		code, res := checkJSON(t, "--memory", c.profile)
		var failed []string
		for _, f := range res.Failures {
			failed = append(failed, f.Case)
		}
		if code != c.code || res.OK != (c.code == 0) || !strings.Contains(res.Verdict, c.verdict) || !slices.Equal(failed, c.failed) {
			t.Errorf("%s: exit %d ok=%v verdict %q failed %v", c.profile, code, res.OK, res.Verdict, failed)
		}
		total := 0
		for _, cr := range res.Capabilities {
			total += cr.Pass + cr.Fail + cr.Skip
		}
		if total != 44 || len(res.Capabilities) != 8 || res.Used.Total() == 0 {
			t.Errorf("%s: %d cases over %d capabilities, used %v", c.profile, total, len(res.Capabilities), res.Used)
		}
	}
}

func TestStorageCheckText(t *testing.T) {
	code, out, _ := check(t, "--memory", "stale-get")
	for _, want := range []string{"checking memory store, profile stale-get", "projected requests: put=", "  C2     FAIL  1/4", "  C1     pass  7/7", "failed c2/read-after-create", "verdict: incompatible: C2 failed", "requests used:"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	if code != 1 {
		t.Fatalf("exit %d", code)
	}
}

func TestStorageCheckRefusesBadInvocations(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{nil, "--bucket is required"},
		{[]string{"--memory", "eventual"}, "eventual"},
		{[]string{"--memory", "s3-strong", "--bucket", "b"}, "cannot be combined"},
		{[]string{"--bucket", "b", "--endpoint", "https://acct.r2.cloudflarestorage.com"}, "may be billed, pass --allow-spend"},
		{[]string{"--bucket", "b"}, "refusing the AWS default endpoint"},
		{[]string{"--bucket", "b", "--endpoint", "http://10.1.2.3:9000"}, "--allow-spend"},
		{[]string{"--memory", "s3-strong", "extra"}, `unexpected argument "extra"`},
		{[]string{"--nope"}, "unknown flag: --nope"},
		{[]string{"--profile", "missing.yaml", "--bucket", "b"}, "missing.yaml"},
	}
	for _, c := range cases {
		code, out, errOut := check(t, c.args...)
		if code != 2 || !strings.Contains(errOut, c.want) || out != "" {
			t.Errorf("%v: exit %d stderr %q stdout %q", c.args, code, errOut, out)
		}
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"storage"}, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), "Usage: pipberry storage check") {
		t.Fatalf("bare storage: %d %q", code, stderr.String())
	}
	if code, out, _ := check(t, "--help"); code != 0 || !strings.Contains(out, "--allow-spend") || !strings.Contains(out, "--config") {
		t.Fatalf("help: %d %q", code, out)
	}
}

func TestStorageCheckDryRunSendsNothing(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(500)
	}))
	defer srv.Close()
	code, res := checkJSON(t, "--endpoint", srv.URL, "--bucket", "b", "--path-style", "--dry-run")
	if code != 0 || !res.OK || res.Projected.Total() == 0 || res.Used.Total() != 0 || len(res.Capabilities) != 0 {
		t.Fatalf("exit %d %+v", code, res)
	}
	code, out, _ := check(t, "--endpoint", "https://acct.r2.cloudflarestorage.com", "--bucket", "b", "--dry-run")
	if code != 0 || !strings.Contains(out, "projected requests: put=") || !strings.Contains(out, "dry run") {
		t.Fatalf("remote dry run: %d %q", code, out)
	}
	if hits.Load() != 0 {
		t.Fatalf("dry run sent %d requests", hits.Load())
	}
}

func TestStorageCheckReportsAnUnreachableStore(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(403)
		_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>no</Message></Error>`))
	}))
	defer srv.Close()
	t.Setenv("PIPBERRY_S3_ACCESS_KEY", "k")
	t.Setenv("PIPBERRY_S3_SECRET_KEY", "s")
	code, res := checkJSON(t, "--endpoint", srv.URL, "--bucket", "b", "--path-style")
	if code != 1 || res.OK || len(res.Failures) < 30 || res.Used.Total() == 0 {
		t.Fatalf("exit %d ok=%v %d failures, used %v", code, res.OK, len(res.Failures), res.Used)
	}
}

func TestStorageCheckRefusesUnsupportedProfiles(t *testing.T) {
	src, err := os.ReadFile("../../profiles/minio.yaml")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "bad.yaml")
	bad := strings.Replace(string(src), "authoritative_mode: not_tested", "authoritative_mode: unsupported", 1)
	if bad == string(src) {
		t.Fatal("profile fixture did not change")
	}
	if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, errOut := check(t, "--profile", path, "--bucket", "b", "--path-style")
	if code != 1 || !strings.Contains(errOut, "unsupported for authoritative mode") || !strings.Contains(errOut, "--allow-unsafe") || out != "" {
		t.Fatalf("exit %d stderr %q", code, errOut)
	}
	code, res := checkJSON(t, "--profile", path, "--bucket", "b", "--path-style", "--allow-unsafe", "--dry-run")
	if code != 0 || len(res.Notes) != 1 || !strings.Contains(res.Notes[0], "marked unsupported") || !strings.Contains(res.Target, "http://localhost:19000") {
		t.Fatalf("exit %d %+v", code, res)
	}
}
