package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func write(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "pipberry.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDefaultsMatchTheDocumentedFile(t *testing.T) {
	got, err := Load("../../examples/pipberry.yaml", nil)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(Defaults(), got); diff != "" {
		t.Fatalf("examples/pipberry.yaml differs from the defaults (-defaults +file):\n%s", diff)
	}
	d := Defaults()
	if d.Write.MaxBatchBytes != 4<<20 || d.Write.MaxBatchDelay.D() != 250*time.Millisecond || d.Read.Cache != 256<<20 || d.Storage.CommitDeadline.D() != time.Minute {
		t.Fatalf("defaults %+v", d)
	}
}

func TestNoFileMeansDefaults(t *testing.T) {
	got, err := Load("", nil)
	if err != nil || !cmp.Equal(got, Defaults()) {
		t.Fatalf("got %+v %v", got, err)
	}
}

func TestPartialFileKeepsOtherDefaults(t *testing.T) {
	got, err := Load(write(t, "cluster: prod\nwrite:\n  max_batch_delay: 10ms\n  group_buffer: 128MiB\n  shared_segments: true\n"), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := Defaults()
	want.Cluster, want.Write.MaxBatchDelay, want.Write.GroupBuffer, want.Write.SharedSegments = "prod", Duration(10*time.Millisecond), 128<<20, true
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatal(diff)
	}
}

func TestFileErrors(t *testing.T) {
	for name, body := range map[string]string{
		"unknown key":       "write:\n  max_batch_bites: 1MiB\n",
		"unknown section":   "writer: {}\n",
		"bad size":          "write:\n  max_batch_bytes: lots\n",
		"bad duration":      "read:\n  head_refresh: soon\n",
		"wrong type":        "gc:\n  prune_chain: maybe\n",
		"negative seed":     "simulation:\n  seed: -1\n",
		"two documents":     "cluster: a\n---\ncluster: b\n",
		"invalid cluster":   "cluster: a/b\n",
		"no bucket":         "storage:\n  bucket: \"\"\n",
		"bad provider":      "storage:\n  provider: gcs\n",
		"large inline":      "write:\n  inline_threshold: 65KiB\n",
		"tiny buffer":       "write:\n  group_buffer: 1MiB\n",
		"agent below group": "write:\n  agent_buffer: 32MiB\n",
		"zero delay":        "write:\n  max_batch_delay: 0s\n",
		"spend":             "budget:\n  max_spend_usd: -1\n",
		"negative class b":  "budget:\n  per_run_class_b: -1\n",
		"odd budget switch": "budget:\n  enabled: sometimes\n",
		"budget list":       "budget:\n  enabled: [auto]\n",
		"unknown month":     "budget:\n  per_month: plenty\n",
		"bad agent id":      "server:\n  agent_id: \"a b\"\n",
		"bad advertise url": "server:\n  advertise_url: agent-a:9090\n",
		"origin with path":  "server:\n  allow_origins: [https://app.example.com/]\n",
		"origin of a host":  "server:\n  allow_origins: [app.example.com]\n",
		"odd origin":        "server:\n  allow_origins: [\"ftp://app.example.com\"]\n",
		"short lease":       "liveness:\n  lease_timeout: 3s\n",
		"zero listing":      "liveness:\n  listing_interval: 0s\n",
		"odd log level":     "telemetry:\n  log_level: chatty\n",
		"odd log format":    "telemetry:\n  log_format: xml\n",
		"cert without key":  "server:\n  tls_cert_file: a.pem\n",
		"client ca alone":   "server:\n  tls_client_ca_file: ca.pem\n",
		"tls, but http":     "server:\n  tls_cert_file: a.pem\n  tls_key_file: a.key\n  advertise_url: http://a:9090\n",
		"odd collector":     "telemetry:\n  otlp_endpoint: localhost:4318\n",
		"ratio above one":   "telemetry:\n  trace_ratio: 10\n",
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := Load(write(t, body), nil); err == nil {
				t.Fatalf("loaded %+v", got)
			}
		})
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml"), nil); err == nil {
		t.Fatal("loaded a missing file")
	}
	_, err := Load(write(t, "write:\n  max_batch_bites: 1MiB\n"), nil)
	if !strings.Contains(err.Error(), "line 2") || !strings.Contains(err.Error(), "max_batch_bites") {
		t.Fatalf("error does not point at the key: %v", err)
	}
}

func TestTheBudgetSwitch(t *testing.T) {
	for _, c := range []struct {
		body, env     string
		remote, local bool
	}{
		{"", "", true, false},
		{"budget:\n  enabled: auto\n", "", true, false},
		{"budget:\n  enabled: true\n", "", true, true},
		{"budget:\n  enabled: false\n", "", false, false},
		{"budget:\n  enabled: false\n", "PIPBERRY_BUDGET_ENABLED=true", true, true},
		{"budget:\n  enabled: true\n", "PIPBERRY_BUDGET_ENABLED=auto", true, false},
	} {
		got, err := Load(write(t, c.body), []string{c.env})
		if err != nil {
			t.Fatal(err)
		}
		if on := got.Budget.Enabled; on.For(false) != c.remote || on.For(true) != c.local {
			t.Errorf("%q %q: %q", c.body, c.env, on)
		}
	}
}

func TestOriginsAreAListInTheFileAndInTheEnvironment(t *testing.T) {
	file := write(t, "server:\n  allow_origins: [https://app.example.com, \"http://localhost:3000\", localhost]\n")
	for env, want := range map[string]List{
		"":                                {"https://app.example.com", "http://localhost:3000", "localhost"},
		"PIPBERRY_SERVER_ALLOW_ORIGINS=*": {"*"},
		"PIPBERRY_SERVER_ALLOW_ORIGINS=":  {},
	} {
		if got, err := Load(file, []string{env}); err != nil || !cmp.Equal(got.Server.AllowOrigins, want) {
			t.Errorf("%q: %q %v, want %q", env, got.Server.AllowOrigins, err, want)
		}
	}
}

func TestMemoryProviderNeedsNoBucket(t *testing.T) {
	if _, err := Load(write(t, "storage:\n  provider: memory\n  bucket: \"\"\n"), nil); err != nil {
		t.Fatal(err)
	}
}

func TestEnvironmentOverrides(t *testing.T) {
	env := []string{
		"PIPBERRY_WRITE_MAX_BATCH_DELAY=100ms",
		"PIPBERRY_WRITE_MAX_BATCH_BYTES=1MiB",
		"PIPBERRY_STORAGE_BUCKET=other",
		"PIPBERRY_STORAGE_PATH_STYLE=false",
		"PIPBERRY_CLUSTER=from-env",
		"PIPBERRY_CHECKPOINT_EVERY_GENERATIONS=50",
		"PIPBERRY_SIMULATION_SEED=42",
		"PIPBERRY_BUDGET_MAX_SPEND_USD=0",
		"PIPBERRY_SERVER_ALLOW_ORIGINS=https://app.example.com, localhost",
		"PIPBERRY_SERVER=http://ignored:1",
		"PIPBERRY_S3_ACCESS_KEY=ignored",
		"HOME=/tmp",
	}
	got, err := Load(write(t, "cluster: from-file\nwrite:\n  max_batch_delay: 10ms\n"), env)
	if err != nil {
		t.Fatal(err)
	}
	want := Defaults()
	want.Cluster, want.Storage.Bucket, want.Storage.PathStyle = "from-env", "other", false
	want.Write.MaxBatchDelay, want.Write.MaxBatchBytes = Duration(100*time.Millisecond), 1<<20
	want.Checkpoint.EveryGenerations, want.Simulation.Seed = 50, 42
	want.Server.AllowOrigins = List{"https://app.example.com", "localhost"}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatal(diff)
	}
	for _, bad := range []string{"PIPBERRY_WRITE_MAX_BATCH_DELAY=fast", "PIPBERRY_GC_PRUNE_CHAIN=perhaps", "PIPBERRY_SIMULATION_SEED=-3", "PIPBERRY_READ_CACHE=big"} {
		if _, err := Load("", []string{bad}); err == nil || !strings.Contains(err.Error(), strings.SplitN(bad, "=", 2)[0]) {
			t.Errorf("%s: %v", bad, err)
		}
	}
	if keys := EnvKeys(); !contains(keys, "PIPBERRY_WRITE_MAX_BATCH_DELAY") || !contains(keys, "PIPBERRY_CLUSTER") || len(keys) < 30 {
		t.Fatalf("env keys %v", keys)
	}
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func TestSizes(t *testing.T) {
	for in, want := range map[string]Size{
		"0": 0, "512": 512, "4MiB": 4 << 20, "1KiB": 1 << 10, "2GiB": 2 << 30, "1TiB": 1 << 40,
		"10B": 10, "1KB": 1000, "3MB": 3_000_000, "1GB": 1_000_000_000, "8 MiB": 8 << 20,
	} {
		var s Size
		if err := s.UnmarshalText([]byte(in)); err != nil || s != want {
			t.Errorf("%q: %d %v", in, s, err)
		}
	}
	for _, bad := range []string{"", "-1", "1.5MiB", "MiB", "4mib", "1PiB0", "99999999999TiB"} {
		var s Size
		if err := s.UnmarshalText([]byte(bad)); err == nil {
			t.Errorf("parsed %q as %d", bad, s)
		}
	}
	for in, want := range map[Size]string{0: "0", 512: "512B", 4 << 20: "4MiB", 1536: "1536B", 1 << 30: "1GiB"} {
		if got := in.String(); got != want {
			t.Errorf("%d prints %q, want %q", in, got, want)
		}
	}
}
