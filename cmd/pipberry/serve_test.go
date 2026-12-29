package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/format"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type running struct {
	url            string
	stdout, stderr *syncBuffer
	stop           func() int
}

// start runs a serving command until the test stops it, and waits for the
// line that names its URL.
func start(t *testing.T, args ...string) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{stdout: &syncBuffer{}, stderr: &syncBuffer{}}
	exit := make(chan int, 1)
	go func() { exit <- runContext(ctx, append(args, "--json"), r.stdout, r.stderr) }()
	var once sync.Once
	code := -1
	r.stop = func() int {
		once.Do(func() {
			cancel()
			select {
			case code = <-exit:
			case <-time.After(20 * time.Second):
				t.Error("agent did not stop")
			}
		})
		return code
	}
	t.Cleanup(func() { r.stop() })
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var info serving
		if out := r.stdout.String(); strings.HasSuffix(out, "}\n") && json.Unmarshal([]byte(out), &info) == nil {
			r.url = info.URL
			return r
		}
		select {
		case c := <-exit:
			t.Fatalf("%v exited %d before serving: %s", args, c, r.stderr.String())
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatalf("%v never served: %s", args, r.stderr.String())
	return nil
}

func (r *running) client() pipberryv1connect.LogServiceClient {
	return pipberryv1connect.NewLogServiceClient(http.DefaultClient, r.url)
}

func roundTrip(t *testing.T, c pipberryv1connect.LogServiceClient, token string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	auth := func(h http.Header) {
		if token != "" {
			h.Set("Authorization", "Bearer "+token)
		}
	}
	create := connect.NewRequest(&pipberryv1.CreateTopicRequest{Name: "orders", Partitions: 2})
	auth(create.Header())
	if _, err := c.CreateTopic(ctx, create); err != nil {
		t.Fatal(err)
	}
	produce := connect.NewRequest(&pipberryv1.ProduceRequest{Topic: "orders", Partition: 1, ProducerId: []byte{0x01, 0x95, 15: 7}, Records: []*pipberryv1.Record{{Value: []byte("hi")}}})
	auth(produce.Header())
	res, err := c.Produce(ctx, produce)
	if err != nil || res.Msg.Result != pipberryv1.Result_RESULT_COMMITTED {
		t.Fatalf("produce %+v %v", res, err)
	}
	fetch := connect.NewRequest(&pipberryv1.FetchRequest{Topic: "orders", Partition: 1, Mode: pipberryv1.ReadMode_READ_MODE_FRESH})
	auth(fetch.Header())
	got, err := c.Fetch(ctx, fetch)
	if err != nil || len(got.Msg.Records) != 1 || string(got.Msg.Records[0].Value) != "hi" {
		t.Fatalf("fetch %+v %v", got, err)
	}
}

// allowed is whether a page of origin may call the agent from a browser.
func (r *running) allowed(t *testing.T, origin string) bool {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, r.url+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Origin", origin)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	return res.Header.Get("Access-Control-Allow-Origin") != ""
}

func TestWhichPagesMayUseAnAgent(t *testing.T) {
	const here, app = "http://localhost:5173", "https://app.example.com"
	conf := filepath.Join(t.TempDir(), "pipberry.yaml")
	if err := os.WriteFile(conf, []byte("storage: {provider: memory}\nserver: {allow_origins: ["+app+"]}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		args            []string
		onHere, elseApp bool
	}{
		{[]string{"dev"}, true, false},
		{[]string{"dev", "--allow-origin", app}, false, true},
		{[]string{"dev", "--allow-origin", app, "--allow-origin", "localhost"}, true, true},
		{[]string{"server", "start"}, false, false},
		{[]string{"server", "start", "--config", conf}, false, true},
	} {
		if c.args[0] == "server" {
			t.Setenv("PIPBERRY_STORAGE_PROVIDER", "memory")
		}
		r := start(t, append(c.args, "--listen", "127.0.0.1:0")...)
		if a, b := r.allowed(t, here), r.allowed(t, app); a != c.onHere || b != c.elseApp {
			t.Errorf("%v: %s %v, %s %v", c.args, here, a, app, b)
		}
		r.stop()
	}
	var out, errs syncBuffer
	if code := runContext(context.Background(), []string{"dev", "--listen", "127.0.0.1:0", "--allow-origin", "app.example.com"}, &out, &errs); code != 2 || !strings.Contains(errs.String(), "app.example.com") {
		t.Errorf("no origin at all: exit %d, %s", code, errs.String())
	}
}

func TestDevServesAndStopsCleanly(t *testing.T) {
	r := start(t, "dev", "--listen", "127.0.0.1:0")
	ag, err := r.client().DescribeAgent(context.Background(), connect.NewRequest(&pipberryv1.DescribeAgentRequest{}))
	if err != nil || ag.Msg.AgentId != "dev" || ag.Msg.Cluster != "dev" || ag.Msg.Version != version {
		t.Fatalf("agent %+v %v", ag, err)
	}
	roundTrip(t, r.client(), "")
	if code := r.stop(); code != 0 {
		t.Fatalf("exit %d: %s", code, r.stderr.String())
	}
}

func TestDevRefusesABusyAddress(t *testing.T) {
	r := start(t, "dev", "--listen", "127.0.0.1:0")
	addr := strings.TrimPrefix(r.url, "http://")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"dev", "--listen", addr}, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "address already in use") {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
}

func writeFile(t *testing.T, name, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestServerStartWithTokens(t *testing.T) {
	tokens := writeFile(t, "tokens", "# operators\nsecret-1\n\nsecret-2\n")
	cfg := writeFile(t, "pipberry.yaml", "cluster: test\nstorage:\n  provider: memory\nserver:\n  agent_id: a1\n  tokens_file: "+tokens+"\n")
	r := start(t, "server", "start", "--config", cfg, "--listen", "127.0.0.1:0")
	var info serving
	if err := json.Unmarshal([]byte(r.stdout.String()), &info); err != nil || info.Agent != "a1" || info.Cluster != "test" || !info.Auth {
		t.Fatalf("serving %+v %v", info, err)
	}
	if _, err := r.client().ListTopics(context.Background(), connect.NewRequest(&pipberryv1.ListTopicsRequest{})); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("no token: %v", err)
	}
	roundTrip(t, r.client(), "secret-2")
	if code := r.stop(); code != 0 {
		t.Fatalf("exit %d", code)
	}
}

func TestServerStartRefusals(t *testing.T) {
	src, err := os.ReadFile("../../profiles/minio.yaml")
	if err != nil {
		t.Fatal(err)
	}
	unsupported := writeFile(t, "bad.yaml", strings.Replace(string(src), "authoritative_mode: supported", "authoritative_mode: unsupported", 1))
	cases := []struct {
		name, config string
		extra        []string
		code         int
		want         string
	}{
		{"billed endpoint", "storage:\n  endpoint: https://acct.r2.cloudflarestorage.com\n  profile: cloudflare-r2\n", nil, 2, "may be billed, pass --allow-spend"},
		{"aws default", "storage:\n  endpoint: \"\"\n  profile: aws-s3\n", nil, 2, "refusing the AWS default endpoint"},
		{"unsupported provider", "storage:\n  profile: " + unsupported + "\n", nil, 1, "--allow-unsafe"},
		{"unknown profile", "storage:\n  profile: gcs\n", nil, 2, "unknown profile"},
		{"bad config", "write:\n  max_batch_bites: 1MiB\n", nil, 2, "max_batch_bites"},
		{"empty tokens file", "storage:\n  provider: memory\nserver:\n  tokens_file: " + writeFile(t, "empty", "# none\n") + "\n", nil, 1, "holds no tokens"},
		{"missing tokens file", "storage:\n  provider: memory\nserver:\n  tokens_file: /nonexistent/tokens\n", nil, 1, "tokens_file"},
		{"bad listen", "storage:\n  provider: memory\n", []string{"--listen", "nope"}, 1, "nope"},
	}
	for _, c := range cases {
		var stdout, stderr bytes.Buffer
		args := append([]string{"server", "start", "--config", writeFile(t, "c.yaml", c.config)}, c.extra...)
		if code := run(args, &stdout, &stderr); code != c.code || !strings.Contains(stderr.String(), c.want) {
			t.Errorf("%s: exit %d stderr %q", c.name, code, stderr.String())
		}
	}
}

func TestServerStartEnvOverrides(t *testing.T) {
	t.Setenv("PIPBERRY_STORAGE_PROVIDER", "memory")
	t.Setenv("PIPBERRY_SERVER_AGENT_ID", "from-env")
	t.Setenv("PIPBERRY_SERVER_TOKENS", " t1 , t2 ")
	r := start(t, "server", "start", "--listen", "127.0.0.1:0")
	if !strings.Contains(r.stdout.String(), `"agent": "from-env"`) {
		t.Fatalf("serving %s", r.stdout.String())
	}
	roundTrip(t, r.client(), "t2")
}

func TestHostAgentIDIsAValidID(t *testing.T) {
	id := hostAgentID()
	if id == "" || strings.ContainsAny(id, " ./") {
		t.Fatalf("agent id %q", id)
	}
}

func TestStorageCheckFromConfig(t *testing.T) {
	code, res := checkJSON(t, "--config", writeFile(t, "m.yaml", "storage:\n  provider: memory\n"))
	if code != 0 || !res.OK || res.Target != "memory store, profile s3-strong" {
		t.Fatalf("exit %d %+v", code, res)
	}
	code, res = checkJSON(t, "--config", writeFile(t, "r.yaml", "storage:\n  endpoint: https://acct.r2.cloudflarestorage.com\n  bucket: b\n  profile: cloudflare-r2\n"), "--dry-run")
	if code != 0 || !strings.Contains(res.Target, "s3 bucket b under pipberry/cluster-a/storage-check/") || !strings.Contains(res.Target, "r2.cloudflarestorage.com") {
		t.Fatalf("exit %d %+v", code, res)
	}
	if code, _, errOut := check(t, "--config", writeFile(t, "r.yaml", "storage:\n  endpoint: https://acct.r2.cloudflarestorage.com\n  profile: cloudflare-r2\n")); code != 2 || !strings.Contains(errOut, "--allow-spend") {
		t.Fatalf("billed config: %d %q", code, errOut)
	}
	if code, _, errOut := check(t, "--config", writeFile(t, "r.yaml", "cluster: a b\n")); code != 2 || !strings.Contains(errOut, "cluster") {
		t.Fatalf("bad config: %d %q", code, errOut)
	}
}

func TestTheCommitDeadlineReachesWritersAndTheCatalog(t *testing.T) {
	cfg, err := config.Load("", []string{"PIPBERRY_STORAGE_COMMIT_DEADLINE=7s"})
	if err != nil {
		t.Fatal(err)
	}
	ac := agentConfig(serveOptions{cfg: cfg, bucket: inMemory()}, nil, &net.TCPAddr{}, nil)
	if ac.Writer.CommitDeadline != 7*time.Second || ac.Catalog.Deadline != 7*time.Second {
		t.Fatalf("writer %v, catalog %v", ac.Writer.CommitDeadline, ac.Catalog.Deadline)
	}
}

func TestTheAdvertisedURLIsOneOthersCanReach(t *testing.T) {
	host, err := os.Hostname()
	if err != nil {
		t.Skip(err)
	}
	for _, tc := range []struct {
		configured config.Server
		ip         net.IP
		want       string
	}{
		{config.Server{}, net.IPv4(127, 0, 0, 1), "http://127.0.0.1:9090"},
		{config.Server{}, net.IPv4(10, 0, 0, 7), "http://10.0.0.7:9090"},
		{config.Server{}, net.IPv6loopback, "http://[::1]:9090"},
		{config.Server{}, net.IPv4zero, "http://" + host + ":9090"},
		{config.Server{}, net.IPv6unspecified, "http://" + host + ":9090"},
		{config.Server{AdvertiseURL: "https://a.example.com"}, net.IPv4zero, "https://a.example.com"},
		{config.Server{TLSCertFile: "a.pem"}, net.IPv4(10, 0, 0, 7), "https://10.0.0.7:9090"},
		{config.Server{TLSCertFile: "a.pem"}, net.IPv4zero, "https://" + host + ":9090"},
	} {
		got := advertised(tc.configured, &net.TCPAddr{IP: tc.ip, Port: 9090})
		if got != tc.want {
			t.Errorf("%+v on %v: %s, want %s", tc.configured, tc.ip, got, tc.want)
		}
		if err := format.ValidateEndpoint(got); err != nil {
			t.Error(err)
		}
	}
}

func TestWhereTheBudgetIsOn(t *testing.T) {
	cfg := config.Defaults().Budget
	if caps, on := perRun(cfg, false); !on || caps.ClassA != 100_000 || caps.ClassB != 1_000_000 {
		t.Fatalf("a store that bills: %+v %v", caps, on)
	}
	if caps, on := perRun(cfg, true); on || caps != (budget.Spent{}) {
		t.Fatalf("a local store: %+v %v", caps, on)
	}
	cfg.Enabled = "true"
	if caps, on := perRun(cfg, true); !on || caps.ClassA != 100_000 {
		t.Fatalf("a local store that is capped on purpose: %+v %v", caps, on)
	}
	cfg.Enabled = "false"
	if _, on := perRun(cfg, false); on {
		t.Fatal("a budget that is off")
	}
}

func TestAnIdleHour(t *testing.T) {
	cfg := config.Defaults()
	if got := idleHour(cfg); got != (budget.Spent{ClassA: 1800 + 720}) {
		t.Fatalf("%+v", got)
	}
	cfg.Liveness.HeartbeatInterval, cfg.Liveness.ListingInterval = config.Duration(10*time.Second), config.Duration(20*time.Second)
	if got := idleHour(cfg); got != (budget.Spent{ClassA: 360 + 180}) {
		t.Fatalf("a quieter agent: %+v", got)
	}
}
