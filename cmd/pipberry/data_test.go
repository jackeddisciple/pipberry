package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

type cliRun struct {
	code           int
	stdout, stderr string
}

func pb(t *testing.T, args ...string) cliRun {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return cliRun{code, stdout.String(), stderr.String()}
}

func (r cliRun) ok(t *testing.T) cliRun {
	t.Helper()
	if r.code != 0 {
		t.Fatalf("exit %d\nstdout %s\nstderr %s", r.code, r.stdout, r.stderr)
	}
	return r
}

func TestDataCommands(t *testing.T) {
	srv := "--server=" + start(t, "dev", "--listen", "127.0.0.1:0").url
	out := pb(t, "topic", "create", "orders", "--partitions", "4", "--retention", "7d", srv).ok(t).stdout
	if out != "created topic orders with 4 partitions\n" {
		t.Fatalf("create: %q", out)
	}
	if out := pb(t, "topic", "create", "orders", "--partitions", "4", "--retention", "168h", srv).ok(t).stdout; !strings.Contains(out, "already exists") {
		t.Fatalf("repeat create: %q", out)
	}
	if r := pb(t, "topic", "create", "orders", "--partitions", "5", srv); r.code != 1 || !strings.Contains(r.stderr, "topic exists with a different configuration") || strings.Count(r.stderr, "pipberry:") != 1 {
		t.Fatalf("clash: %+v", r)
	}
	desc := pb(t, "topic", "describe", "orders", srv).ok(t).stdout
	for _, want := range []string{"topic:             orders", "partitions:        4", "retention:         7d", "retention bytes:   unlimited", "max record bytes:  1MiB", "revision:          1"} {
		if !strings.Contains(desc, want) {
			t.Errorf("describe lacks %q:\n%s", want, desc)
		}
	}
	events := filepath.Join(t.TempDir(), "events.jsonl")
	if err := os.WriteFile(events, []byte(`{"key": "order-2", "value": {"id": 2}}

{"key": "order-6", "value": "plain text", "headers": {"b": "2", "a": "1"}}
{"value": "unkeyed", "partition": 3}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	out = pb(t, "produce", "orders", "--file", events, srv).ok(t).stdout
	if out != "produced 3 records to orders\n  partition 0: 2 records at offsets 0..1\n  partition 3: 1 records at offsets 0..0\n" {
		t.Fatalf("produce: %q", out)
	}
	if out := pb(t, "consume", "orders", "--partition", "0", "--from", "beginning", srv).ok(t).stdout; out != "0\torder-2\t{\"id\":2}\n1\torder-6\tplain text\n" {
		t.Fatalf("consume: %q", out)
	}
	line := strings.Split(pb(t, "consume", "orders", "-p", "0", "--from", "1", "--fresh", "--json", srv).ok(t).stdout, "\n")[0]
	var rec consumedRecord
	if err := json.Unmarshal([]byte(line), &rec); err != nil || rec.Offset != 1 || *rec.Key != "order-6" || *rec.Value != "plain text" || rec.Headers["a"] != "1" || rec.Timestamp.IsZero() {
		t.Fatalf("consume --json: %s %v", line, err)
	}
	if out := pb(t, "consume", "orders", "-p", "3", "--max", "1", srv).ok(t).stdout; out != "0\t\tunkeyed\n" {
		t.Fatalf("unkeyed: %q", out)
	}
	if out := pb(t, "consume", "orders", "-p", "0", "--from", "end", srv).ok(t).stdout; out != "" {
		t.Fatalf("from end: %q", out)
	}
	part := pb(t, "partition", "describe", "orders", "0", srv).ok(t).stdout
	for _, want := range []string{"commit group:     orders.g0", "owner:            dev", "epoch:            1", "head generation:  2", "next offset:      2", "state:            serving"} {
		if !strings.Contains(part, want) {
			t.Errorf("partition describe lacks %q:\n%s", want, part)
		}
	}
	if out := pb(t, "topic", "alter", "orders", "--partitions", "6", srv).ok(t).stdout; out != "altered topic orders: revision 2, 6 partitions\n" {
		t.Fatalf("alter: %q", out)
	}
	if out := pb(t, "topic", "alter", "orders", "--partitions", "6", srv).ok(t).stdout; out != "topic orders unchanged\n" {
		t.Fatalf("repeat alter: %q", out)
	}
	pb(t, "topic", "create", "audit", srv).ok(t)
	if out := pb(t, "topic", "list", srv).ok(t).stdout; !strings.Contains(out, "audit   1           1         forever    1MiB") || !strings.Contains(out, "orders  6           2         7d") {
		t.Fatalf("list:\n%s", out)
	}
	status := pb(t, "status", srv).ok(t).stdout
	if !strings.Contains(status, "dev    live   7       dev      "+version) || strings.Count(status, "serving") != 7 || !strings.Contains(status, "orders  0          serving  dev    1      2     2") {
		t.Fatalf("status:\n%s", status)
	}
	var st struct {
		Agents     []map[string]any `json:"agents"`
		Partitions []map[string]any `json:"partitions"`
	}
	if err := json.Unmarshal([]byte(pb(t, "status", "--json", srv).ok(t).stdout), &st); err != nil || len(st.Agents) != 1 || len(st.Partitions) != 7 {
		t.Fatalf("status --json: %+v %v", st, err)
	}
}

func TestProduceChecksEveryLineFirst(t *testing.T) {
	srv := "--server=" + start(t, "dev", "--listen", "127.0.0.1:0").url
	pb(t, "topic", "create", "orders", srv).ok(t)
	for name, body := range map[string]string{
		"bad json":      "{\"value\": \"a\"}\n{\"value\": \"b\"}\n{nope\n",
		"no value":      "{\"value\": \"a\"}\n{\"key\": \"k\"}\n",
		"unknown field": "{\"value\": \"a\", \"vaule\": 1}\n",
		"two objects":   "{\"value\": \"a\"} {\"value\": \"b\"}\n",
		"empty":         "\n\n",
	} {
		f := filepath.Join(t.TempDir(), "e.jsonl")
		if err := os.WriteFile(f, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if r := pb(t, "produce", "orders", "-f", f, srv); r.code != 1 || r.stderr == "" {
			t.Errorf("%s: %+v", name, r)
		}
	}
	if out := pb(t, "consume", "orders", srv).ok(t).stdout; out != "" {
		t.Fatalf("a rejected file wrote records: %q", out)
	}
	f := filepath.Join(t.TempDir(), "e.jsonl")
	_ = os.WriteFile(f, []byte(`{"value": "x"}`+"\n"), 0o600)
	if r := pb(t, "produce", "nope", "-f", f, srv); r.code != 1 || !strings.Contains(r.stderr, "topic not found") {
		t.Fatalf("missing topic: %+v", r)
	}
	if r := pb(t, "produce", "orders", "-f", f, "--partition", "9", srv); r.code != 1 || !strings.Contains(r.stderr, "--partition 9: orders has 1 partitions") {
		t.Fatalf("missing partition: %+v", r)
	}
}

func TestClientCommandsWithoutAnAgent(t *testing.T) {
	r := start(t, "dev", "--listen", "127.0.0.1:0")
	url := r.url
	r.stop()
	for _, args := range [][]string{{"topic", "list"}, {"status"}, {"consume", "orders"}, {"partition", "describe", "orders", "0"}} {
		t.Run(args[0], func(t *testing.T) {
			t.Parallel()
			if got := pb(t, append(args, "--server", url)...); got.code != 1 || !strings.Contains(got.stderr, "start an agent with pipberry dev") {
				t.Errorf("%v: %+v", args, got)
			}
		})
	}
}

func TestOnlyAnAgentNearbyIsWaitedFor(t *testing.T) {
	for urls, want := range map[string]bool{
		"http://localhost:9090": true, "http://127.0.0.1:1": true, "https://[::1]:9090": true, "http://10.0.0.7:9090": false,
		"http://agents.example.com": false, "http://localhost:9090,http://10.0.0.7:9090": false, "": false,
	} {
		if got := nearby(strings.Split(urls, ",")); got != want {
			t.Errorf("%q: %v", urls, got)
		}
	}
}

func TestDataCommandUsage(t *testing.T) {
	for _, args := range [][]string{
		{"topic"}, {"topic", "create"}, {"topic", "describe", "a", "b"}, {"topic", "alter", "orders"},
		{"topic", "create", "x", "--retention", "soon"}, {"topic", "create", "x", "--max-record-bytes", "big"},
		{"consume", "orders", "--from", "middle"}, {"partition", "describe", "orders", "zero"}, {"partition"},
		{"produce"}, {"debug"}, {"debug", "chain"}, {"debug", "chain", "a/b"},
		{"debug", "chain", "orders.g0", "--dir", "x", "--config", "y"},
	} {
		if got := pb(t, args...); got.code != 2 {
			t.Errorf("%v: %+v", args, got)
		}
	}
}

func TestRetention(t *testing.T) {
	for in, want := range map[string]int64{"forever": 0, "0": 0, "7d": 7 * 86400000, "12h": 12 * 3600000, "1500ms": 1500} {
		got, err := parseRetention(in)
		if err != nil || got != want {
			t.Errorf("%s: %d %v", in, got, err)
		}
		if back, _ := parseRetention(formatRetention(got)); back != got {
			t.Errorf("%s does not round trip through %q", in, formatRetention(got))
		}
	}
	for _, bad := range []string{"", "-1d", "xd", "1us", "1w"} {
		if _, err := parseRetention(bad); err == nil {
			t.Errorf("parsed %q", bad)
		}
	}
}

func copyTree(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(dst, rel), 0o755)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), b, 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

func TestDebugChain(t *testing.T) {
	snap := "../../testdata/formats/snapshot"
	out := pb(t, "debug", "chain", "orders.g0", "--dir", snap).ok(t).stdout
	if !strings.Contains(out, "3    epoch_change  2      agent-b") || !strings.HasSuffix(out, "head 6, epoch 3, owner agent-c\n") {
		t.Fatalf("chain:\n%s", out)
	}
	lines := strings.Split(strings.TrimSpace(pb(t, "debug", "chain", "orders.g0", "--dir", snap, "--from", "5", "--json").ok(t).stdout), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], `"gen":5`) {
		t.Fatalf("json from 5: %q", lines)
	}
	broken := copyTree(t, snap)
	key := filepath.Join(broken, "cg/orders.g0/log/00000000000000000004.json")
	b, err := os.ReadFile(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, bytes.Replace(b, []byte(`"gen":3,"sha256":"d`), []byte(`"gen":3,"sha256":"e`), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	r := pb(t, "debug", "chain", "orders.g0", "--dir", broken)
	if r.code != 1 || !strings.Contains(r.stderr, "orders.g0 generation 4") || !strings.Contains(r.stdout, "3    epoch_change") || strings.Contains(r.stdout, "4    trim") {
		t.Fatalf("broken link: %+v", r)
	}
	if r := pb(t, "debug", "chain", "orders.g9", "--dir", snap); r.code != 1 || !strings.Contains(r.stderr, "no commit records for orders.g9") {
		t.Fatalf("missing group: %+v", r)
	}
	t.Setenv("PIPBERRY_STORAGE_PROVIDER", "memory")
	if r := pb(t, "debug", "chain", "orders.g0"); r.code != 2 || !strings.Contains(r.stderr, "in-memory store") {
		t.Fatalf("memory config: %+v", r)
	}
}

// Partitions are checked against the topic before anything is sent, and a
// missing topic is reported once, not once per line.
func TestProduceChecksTheTopicFirst(t *testing.T) {
	srv := "--server=" + start(t, "dev", "--listen", "127.0.0.1:0").url
	pb(t, "topic", "create", "two", "--partitions", "2", srv).ok(t)
	dir := t.TempDir()
	lines := filepath.Join(dir, "lines.jsonl")
	if err := os.WriteFile(lines, []byte("{\"value\": \"a\"}\n{\"value\": \"b\", \"partition\": 9}\n{\"value\": \"c\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	plain := filepath.Join(dir, "plain.jsonl")
	if err := os.WriteFile(plain, []byte("{\"value\": \"a\"}\n{\"value\": \"b\"}\n{\"value\": \"c\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		args []string
		code int
		want string
	}{
		"missing topic":        {[]string{"produce", "nosuch", "-f", plain}, 1, "topic not found"},
		"flag past the end":    {[]string{"produce", "two", "-f", plain, "--partition", "7"}, 1, "two has 2 partitions"},
		"line past the end":    {[]string{"produce", "two", "-f", lines}, 1, "line 2: partition 9, two has 2 partitions"},
		"flag beyond uint32":   {[]string{"produce", "two", "-f", plain, "--partition", "4294967296"}, 2, "partition"},
		"negative flag":        {[]string{"produce", "two", "-f", plain, "--partition", "-5"}, 2, "partition"},
		"negative max":         {[]string{"consume", "two", "--max", "-1"}, 2, "--max"},
		"empty server address": {[]string{"topic", "list", "--server", " , "}, 2, "--server"},
	} {
		r := pb(t, append(c.args, srv)...)
		if c.args[0] == "topic" {
			r = pb(t, c.args...)
		}
		if r.code != c.code || !strings.Contains(r.stderr, c.want) || strings.Count(strings.TrimSpace(r.stderr), "\n") > 1 {
			t.Errorf("%s: exit %d, stderr %q", name, r.code, r.stderr)
		}
	}
	for p := range 2 {
		if out := pb(t, "consume", "two", "-p", strconv.Itoa(p), srv).ok(t).stdout; out != "" {
			t.Fatalf("a refused produce wrote to partition %d: %q", p, out)
		}
	}
	url := strings.TrimPrefix(srv, "--server=")
	if out := pb(t, "topic", "list", "--server", url+" , "+url+",").ok(t).stdout; !strings.Contains(out, "two") {
		t.Fatalf("a spaced server list: %q", out)
	}
}

// The producer rules come from the topic's first revision. A missing one is
// said out loud; an unreadable one stops the check rather than guess.
func TestDebugChainNeedsTheTopicRules(t *testing.T) {
	snap := copyTree(t, "../../testdata/formats/snapshot")
	rev := filepath.Join(snap, "topics/orders/rev-0000000001.json")
	if err := os.Chmod(rev, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadFile(rev); err == nil {
		t.Skip("running with privileges that ignore file modes")
	}
	if r := pb(t, "debug", "chain", "orders.g0", "--dir", snap); r.code != 1 || !strings.Contains(r.stderr, "rev-0000000001.json") || r.stdout != "" {
		t.Fatalf("unreadable revision: %+v", r)
	}
	if err := os.Remove(rev); err != nil {
		t.Fatal(err)
	}
	r := pb(t, "debug", "chain", "orders.g0", "--dir", snap).ok(t)
	if !strings.Contains(r.stderr, "default producer rules") || !strings.HasSuffix(r.stdout, "owner agent-c\n") {
		t.Fatalf("missing revision: %+v", r)
	}
}
