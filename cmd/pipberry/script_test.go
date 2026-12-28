package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rogpeppe/go-internal/testscript"

	"github.com/jackeddisciple/pipberry/internal/audit/audittest"
	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/freeport"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3/s3test"
	"github.com/jackeddisciple/pipberry/internal/tlstest"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

func TestMain(m *testing.M) {
	testscript.Main(m, map[string]func(){"pipberry": main})
}

// scripts runs every .txtar in dir with the test binary as pipberry.
// UPDATE_GOLDEN=1 rewrites the golden sections that differ.
func scripts(t *testing.T, dir string) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	verify := audittest.Program(t)
	testscript.Run(t, testscript.Params{
		Dir:                 dir,
		RequireExplicitExec: true,
		UpdateScripts:       os.Getenv("UPDATE_GOLDEN") != "",
		Setup: func(e *testscript.Env) error {
			e.Values[paidKey{}] = new(*s3test.Server)
			e.Setenv("REPO", root)
			e.Setenv("PIPBERRY_VERIFY", verify)
			e.Setenv("PIPBERRY_BUDGET_FILE", filepath.Join(e.WorkDir, "budget.json"))
			if proxy := filepath.Join(root, "bin", faultproxy.Program); fileExists(proxy) {
				e.Setenv("PIPBERRY_TOXIPROXY", proxy)
			}
			for k, def := range map[string]string{"PIPBERRY_S3_ENDPOINT": devMinIO, "PIPBERRY_S3_ACCESS_KEY": devAccessKey, "PIPBERRY_S3_SECRET_KEY": devSecretKey} {
				e.Setenv(k, cmpOr(os.Getenv(k), def))
			}
			src, err := os.ReadFile(filepath.Join(root, "examples", "orders.jsonl"))
			if err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Join(e.WorkDir, "examples"), 0o755); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(e.WorkDir, "examples", "orders.jsonl"), src, 0o600)
		},
		Cmds: map[string]func(*testscript.TestScript, bool, []string){
			"eventually":   eventually,
			"rerun":        rerun,
			"freeport":     setFreePort,
			"waitfor":      waitfor,
			"runid":        runid,
			"commits":      commits,
			"paidstore":    paidstore,
			"localstore":   localstore,
			"empty":        empty,
			"fetch":        fetch,
			"booked":       booked,
			"certificates": certificates,
			"readenv":      readenv,
			"append":       appendTo,
			"minio-role":   func(ts *testscript.TestScript, neg bool, args []string) { minioRole(ts, root, neg, args) },
		},
	})
}

func TestScripts(t *testing.T) { scripts(t, "testdata/script") }

// freeport VAR sets VAR to a TCP port for a server.
func setFreePort(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: freeport VAR")
	}
	port, err := freeport.Get()
	ts.Check(err)
	ts.Setenv(args[0], port)
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func cmpOr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// readenv VAR FILE sets VAR to what is in FILE, or stdout or stderr.
func readenv(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 2 {
		ts.Fatalf("usage: readenv VAR FILE")
	}
	ts.Setenv(args[0], strings.TrimSpace(ts.ReadFile(args[1])))
}

// append FILE FROM adds what is in FROM, or stdout or stderr, to FILE.
func appendTo(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 2 {
		ts.Fatalf("usage: append FILE FROM")
	}
	ts.Check(os.WriteFile(ts.MkAbs(args[0]), []byte(ts.ReadFile(args[0])+ts.ReadFile(args[1])), 0o600))
}

// certificates NAME... writes ca.pem, and NAME.pem and NAME.key signed by it.
func certificates(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) == 0 {
		ts.Fatalf("usage: certificates NAME...")
	}
	ca, err := tlstest.New(ts.MkAbs("."), "ca")
	ts.Check(err)
	for _, name := range args {
		_, _, err := ca.Issue(name)
		ts.Check(err)
	}
}

var runs atomic.Uint64

// runid VAR sets VAR to what no other script and no other run gets, for
// prefixes and users. Scripts that start together may read the same time.
func runid(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: runid VAR")
	}
	ts.Setenv(args[0], fmt.Sprintf("%s-%d", time.Now().UTC().Format("20060102T150405.000000000"), runs.Add(1)))
}

// minio-role agent|collector USER PREFIX makes a user on the local MinIO
// that may do in pipberry-test what the role's policy says, below PREFIX.
// The user's secret is its name.
func minioRole(ts *testscript.TestScript, root string, neg bool, args []string) {
	if neg || len(args) != 3 {
		ts.Fatalf("usage: minio-role agent|collector USER PREFIX")
	}
	out, err := exec.Command("bash", filepath.Join(root, "scripts", "minio-role.sh"), args[0], args[1], args[1], "pipberry-test", args[2]).CombinedOutput()
	if err != nil {
		ts.Fatalf("minio-role: %v\n%s", err, out)
	}
}

type paidKey struct{}

// localstore VAR starts an empty store and sets VAR to its endpoint. It may be
// one that breaks its promises, such as nonatomic-create.
func localstore(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) == 0 || len(args) > 2 {
		ts.Fatalf("usage: localstore VAR [profile]")
	}
	cfg := memory.Config{RaceWindow: time.Minute}
	if len(args) == 2 {
		var err error
		cfg.Profile, err = memory.ParseProfile(args[1])
		ts.Check(err)
	}
	srv := s3test.NewWith(cfg)
	ts.Defer(srv.Close)
	*ts.Value(paidKey{}).(**s3test.Server) = srv
	ts.Setenv(args[0], srv.URL)
}

// empty fails unless the last store of localstore or paidstore has no
// object left.
func empty(ts *testscript.TestScript, neg bool, args []string) {
	if len(args) > 0 {
		ts.Fatalf("usage: [!] empty")
	}
	if n := len((*ts.Value(paidKey{}).(**s3test.Server)).Store.Snapshot()); (n == 0) == neg {
		ts.Fatalf("the store has %d objects", n)
	}
}

// paidstore starts an empty store that commands reach under any plain HTTP
// endpoint that is not on this machine, such as http://paid.example.com.
func paidstore(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) > 0 {
		ts.Fatalf("usage: paidstore")
	}
	srv := s3test.New()
	ts.Defer(srv.Close)
	*ts.Value(paidKey{}).(**s3test.Server) = srv
	ts.Setenv("HTTP_PROXY", srv.URL)
	// It speaks no TLS, but what goes astray must not leave this machine.
	ts.Setenv("HTTPS_PROXY", srv.URL)
	ts.Setenv("PIPBERRY_S3_ACCESS_KEY", "key")
	ts.Setenv("PIPBERRY_S3_SECRET_KEY", "secret")
}

// booked compares the ledger with what arrived at the paidstore: they have
// to be equal, or for ! booked the ledger says more.
func booked(ts *testscript.TestScript, neg bool, args []string) {
	if len(args) != 1 {
		ts.Fatalf("usage: [!] booked PROVIDER")
	}
	l := budget.Open(ts.Getenv("PIPBERRY_BUDGET_FILE"))
	b, err := l.Read()
	ts.Check(err)
	got, sent := b.Total(l.Month(), args[0]), budget.SpentOf((*ts.Value(paidKey{}).(**s3test.Server)).Usage())
	ts.Logf("booked %+v, sent %+v", got, sent)
	if got.ClassA < sent.ClassA || got.ClassB < sent.ClassB || (got == sent) == neg {
		ts.Fatalf("the ledger says %+v and %+v arrived", got, sent)
	}
}

// fetch URL FILE saves what a GET of the URL answers.
func fetch(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 2 {
		ts.Fatalf("usage: fetch URL FILE")
	}
	res, err := http.Get(args[0])
	ts.Check(err)
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	ts.Check(err)
	if res.StatusCode != http.StatusOK {
		ts.Fatalf("%s: %s", res.Status, raw)
	}
	ts.Check(os.WriteFile(ts.MkAbs(args[1]), raw, 0o600))
}

// commits TOPIC N makes N commits, one record in each.
func commits(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 2 {
		ts.Fatalf("usage: commits TOPIC N")
	}
	n, err := strconv.Atoi(args[1])
	ts.Check(err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, err := pipberry.Dial(ctx, ts.Getenv("PIPBERRY_SERVER"))
	ts.Check(err)
	p := c.Producer(args[0], pipberry.ProducerOptions{MaxBatchDelay: time.Millisecond})
	for range n {
		_, err := p.Send(ctx, pipberry.Record{Value: []byte("x")}).Wait(ctx)
		ts.Check(err)
	}
	ts.Check(p.Close(ctx))
}

// waitfor URL waits until GET URL answers 200; ! waitfor URL waits until
// nothing answers.
func waitfor(ts *testscript.TestScript, neg bool, args []string) {
	if len(args) != 1 {
		ts.Fatalf("usage: [!] waitfor URL")
	}
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		res, err := client.Get(args[0])
		up := err == nil && res.StatusCode == http.StatusOK
		if res != nil {
			res.Body.Close()
		}
		if up != neg {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	ts.Fatalf("%s did not %s in time", args[0], map[bool]string{false: "come up", true: "go away"}[neg])
}

// eventually REGEXP COMMAND... runs the command until a line of what it
// prints matches.
func eventually(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) < 2 {
		ts.Fatalf("usage: eventually REGEXP COMMAND...")
	}
	re, err := regexp.Compile("(?m)" + args[0])
	ts.Check(err)
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if ts.Exec(args[1], args[2:]...) == nil && re.MatchString(ts.ReadFile("stdout")) {
			return
		}
	}
	ts.Fatalf("%q never printed %q, but:\n%s", args[1:], args[0], ts.ReadFile("stdout"))
}

// rerun REGEXP COMMAND... runs the command, and once or twice more while
// something it prints matches.
func rerun(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) < 2 {
		ts.Fatalf("usage: rerun REGEXP COMMAND...")
	}
	re, err := regexp.Compile("(?m)" + args[0])
	ts.Check(err)
	for range 3 {
		ts.Check(ts.Exec(args[1], args[2:]...))
		if !re.MatchString(ts.ReadFile("stdout")) {
			return
		}
	}
}

// The quickstart script must run exactly the commands the README shows.
func TestScriptsMatchTheREADME(t *testing.T) {
	readme, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	for section, file := range map[string]string{"Quickstart": "quickstart.txtar", "Find a bug": "find_a_bug.txtar"} {
		script, err := os.ReadFile(filepath.Join("testdata", "script", file))
		if err != nil {
			t.Fatal(err)
		}
		_, block, ok := strings.Cut(string(readme), "## "+section+"\n\n```sh\n")
		block, _, _ = strings.Cut(block, "```")
		var want []string
		for line := range strings.Lines(block) {
			line, _, _ = strings.Cut(line, "#")
			line, _, _ = strings.Cut(line, ">")
			if _, piped, ok := strings.Cut(line, " | pipberry "); ok {
				line = "pipberry " + piped
			}
			if line = strings.TrimSpace(line); strings.HasPrefix(line, "pipberry ") {
				want = append(want, strings.TrimSuffix(line, " &"))
			}
		}
		var got []string
		for line := range strings.Lines(string(script)) {
			line = strings.TrimPrefix(strings.TrimSpace(line), "! ")
			if cmd, ok := strings.CutPrefix(line, "exec "); ok {
				got = append(got, strings.TrimSuffix(cmd, " &"))
			}
		}
		if !ok || len(want) == 0 || !slices.Equal(got, want) {
			t.Errorf("%s runs\n  %s\nbut the README shows\n  %s", file, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
		}
	}
}
