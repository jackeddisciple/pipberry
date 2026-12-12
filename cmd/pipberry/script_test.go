package main

import (
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/rogpeppe/go-internal/testscript"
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
	testscript.Run(t, testscript.Params{
		Dir:                 dir,
		RequireExplicitExec: true,
		UpdateScripts:       os.Getenv("UPDATE_GOLDEN") != "",
		Setup: func(e *testscript.Env) error {
			e.Setenv("REPO", root)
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
			"freeport": freeport,
			"waitfor":  waitfor,
			"runid":    runid,
		},
	})
}

func TestScripts(t *testing.T) { scripts(t, "testdata/script") }

// freeport VAR sets VAR to a TCP port that was free a moment ago.
func freeport(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: freeport VAR")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	ts.Check(err)
	port := ln.Addr().(*net.TCPAddr).Port
	ts.Check(ln.Close())
	ts.Setenv(args[0], strconv.Itoa(port))
}

func cmpOr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// runid VAR sets VAR to a token unique to this run, for bucket prefixes.
func runid(ts *testscript.TestScript, neg bool, args []string) {
	if neg || len(args) != 1 {
		ts.Fatalf("usage: runid VAR")
	}
	ts.Setenv(args[0], time.Now().UTC().Format("20060102T150405.000000000"))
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
