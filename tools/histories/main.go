// Command histories writes the simulated buckets the verifier's corruption
// corpus starts from, as archives that are the same on every run.
package main

import (
	"archive/tar"
	"compress/gzip"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/check"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "histories:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: histories <dir> <scenario:seed> [more]")
	}
	for _, arg := range args[1:] {
		id, seed, _ := strings.Cut(arg, ":")
		sc, ok := sim.Lookup(id)
		var n uint64
		if _, err := fmt.Sscan(seed, &n); err != nil || !ok {
			return fmt.Errorf("%q is not a scenario and a seed", arg)
		}
		w := sim.NewWorld(sc.Build(n))
		if r, _ := check.Run(w); !r.OK() {
			return fmt.Errorf("%s fails: %v", arg, r.Violations)
		}
		objects, err := audit.Bucket(w)
		if err != nil {
			return err
		}
		path := filepath.Join(args[0], fmt.Sprintf("%s-%d.tar.gz", strings.ToLower(sc.ID), n))
		if err := write(path, objects); err != nil {
			return err
		}
		fmt.Printf("%s: %d objects\n", path, len(objects))
	}
	return nil
}

func write(path string, objects map[string][]byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	z, err := gzip.NewWriterLevel(f, gzip.BestCompression)
	if err != nil {
		return err
	}
	w := tar.NewWriter(z)
	for _, key := range core.SortedKeys(objects) {
		if err := w.WriteHeader(&tar.Header{Name: key, Size: int64(len(objects[key])), Mode: 0o644}); err != nil {
			return err
		}
		if _, err := w.Write(objects[key]); err != nil {
			return err
		}
	}
	if err := w.Close(); err != nil {
		return err
	}
	if err := z.Close(); err != nil {
		return err
	}
	return f.Close()
}
