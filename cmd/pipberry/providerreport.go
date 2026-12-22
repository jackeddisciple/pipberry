package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/providerlab"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/profiles"
)

func (c *cli) providerReportCmd() *cobra.Command {
	var doc, dir string
	var check bool
	cmd := &cobra.Command{
		Use:   "report <results.json | dir>...",
		Short: "Turn raw results into the compatibility matrix and the profiles",
		RunE: func(_ *cobra.Command, args []string) error {
			if len(args) == 0 {
				return usagef("name the raw results of provider test, or a directory of them")
			}
			return c.providerReport(args, doc, dir, check)
		},
	}
	f := cmd.Flags()
	f.StringVar(&doc, "doc", "", "write the matrix to this `file` and not to stdout")
	f.StringVar(&dir, "profiles", "", "write what was observed into the profiles in this `directory`, and measured latency into calibration/ below it")
	f.BoolVar(&check, "check", false, "write nothing and fail if --doc or --profiles are out of date")
	return cmd
}

func (c *cli) providerReport(args []string, doc, dir string, check bool) error {
	var files []string
	for _, a := range args {
		if st, err := os.Stat(a); err == nil && st.IsDir() {
			in, err := filepath.Glob(filepath.Join(a, "*.json"))
			if err != nil {
				return err
			}
			files = append(files, in...)
			continue
		}
		files = append(files, a)
	}
	var sources []providerlab.Source
	for _, f := range files {
		r, err := providerlab.ReadRecord(f)
		if err != nil {
			return err
		}
		sources = append(sources, providerlab.Source{File: f, Record: r})
	}
	runs, err := providerlab.Collect(sources)
	if err != nil {
		return err
	}
	type verdict struct {
		Provider string        `json:"provider"`
		Verdict  store.Verdict `json:"verdict"`
		Why      string        `json:"why"`
	}
	out := map[string][]byte{}
	var verdicts []verdict
	for len(runs) > 0 {
		n := slices.IndexFunc(runs, func(r providerlab.Runs) bool { return r.Provider != runs[0].Provider })
		if n < 0 {
			n = len(runs)
		}
		of := runs[:n:n]
		runs = runs[n:]
		v, why := providerlab.Verdict(of)
		verdicts = append(verdicts, verdict{of[0].Provider, v, why})
		if dir == "" {
			continue
		}
		path := filepath.Join(dir, of[0].Provider+".yaml")
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if out[path], err = providerlab.UpdateProfile(raw, of); err != nil {
			return err
		}
		plain := of[slices.IndexFunc(of, func(r providerlab.Runs) bool { return r.Variant == "" })]
		cal, err := plain.Calibration()
		if err != nil {
			return err
		}
		if cal != nil {
			out[filepath.Join(dir, "calibration", plain.Provider+".yaml")] = cal
		}
	}
	runs, _ = providerlab.Collect(sources)
	page := providerlab.Doc(runs, profiles.Names(), filepath.ToSlash(filepath.Dir(files[0])))
	if doc != "" {
		out[doc] = []byte(page)
	}
	for path, want := range out {
		if err := writeOrCheck(path, want, check); err != nil {
			return err
		}
	}
	switch {
	case c.json:
		return c.printJSON(verdicts)
	case doc == "":
		fmt.Fprint(c.stdout, page)
	default:
		for _, v := range verdicts {
			fmt.Fprintf(c.stdout, "%s: %s, %s\n", v.Provider, v.Verdict, v.Why)
		}
	}
	return nil
}

func writeOrCheck(path string, want []byte, check bool) error {
	if !check {
		return os.WriteFile(path, want, 0o644)
	}
	got, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("%s does not say what the raw results do: run make provider-evidence", path)
	}
	return nil
}
