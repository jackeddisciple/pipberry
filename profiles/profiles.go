// Package profiles embeds the capability profiles that ship with Pipberry.
package profiles

import (
	"embed"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/store"
)

//go:embed *.yaml calibration/*.yaml
var files embed.FS

func Names() []string {
	entries, _ := fs.ReadDir(files, ".")
	var names []string
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, strings.TrimSuffix(e.Name(), ".yaml"))
		}
	}
	return names
}

// Calibrations names the providers whose latency was measured.
func Calibrations() []string {
	entries, _ := fs.ReadDir(files, "calibration")
	var names []string
	for _, e := range entries {
		names = append(names, strings.TrimSuffix(e.Name(), ".yaml"))
	}
	return names
}

// Calibration is the measured latency of a provider by name, or the file
// ref when it looks like a path.
func Calibration(ref string) ([]byte, error) {
	if isPath(ref) {
		return os.ReadFile(ref)
	}
	b, err := files.ReadFile("calibration/" + ref + ".yaml")
	if err != nil {
		return nil, fmt.Errorf("no measured latency of %q: there is %s, or give a path", ref, strings.Join(Calibrations(), ", "))
	}
	return b, nil
}

func isPath(ref string) bool {
	return strings.ContainsAny(ref, `/\`) || strings.HasSuffix(ref, ".yaml") || strings.HasSuffix(ref, ".yml")
}

// Load returns a built-in profile by name, or reads ref as a file when it
// looks like a path.
func Load(ref string) (*store.Profile, error) {
	if isPath(ref) {
		return store.LoadProfile(ref)
	}
	b, err := files.ReadFile(ref + ".yaml")
	if err != nil {
		return nil, fmt.Errorf("unknown profile %q: built in are %s, or give a path", ref, strings.Join(Names(), ", "))
	}
	return store.ParseProfile(b)
}
