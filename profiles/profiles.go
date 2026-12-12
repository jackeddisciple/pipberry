// Package profiles embeds the capability profiles that ship with Pipberry.
package profiles

import (
	"embed"
	"fmt"
	"io/fs"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/store"
)

//go:embed *.yaml
var files embed.FS

func Names() []string {
	entries, _ := fs.ReadDir(files, ".")
	var names []string
	for _, e := range entries {
		names = append(names, strings.TrimSuffix(e.Name(), ".yaml"))
	}
	return names
}

// Load returns a built-in profile by name, or reads ref as a file when it
// looks like a path.
func Load(ref string) (*store.Profile, error) {
	if strings.ContainsAny(ref, `/\`) || strings.HasSuffix(ref, ".yaml") || strings.HasSuffix(ref, ".yml") {
		return store.LoadProfile(ref)
	}
	b, err := files.ReadFile(ref + ".yaml")
	if err != nil {
		return nil, fmt.Errorf("unknown profile %q: built in are %s, or give a path", ref, strings.Join(Names(), ", "))
	}
	return store.ParseProfile(b)
}
