package sim

import (
	"io/fs"
	"testing"

	"github.com/jackeddisciple/pipberry/scenarios"
)

// Whatever ParseSpec accepts must build for any seed: `--file` takes
// scenarios from anyone.
func FuzzParseSpec(f *testing.F) {
	files, err := fs.Glob(scenarios.FS, "*.yaml")
	if err != nil {
		f.Fatal(err)
	}
	for _, name := range files {
		raw, err := scenarios.FS.ReadFile(name)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(raw, uint64(1))
	}
	f.Add([]byte("id: SC-99\nname: x\nabout: y\ninvariants: [INV-01]\ncluster: {agents: [1, 1]}\n"), uint64(0))
	f.Fuzz(func(_ *testing.T, raw []byte, seed uint64) {
		sp, err := ParseSpec(raw)
		if err != nil {
			return
		}
		sp.Build(seed)
	})
}
