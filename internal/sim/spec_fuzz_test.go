package sim

import (
	"io/fs"
	"reflect"
	"testing"

	"github.com/jackeddisciple/pipberry/scenarios"
)

// Whatever ParseSpec accepts must build for any seed, and once fixed at it
// be written to a file that builds the same: `--file` takes scenarios from
// anyone, and a minimized bundle holds one.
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
	sc, _ := Lookup("SC-10")
	fast, err := sc.Calibrated(&measured)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(fast.Source, uint64(2))
	f.Fuzz(func(t *testing.T, raw []byte, seed uint64) {
		sp, err := ParseSpec(raw)
		if err != nil {
			return
		}
		want := sp.Build(seed)
		file := sp.Fix(seed).YAML()
		again, err := ParseSpec(file)
		if err != nil {
			t.Fatalf("%v in\n%s", err, file)
		}
		if got := again.Build(seed); !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v\nwant %+v\n%s", got, want, file)
		}
	})
}
