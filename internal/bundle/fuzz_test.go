package bundle

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func corpusFiles(f *testing.F, name string) [][]byte {
	paths, err := filepath.Glob(filepath.Join("..", "..", "testdata", "corpus", "*", name))
	if err != nil || len(paths) == 0 {
		f.Fatalf("no %s in the corpus: %v", name, err)
	}
	var out [][]byte
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			f.Fatal(err)
		}
		out = append(out, raw)
	}
	return out
}

// An accepted manifest writes back to bytes that parse to the same manifest.
func FuzzParseManifest(f *testing.F) {
	for _, raw := range corpusFiles(f, ManifestFile) {
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		m, err := ParseManifest(raw)
		if err != nil {
			return
		}
		once, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		again, err := ParseManifest(once)
		if err != nil {
			t.Fatalf("accepted %q but not its own encoding: %v", raw, err)
		}
		twice, _ := json.Marshal(again)
		if !bytes.Equal(once, twice) {
			t.Fatalf("%s\n%s", once, twice)
		}
	})
}

// An accepted decision log encodes back to the same decisions.
func FuzzDecodeDecisions(f *testing.F) {
	for _, zst := range corpusFiles(f, DecisionsFile) {
		raw, err := decoder.DecodeAll(zst, nil)
		if err != nil {
			f.Fatal(err)
		}
		if len(raw) > 4096 {
			raw = raw[:bytes.LastIndexByte(raw[:4096], '\n')+1]
		}
		f.Add(raw)
	}
	f.Add([]byte(`{"seq":1,"stream":"faults/split","site":"chaos.split","n":0,"v":1}` + "\n"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		ds, err := decodeDecisions(raw)
		if err != nil {
			return
		}
		enc, err := encodeDecisions(ds)
		if err != nil {
			t.Fatal(err)
		}
		back, err := decodeDecisions(enc)
		if err != nil || !reflect.DeepEqual(ds, back) {
			t.Fatalf("%v: %+v != %+v", err, ds, back)
		}
	})
}
