package wire

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const snapshot = "../../../testdata/formats/snapshot"

func TestCanonicalDocuments(t *testing.T) {
	for _, s := range []string{
		`{}`, `[]`, `0`, `-1`, `18446744073709551615`, `-9223372036854775808`, `""`, `true`, `false`, `null`,
		`{"a":1,"b":[1,2,{"c":"d"}]}`,
		`"\"\\\b\f\n\r\t\u0000\u001f"`,
		`"é€😀/"`,
		"{\"\U0001F600\":1,\"\uFB33\":2}", // UTF-16 order puts the surrogate pair first
	} {
		if _, err := parse([]byte(s)); err != nil {
			t.Errorf("%s: %v", s, err)
		}
	}
}

func TestEverythingElseIsRejected(t *testing.T) {
	for name, s := range map[string]string{
		"empty":             ``,
		"space":             `{"a": 1}`,
		"newline at end":    "{}\n",
		"unordered":         `{"b":1,"a":2}`,
		"duplicate":         `{"a":1,"a":2}`,
		"utf16 order":       "{\"\uFB33\":2,\"\U0001F600\":1}",
		"fraction":          `1.0`,
		"exponent":          `1e3`,
		"leading zero":      `01`,
		"minus zero":        `-0`,
		"plus":              `+1`,
		"too large":         `18446744073709551616`,
		"too small":         `-9223372036854775809`,
		"escaped solidus":   `"\/"`,
		"needless escape":   `"\u0041"`,
		"upper hex":         `"\u001F"`,
		"long form newline": `"\u000a"`,
		"lone surrogate":    `"\ud800"`,
		"raw control":       "\"\x01\"",
		"bad utf8":          "\"\xff\"",
		"unterminated":      `{"a":1`,
		"trailing comma":    `[1,]`,
		"trailing data":     `{}{}`,
		"bare word":         `nul`,
		"deep":              strings.Repeat("[", 100) + strings.Repeat("]", 100),
	} {
		_, err := parse([]byte(s))
		if err == nil {
			t.Errorf("%s: %q was accepted", name, s)
			continue
		}
		if s != "" && errors.Is(err, ErrNotCanonical) != json.Valid([]byte(s)) {
			t.Errorf("%s: %v, but valid JSON is %v", name, err, json.Valid([]byte(s)))
		}
	}
}

// Raw spans are what hashes of parts of a document are taken over.
func TestValuesKeepTheirBytes(t *testing.T) {
	v, err := parse([]byte(`{"a":[1,"x"],"b":{"c":-5}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(v.items[0].raw); got != `[1,"x"]` {
		t.Errorf("a is %s", got)
	}
	if got := string(v.items[1].raw); got != `{"c":-5}` {
		t.Errorf("b is %s", got)
	}
}

func TestStoredMetadataIsCanonical(t *testing.T) {
	n := 0
	err := filepath.WalkDir(snapshot, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || filepath.Ext(path) != ".json" {
			return err
		}
		n++
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if _, err := parse(raw); err != nil {
			t.Errorf("%s: %v", path, err)
		}
		return nil
	})
	if err != nil || n < 10 {
		t.Fatalf("%d documents, %v", n, err)
	}
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{`{"a":1,"b":[true,null,"\n"]}`, `{"a":{"b":{}}}`, `-12`, `"\u0001é"`, `{"b":1,"a":2}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		v, err := parse(b)
		if err != nil {
			return
		}
		if !json.Valid(b) {
			t.Fatalf("accepted %q, which is not JSON", b)
		}
		if string(v.raw) != string(b) {
			t.Fatalf("raw is %q of %q", v.raw, b)
		}
	})
}
