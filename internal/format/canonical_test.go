package format

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestCanonicalize(t *testing.T) {
	tests := []struct {
		name, in, want string
	}{
		{"scalars", ` [ null , true , false , 0 , -7 , "x" ] `, `[null,true,false,0,-7,"x"]`},
		{"sorted keys", `{"b":1,"a":{"z":[],"y":{}}}`, `{"a":{"y":{},"z":[]},"b":1}`},
		{"negative zero", `-0`, `0`},
		{"uint64 max", `18446744073709551615`, `18446744073709551615`},
		{"int64 min", `-9223372036854775808`, `-9223372036854775808`},
		{"short escapes", `"\b\f\n\r\t\"\\"`, `"\b\f\n\r\t\"\\"`},
		{"control chars as lowercase hex", `"\u0000\u001F\u007f"`, "\"\\u0000\\u001f\x7f\""},
		{"solidus unescaped", `"a\/b"`, `"a/b"`},
		{"non-ascii literal", `"\u00e9\u20ac\ud83d\ude00"`, `"é€😀"`},
		{"html and separators literal", `"<>&\u2028\u2029"`, "\"<>&\u2028\u2029\""},
		{"empty containers", `{"a":[],"b":{}}`, `{"a":[],"b":{}}`},
		{
			"rfc 8785 utf-16 key order",
			`{"\u20ac":"Euro Sign","\r":"Carriage Return","\ufb33":"Hebrew Letter Dalet With Dagesh","1":"One",` +
				`"\ud83d\ude00":"Emoji: Grinning Face","\u0080":"Control","\u00f6":"Latin Small Letter O With Diaeresis"}`,
			"{\"\\r\":\"Carriage Return\",\"1\":\"One\",\"\u0080\":\"Control\",\"\u00f6\":\"Latin Small Letter O With Diaeresis\"," +
				"\"\u20ac\":\"Euro Sign\",\"\U0001F600\":\"Emoji: Grinning Face\",\"\uFB33\":\"Hebrew Letter Dalet With Dagesh\"}",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Canonicalize([]byte(tt.in))
			if err != nil {
				t.Fatalf("Canonicalize(%s): %v", tt.in, err)
			}
			if string(got) != tt.want {
				t.Fatalf("Canonicalize(%s)\n got %s\nwant %s", tt.in, got, tt.want)
			}
			if err := CheckCanonical(got); err != nil {
				t.Errorf("output is not canonical: %v", err)
			}
		})
	}
}

func TestCanonicalizeRejects(t *testing.T) {
	tests := map[string]string{
		"empty":                ``,
		"float":                `1.5`,
		"exponent":             `1e3`,
		"upper exponent":       `[1E3]`,
		"leading zero":         `01`,
		"bare minus":           `-`,
		"uint64 overflow":      `18446744073709551616`,
		"int64 underflow":      `-9223372036854775809`,
		"duplicate key":        `{"a":1,"a":2}`,
		"duplicate via escape": `{"a":1,"\u0061":2}`,
		"lone high surrogate":  `"\ud83d"`,
		"lone low surrogate":   `"\ude00"`,
		"bad surrogate pair":   `"\ud83d\u0041"`,
		"invalid utf-8":        "\"\xff\"",
		"raw control char":     "\"a\nb\"",
		"bad escape":           `"\x"`,
		"short unicode escape": `"\u12"`,
		"bad hex":              `"\u12g4"`,
		"trailing data":        `{} {}`,
		"trailing comma":       `[1,]`,
		"unterminated string":  `"abc`,
		"unterminated object":  `{"a":1`,
		"unterminated array":   `[1`,
		"missing colon":        `{"a" 1}`,
		"non-string key":       `{1:2}`,
		"bad literal":          `nul`,
		"single quotes":        `'a'`,
		"too deep":             strings.Repeat("[", maxJSONDepth+1) + strings.Repeat("]", maxJSONDepth+1),
	}
	for name, in := range tests {
		t.Run(name, func(t *testing.T) {
			if out, err := Canonicalize([]byte(in)); !errors.Is(err, ErrInvalidJSON) {
				t.Fatalf("Canonicalize(%q) = %q, %v; want ErrInvalidJSON", in, out, err)
			}
		})
	}
}

func TestMaxDepthAccepted(t *testing.T) {
	in := strings.Repeat("[", maxJSONDepth) + strings.Repeat("]", maxJSONDepth)
	if _, err := Canonicalize([]byte(in)); err != nil {
		t.Fatalf("depth %d rejected: %v", maxJSONDepth, err)
	}
}

func TestCheckCanonical(t *testing.T) {
	for _, in := range []string{`{"a":1}`, `[]`, `"x"`, `0`} {
		if err := CheckCanonical([]byte(in)); err != nil {
			t.Errorf("CheckCanonical(%s) = %v", in, err)
		}
	}
	for _, in := range []string{`{"b":1,"a":2}`, `{ "a":1}`, `"\u0041"`, `-0`, "[1]\n"} {
		if err := CheckCanonical([]byte(in)); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("CheckCanonical(%q) = %v, want ErrNotCanonical", in, err)
		}
	}
}

func TestMarshalCanonical(t *testing.T) {
	v := struct {
		Zeta  string `json:"zeta"`
		Alpha []int  `json:"alpha"`
	}{Zeta: "<a&b>", Alpha: []int{3, 1}}
	got, err := MarshalCanonical(v)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"alpha":[3,1],"zeta":"<a&b>"}`; string(got) != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	if _, err := MarshalCanonical(struct{ F float64 }{1.5}); !errors.Is(err, ErrInvalidJSON) {
		t.Errorf("float field: err = %v, want ErrInvalidJSON", err)
	}
}

func TestUnmarshalCanonical(t *testing.T) {
	type rec struct {
		Gen  uint64 `json:"gen"`
		Note string `json:"note,omitempty"`
	}
	var r rec
	if err := UnmarshalCanonical([]byte(`{"gen":7,"note":"x"}`), &r); err != nil || r.Gen != 7 || r.Note != "x" {
		t.Fatalf("got %+v, %v", r, err)
	}
	reject := map[string]error{
		`{"gen":7,"zzz":1}`:    ErrInvalidJSON,  // unknown field
		`{"Gen":7}`:            ErrNotCanonical, // case-folded match must not pass
		`{"gen":7,"note":""}`:  ErrNotCanonical, // omitempty drops it on re-encode
		`{"note":"x","gen":7}`: ErrNotCanonical,
		`{"gen":-1}`:           ErrInvalidJSON,
	}
	for in, want := range reject {
		var r rec
		if err := UnmarshalCanonical([]byte(in), &r); !errors.Is(err, want) {
			t.Errorf("UnmarshalCanonical(%s) = %v, want %v", in, err, want)
		}
	}
}

func TestCompareUTF16(t *testing.T) {
	tests := []struct {
		a, b string
		want int
	}{
		{"", "", 0},
		{"a", "", 1},
		{"a", "b", -1},
		{"ab", "a", 1},
		{"\U0001F600", "\uFB33", -1}, // surrogate 0xD83D sorts before 0xFB33
		{"\uFB33", "\U0001F600", 1},
		{"\U0001F600", "\U0001F601", -1},
		{"\u00f6", "\u20ac", -1},
	}
	for _, tt := range tests {
		if got := compareUTF16(tt.a, tt.b); got != tt.want {
			t.Errorf("compareUTF16(%q, %q) = %d, want %d", tt.a, tt.b, got, tt.want)
		}
	}
}

func FuzzCanonicalize(f *testing.F) {
	for _, s := range []string{
		`{"b":[1,2,{"c":null}],"a":"\u00e9"}`, `-0`, `"\ud83d\ude00"`, `{"a":1,"a":2}`,
		`[true,false,null]`, `18446744073709551615`, `"\u0000"`, `1.0`, `{"":[-0]}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		out, err := Canonicalize(in)
		if err != nil {
			return
		}
		again, err := Canonicalize(out)
		if err != nil || !bytes.Equal(again, out) {
			t.Fatalf("not idempotent: %q -> %q -> %q (%v)", in, out, again, err)
		}
		if !json.Valid(out) {
			t.Fatalf("invalid JSON output %q", out)
		}
		if !reflect.DeepEqual(decodeAny(t, in), decodeAny(t, out)) {
			t.Fatalf("meaning changed: %q -> %q", in, out)
		}
	})
}

func decodeAny(t *testing.T, b []byte) any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("encoding/json rejects %q: %v", b, err)
	}
	return positiveZeros(v)
}

// positiveZeros writes -0 as 0, as RFC 8785 does.
func positiveZeros(v any) any {
	switch v := v.(type) {
	case json.Number:
		if v == "-0" {
			return json.Number("0")
		}
	case []any:
		for i := range v {
			v[i] = positiveZeros(v[i])
		}
	case map[string]any:
		for k := range v {
			v[k] = positiveZeros(v[k])
		}
	}
	return v
}
