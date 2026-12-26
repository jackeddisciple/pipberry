package format

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode/utf16"

	"pgregory.net/rapid"
)

func TestCanonicalize(t *testing.T) {
	tests := []struct {
		name, in, want string
	}{
		{"scalars", ` [ null , true , false , 0 , -7 , "x" ] `, `[null,true,false,0,-7,"x"]`},
		{"sorted keys", `{"b":1,"a":{"z":[],"y":{}}}`, `{"a":{"y":{},"z":[]},"b":1}`},
		{"members move with all they hold", `{"c":[{"q":"\u0041","p":[{"y":2,"x":{}}]}], "b":{"z":1,"y":"\/"},"a":-0}`, `{"a":0,"b":{"y":"/","z":1},"c":[{"p":[{"x":{},"y":2}],"q":"A"}]}`},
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

// genJSON writes a document in one of the many ways JSON allows, so that some
// are canonical and most are not quite.
func genJSON(t *rapid.T, depth int) string {
	space := func() string { return rapid.SampledFrom([]string{"", "", "", "", "", "", " ", "\n"}).Draw(t, "space") }
	str := func() string {
		out := `"`
		for range rapid.IntRange(0, 12).Draw(t, "length") {
			out += rapid.SampledFrom([]string{"a", "b", "z", "0", "\u007f", "é", "€", "\ue000", "\uffff", "😀", "\u2028", `\"`, `\\`, `\/`, `\n`, `\u000a`, `\u0001`, `\u001F`, `\u001f`, `\u0041`, `\ud83d\ude00`}).Draw(t, "char")
		}
		return out + `"`
	}
	kinds := 4
	if depth > 0 {
		kinds = 6
	}
	switch rapid.IntRange(0, kinds-1).Draw(t, "kind") {
	case 0:
		return rapid.SampledFrom([]string{"null", "true", "false", "0", "-0", "-7", "18446744073709551615"}).Draw(t, "literal")
	case 1, 2, 3:
		return str()
	case 4:
		var parts []string
		for range rapid.IntRange(0, 3).Draw(t, "elements") {
			parts = append(parts, space()+genJSON(t, depth-1)+space())
		}
		return "[" + strings.Join(parts, ",") + "]"
	default:
		var parts []string
		for range rapid.IntRange(0, 4).Draw(t, "members") {
			parts = append(parts, space()+str()+space()+":"+space()+genJSON(t, depth-1))
		}
		if rapid.Bool().Draw(t, "sort") {
			slices.Sort(parts)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
}

// Canonical means that writing it again gives the same bytes. CheckCanonical
// knows without writing anything.
func TestCheckCanonicalAgreesWithCanonicalize(t *testing.T) {
	canonical, loose := 0, 0
	rapid.Check(t, func(t *rapid.T) {
		in := []byte(genJSON(t, 3))
		out, err := Canonicalize(in)
		got := CheckCanonical(in)
		switch {
		case err != nil:
			if !errors.Is(got, ErrInvalidJSON) {
				t.Fatalf("CheckCanonical(%q) = %v, Canonicalize fails with %v", in, got, err)
			}
			return
		case bytes.Equal(in, out):
			canonical++
			if got != nil {
				t.Fatalf("CheckCanonical(%q) = %v, and it is", in, got)
			}
		default:
			loose++
			if !errors.Is(got, ErrNotCanonical) {
				t.Fatalf("CheckCanonical(%q) = %v, canonical is %q", in, got, out)
			}
		}
		if err := CheckCanonical(out); err != nil {
			t.Fatalf("CheckCanonical(%q) = %v after Canonicalize", out, err)
		}
		if again, err := Canonicalize(out); err != nil || !bytes.Equal(again, out) {
			t.Fatalf("Canonicalize(%q) = %q, %v", out, again, err)
		}
	})
	if canonical < 5 || loose < 5 {
		t.Fatalf("%d canonical and %d other documents say nothing", canonical, loose)
	}
}

func TestCompareUTF16AgreesWithTheUnits(t *testing.T) {
	str := rapid.StringOfN(rapid.RuneFrom([]rune{'a', 'b', 0x7f, 0x80, 0xe9, 0x7ff, 0x800, 0x20ac, 0xd7ff, 0xe000, 0xfb33, 0xffff, 0x10000, 0x1f600, 0x10ffff}), 0, 4, -1)
	rapid.Check(t, func(t *rapid.T) {
		a, b := str.Draw(t, "a"), str.Draw(t, "b")
		want := slices.Compare(utf16.Encode([]rune(a)), utf16.Encode([]rune(b)))
		if got := compareUTF16([]byte(a), []byte(b)); got != want {
			t.Fatalf("compareUTF16(%q, %q) = %d, want %d", a, b, got, want)
		}
	})
}

// Every byte value ends a run at every position of a word, or does not.
func TestPlainLen(t *testing.T) {
	for at := range 20 {
		for c := range 256 {
			b := bytes.Repeat([]byte{'x'}, 20)
			b[at] = byte(c)
			want := 20
			if c < 0x20 || c == '"' || c == '\\' {
				want = at
			}
			if got := plainLen(b); got != want {
				t.Fatalf("plainLen with %#x at %d = %d, want %d", c, at, got, want)
			}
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
		if got := compareUTF16([]byte(tt.a), []byte(tt.b)); got != tt.want {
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
		if check := CheckCanonical(in); (check == nil) != (err == nil && bytes.Equal(in, out)) {
			t.Fatalf("CheckCanonical(%q) = %v, Canonicalize gives %q, %v", in, check, out, err)
		}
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
