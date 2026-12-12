package store

import (
	"strings"
	"testing"
)

func allOutcomes() []Outcome {
	return []Outcome{OK, PreconditionFailed, Conflict, NotFound, Throttled, Transient, Ambiguous, Fatal}
}

func TestOutcomeNamesAreUniqueAndZeroIsInvalid(t *testing.T) {
	if Outcome(0).Valid() || Outcome(0).String() != "invalid(0)" {
		t.Fatalf("zero outcome: valid=%v name=%q", Outcome(0).Valid(), Outcome(0))
	}
	seen := map[string]bool{}
	for _, o := range allOutcomes() {
		if !o.Valid() || seen[o.String()] || strings.HasPrefix(o.String(), "invalid") {
			t.Fatalf("outcome %d: valid=%v name=%q", o, o.Valid(), o)
		}
		seen[o.String()] = true
	}
	if Outcome(99).Valid() {
		t.Fatal("out of range outcome is valid")
	}
}

// What an outcome proves about a write is the heart of the commit protocol:
// only OK proves it landed, and only a definite rejection proves it did not.
func TestWriteEffectAndRetryability(t *testing.T) {
	cases := []struct {
		o         Outcome
		effect    WriteEffect
		retryable bool
	}{
		{OK, Applied, false},
		{PreconditionFailed, NotApplied, false},
		{NotFound, NotApplied, false},
		{Fatal, NotApplied, false},
		{Conflict, MaybeApplied, true},
		{Throttled, MaybeApplied, true},
		{Transient, MaybeApplied, true},
		{Ambiguous, MaybeApplied, true},
		{0, MaybeApplied, false},
	}
	for _, c := range cases {
		if got := c.o.WriteEffect(); got != c.effect {
			t.Errorf("%v.WriteEffect() = %v, want %v", c.o, got, c.effect)
		}
		if got := c.o.Retryable(); got != c.retryable {
			t.Errorf("%v.Retryable() = %v, want %v", c.o, got, c.retryable)
		}
	}
	if WriteEffect(0) != MaybeApplied {
		t.Fatal("the zero write effect must assume nothing")
	}
}

func TestClassify(t *testing.T) {
	cases := []struct {
		status int
		code   string
		want   Outcome
	}{
		{200, "", OK},
		{204, "", OK},
		{206, "", OK},
		{412, "PreconditionFailed", PreconditionFailed},
		{409, "ConditionalRequestConflict", Conflict},
		{409, "OperationAborted", Conflict},
		{404, "NoSuchKey", NotFound},
		{404, "NotFound", NotFound},
		{404, "", NotFound},
		{404, "NoSuchBucket", Fatal},
		{429, "TooManyRequests", Throttled},
		{503, "SlowDown", Throttled},
		{400, "SlowDown", Throttled},
		{503, "ServiceUnavailable", Transient},
		{503, "", Transient},
		{500, "InternalError", Transient},
		{502, "", Transient},
		{504, "", Transient},
		{408, "", Transient},
		{400, "BadDigest", Transient},
		{400, "XAmzContentChecksumMismatch", Transient},
		{400, "XAmzContentSHA256Mismatch", Transient},
		{400, "RequestTimeout", Transient},
		{400, "IncompleteBody", Transient},
		{501, "NotImplemented", Fatal},
		{400, "InvalidArgument", Fatal},
		{400, "InvalidRequest", Fatal},
		{403, "AccessDenied", Fatal},
		{403, "SignatureDoesNotMatch", Fatal},
		{403, "RequestTimeTooSkewed", Fatal},
		{405, "MethodNotAllowed", Fatal},
		{416, "InvalidRange", Fatal},
		{301, "PermanentRedirect", Fatal},
		{304, "", Fatal},
		{0, "", Ambiguous},
		{100, "", Ambiguous},
	}
	for _, c := range cases {
		if got := Classify(c.status, c.code); got != c.want {
			t.Errorf("Classify(%d, %q) = %v, want %v", c.status, c.code, got, c.want)
		}
	}
}

func TestClassifyNeverReturnsAnInvalidOutcome(t *testing.T) {
	codes := []string{"", "SlowDown", "NoSuchBucket", "BadDigest", "Whatever"}
	for status := 0; status < 700; status++ {
		for _, code := range codes {
			if o := Classify(status, code); !o.Valid() {
				t.Fatalf("Classify(%d, %q) = %v", status, code, o)
			}
		}
	}
}

func TestConditionZeroValueIsIfAbsent(t *testing.T) {
	var c Condition
	if !c.IsIfAbsent() || c != IfAbsent() || c.String() != "if-absent" {
		t.Fatalf("zero condition %v", c)
	}
	if e, ok := IfMatch(`"abc"`).ETag(); !ok || e != `"abc"` || IfMatch(`"abc"`).String() != `if-match "abc"` {
		t.Fatal("if-match etag lost")
	}
	if _, ok := IfAbsent().ETag(); ok {
		t.Fatal("if-absent has an etag")
	}
	if !Unconditional().IsUnconditional() || Unconditional().IsIfAbsent() || Unconditional().String() != "unconditional" {
		t.Fatal("unconditional misreported")
	}
	if err := IfMatch("").Validate(); err == nil {
		t.Fatal("empty if-match etag accepted")
	}
	for _, c := range []Condition{IfAbsent(), IfMatch(`"x"`), Unconditional()} {
		if err := c.Validate(); err != nil {
			t.Fatalf("%v: %v", c, err)
		}
	}
}

func TestByteRange(t *testing.T) {
	if h := (ByteRange{Off: 10, Len: 5}).Header(); h != "bytes=10-14" {
		t.Fatalf("header %q", h)
	}
	if h := (ByteRange{Off: 0, Len: 1}).Header(); h != "bytes=0-0" {
		t.Fatalf("header %q", h)
	}
	for _, bad := range []ByteRange{{Off: -1, Len: 1}, {Off: 0, Len: 0}, {Off: 0, Len: -3}, {Off: 1 << 62, Len: 1 << 62}} {
		if bad.Validate() == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
	if err := (ByteRange{Off: 7, Len: 9}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateKey(t *testing.T) {
	good := []string{
		"k", "cluster.json", "cg/orders.g0/log/00000000000000000001.json",
		"seg/2026/12/12/09/agent-a-1-01KC5BA700ZW00000000000000.seg",
		"a.b/c_d/e-f", strings.Repeat("x", MaxKeyLen),
	}
	for _, k := range good {
		if err := ValidateKey(k); err != nil {
			t.Errorf("%q: %v", k, err)
		}
	}
	bad := []string{
		"", "/lead", "trail/", "a//b", "a/./b", "a/../b", ".", "..", "x/..",
		"tab\there", "nul\x00", "del\x7f", "bad\xffutf8", strings.Repeat("x", MaxKeyLen+1),
	}
	for _, k := range bad {
		if err := ValidateKey(k); err == nil {
			t.Errorf("%q accepted", k)
		}
	}
}

func TestValidatePrefix(t *testing.T) {
	for _, p := range []string{"", "cg/", "cg/orders.g0/log/0000", "a"} {
		if err := ValidatePrefix(p); err != nil {
			t.Errorf("%q: %v", p, err)
		}
	}
	for _, p := range []string{"/x", "a\nb", "bad\xff", strings.Repeat("x", MaxKeyLen+1)} {
		if err := ValidatePrefix(p); err == nil {
			t.Errorf("%q accepted", p)
		}
	}
}
