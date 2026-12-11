package format

import (
	"errors"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func TestValidateID(t *testing.T) {
	for _, s := range []string{"orders", "orders.g03", "agent-b", "A_b.c-9", strings.Repeat("x", MaxIDLen)} {
		if err := ValidateID(s); err != nil {
			t.Errorf("ValidateID(%q) = %v", s, err)
		}
	}
	for _, s := range []string{"", ".", "..", "a/b", "a b", "ü", "a\x00", strings.Repeat("x", MaxIDLen+1)} {
		if err := ValidateID(s); !errors.Is(err, ErrInvalidID) {
			t.Errorf("ValidateID(%q) = %v, want ErrInvalidID", s, err)
		}
	}
}

func TestULIDKnownValues(t *testing.T) {
	if got := NewULID(1469918176385, [10]byte{}); got != "01ARYZ6S410000000000000000" {
		t.Errorf("got %s", got)
	}
	var ff [10]byte
	for i := range ff {
		ff[i] = 0xff
	}
	if got := NewULID(1<<48-1, ff); got != "7ZZZZZZZZZZZZZZZZZZZZZZZZZ" {
		t.Errorf("max = %s", got)
	}
	for _, s := range []string{"", "01ARYZ6S41", "8ZZZZZZZZZZZZZZZZZZZZZZZZZ", "01ARYZ6S41000000000000000I", "01aryz6s410000000000000000"} {
		if err := ValidateULID(s); !errors.Is(err, ErrInvalidULID) {
			t.Errorf("ValidateULID(%q) = %v", s, err)
		}
	}
}

func TestULIDOrderFollowsTime(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := rapid.Uint64Range(0, 1<<48-1).Draw(t, "a")
		b := rapid.Uint64Range(0, 1<<48-1).Draw(t, "b")
		var ea, eb [10]byte
		copy(ea[:], rapid.SliceOfN(rapid.Byte(), 10, 10).Draw(t, "ea"))
		copy(eb[:], rapid.SliceOfN(rapid.Byte(), 10, 10).Draw(t, "eb"))
		ua, ub := NewULID(a, ea), NewULID(b, eb)
		if err := ValidateULID(ua); err != nil {
			t.Fatalf("NewULID produced invalid %q: %v", ua, err)
		}
		if a < b && ua >= ub {
			t.Fatalf("ms %d < %d but %s >= %s", a, b, ua, ub)
		}
	})
}

func TestUUID(t *testing.T) {
	const s = "0192f3a1-7c2e-7b44-9a1d-5f0c2b8e6d31"
	u, err := ParseUUID(s)
	if err != nil || u.String() != s {
		t.Fatalf("round trip %q: %v %v", s, u, err)
	}
	if u[0] != 0x01 || u[15] != 0x31 {
		t.Fatalf("bytes %x", u)
	}
	for _, bad := range []string{"", strings.ToUpper(s), strings.ReplaceAll(s, "-", ""), s[:35] + "g", "0192f3a17-c2e-7b44-9a1d-5f0c2b8e6d31"} {
		if _, err := ParseUUID(bad); !errors.Is(err, ErrInvalidUUID) {
			t.Errorf("ParseUUID(%q) = %v", bad, err)
		}
	}
	rapid.Check(t, func(t *rapid.T) {
		var u UUID
		copy(u[:], rapid.SliceOfN(rapid.Byte(), 16, 16).Draw(t, "u"))
		text, _ := u.MarshalText()
		var back UUID
		if err := back.UnmarshalText(text); err != nil || back != u {
			t.Fatalf("round trip %x: %v", u, err)
		}
	})
}
