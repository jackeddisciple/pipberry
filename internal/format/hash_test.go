package format

import (
	"errors"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func TestKnownDigests(t *testing.T) {
	if got := SumSHA256([]byte("abc")).String(); got != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Errorf("sha256(abc) = %s", got)
	}
	if got := CRC32C([]byte("123456789")); got != 0xE3069283 {
		t.Errorf("crc32c(123456789) = %#x, want 0xe3069283", got)
	}
}

func TestParseHash(t *testing.T) {
	h := SumSHA256([]byte("x"))
	got, err := ParseHash(h.String())
	if err != nil || got != h {
		t.Fatalf("round trip: %v %v", got, err)
	}
	for _, s := range []string{"", "abc", strings.ToUpper(h.String()), h.String()[:63] + "g", h.String() + "00"} {
		if _, err := ParseHash(s); !errors.Is(err, ErrInvalidHash) {
			t.Errorf("ParseHash(%q) err = %v", s, err)
		}
	}
	var u Hash
	if err := u.UnmarshalText([]byte("nope")); err == nil {
		t.Error("UnmarshalText accepted garbage")
	}
	if !(Hash{}).IsZero() || h.IsZero() {
		t.Error("IsZero wrong")
	}
}

func TestHashTextRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var h Hash
		copy(h[:], rapid.SliceOfN(rapid.Byte(), 32, 32).Draw(t, "h"))
		text, _ := h.MarshalText()
		var back Hash
		if err := back.UnmarshalText(text); err != nil || back != h {
			t.Fatalf("round trip %x: %v", h, err)
		}
	})
}
