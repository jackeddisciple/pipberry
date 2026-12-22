package wire

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"os"
	"strings"
	"testing"
)

const goldenSegment = "seg/2025/12/11/00/agent-a-1-01KC5BA700ZW00000000000000.seg"

func TestTheGoldenSegmentDecodes(t *testing.T) {
	raw := stored(t, goldenSegment)
	h, err := DecodeHeader(raw)
	if err != nil {
		t.Fatal(err)
	}
	if h.Agent != "agent-a" || h.Epoch != 1 || h.Length != 66 || len(h.Intents) != 1 || h.Intents[0] != (Slot{group, 2}) {
		t.Errorf("header: %+v", h)
	}
	n, err := FooterLength(raw[len(raw)-TrailerSize:])
	if err != nil || n != 64 {
		t.Fatalf("footer length %d, %v", n, err)
	}
	spans, err := DecodeFooter(raw[len(raw)-int(n):])
	if err != nil || len(spans) != 1 || spans[0].Offset != 66 || spans[0].Length != 84 || spans[0].SHA256 != Sum(raw[66:150]) {
		t.Fatalf("footer: %+v %v", spans, err)
	}
	b, err := DecodeBlock(raw[66:150])
	if err != nil || b.Partition != (Partition{"orders", 0}) || b.Records != 2 || b.Seq != 0 || b.Producer.String() != "0192f3a1-7c2e-7b44-9a1d-5f0c2b8e6d31" {
		t.Errorf("block: %+v %v", b, err)
	}
	if err := CheckTiling(h.Length, spans, int64(len(raw))-int64(n)); err != nil {
		t.Error(err)
	}
}

func TestTheSegmentInTheDocIsTheGoldenOne(t *testing.T) {
	doc, err := os.ReadFile("../../../docs/formats.md")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, _ := strings.Cut(string(doc), "<!-- golden:segment-hex -->")
	_, rest, _ = strings.Cut(rest, "\n")
	_, rest, _ = strings.Cut(rest, "\n")
	body, _, ok := strings.Cut(rest, "```")
	got, err := hex.DecodeString(strings.Join(strings.Fields(body), ""))
	if !ok || err != nil || string(got) != string(stored(t, goldenSegment)) {
		t.Errorf("%d bytes in the doc, %v", len(got), err)
	}
}

// A header longer than the bytes at hand says how many it needs.
func TestAShortReadAsksForMore(t *testing.T) {
	raw := stored(t, goldenSegment)
	var short *ShortError
	if _, err := DecodeHeader(raw[:40]); !errors.As(err, &short) || short.Need != 66 {
		t.Errorf("got %v", err)
	}
}

func reseal(b []byte) {
	n := len(b) - 4
	binary.BigEndian.PutUint32(b[n:], crc32.Checksum(b[:n], crc32.MakeTable(crc32.Castagnoli)))
}

func TestEveryFlippedByteIsCaught(t *testing.T) {
	raw := stored(t, goldenSegment)
	header, block, footer := raw[:66], raw[66:150], raw[150:]
	for i := range raw {
		bad := append([]byte(nil), raw...)
		bad[i] ^= 0x40
		var err error
		switch {
		case i < len(header):
			_, err = DecodeHeader(bad[:66])
		case i < len(header)+len(block):
			_, err = DecodeBlock(bad[66:150])
		default:
			if _, err = FooterLength(bad[len(bad)-TrailerSize:]); err == nil {
				_, err = DecodeFooter(bad[len(bad)-len(footer):])
			}
		}
		if err == nil {
			t.Errorf("byte %d flipped and nothing noticed", i)
		}
	}
}

// With its CRC recomputed, damage has to be caught by the framing itself.
func TestFramingIsCheckedBehindAGoodCRC(t *testing.T) {
	raw := stored(t, goldenSegment)
	for name, c := range map[string]struct {
		at    int
		to    byte
		block bool
		want  error
	}{
		"block format":    {5, 2, true, ErrVersion},
		"codec":           {7, 1, true, ErrVersion},
		"record count":    {47, 3, true, nil},
		"payload length":  {51, 1, true, nil},
		"attributes":      {53, 1, true, nil},
		"segment version": {9, 2, false, ErrVersion},
		"flags":           {11, 1, false, ErrVersion},
		"intent count":    {42, 2, false, nil},
	} {
		part := append([]byte(nil), raw[:66]...)
		if c.block {
			part = append([]byte(nil), raw[66:150]...)
		}
		if part[c.at] == c.to {
			t.Errorf("%s: byte %d is already %d", name, c.at, c.to)
		}
		part[c.at] = c.to
		var err error
		if reseal(part); c.block {
			_, err = DecodeBlock(part)
		} else {
			_, err = DecodeHeader(part)
		}
		if err == nil || c.want != nil && !errors.Is(err, c.want) || c.want == nil && errors.Is(err, ErrVersion) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestBlocksMustTileTheSegment(t *testing.T) {
	for name, c := range map[string]struct {
		spans []Span
		end   int64
		ok    bool
	}{
		"exact":   {[]Span{{Offset: 10, Length: 5}, {Offset: 15, Length: 5}}, 20, true},
		"gap":     {[]Span{{Offset: 10, Length: 5}, {Offset: 16, Length: 4}}, 20, false},
		"overlap": {[]Span{{Offset: 10, Length: 6}, {Offset: 15, Length: 5}}, 20, false},
		"short":   {[]Span{{Offset: 10, Length: 5}}, 20, false},
		"none":    {nil, 10, false},
	} {
		if err := CheckTiling(10, c.spans, c.end); (err == nil) != c.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func FuzzDecodeBlock(f *testing.F) {
	f.Add(stored(f, goldenSegment)[66:150])
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 4 {
			reseal(b)
		}
		if _, err := DecodeBlock(b); err == nil && binary.BigEndian.Uint32(b) != uint32(len(b)) {
			t.Fatal("a block with the wrong length was accepted")
		}
	})
}

func FuzzDecodeSegmentEnds(f *testing.F) {
	raw := stored(f, goldenSegment)
	f.Add(raw[:66])
	f.Add(raw[150:])
	f.Fuzz(func(_ *testing.T, b []byte) {
		_, _ = DecodeHeader(b)
		if len(b) >= TrailerSize {
			_, _ = FooterLength(b[len(b)-TrailerSize:])
		}
		_, _ = DecodeFooter(b)
	})
}
