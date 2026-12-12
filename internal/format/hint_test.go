package format

import (
	"bytes"
	"errors"
	"testing"
)

func sampleHint() *Hint {
	return &Hint{Format: HintFormat, Cluster: "c-01JB8Y8N4Q", CG: "orders.g3", HeadAtLeast: 1843, LatestCkpt: 1000, Epoch: 8, Owner: "agent-b", UpdatedMs: 1762245304512}
}

func TestHintRoundTrips(t *testing.T) {
	b, err := EncodeHint(sampleHint())
	if err != nil {
		t.Fatal(err)
	}
	want := `{"cg":"orders.g3","cluster":"c-01JB8Y8N4Q","epoch":8,"format":1,"head_at_least":1843,"latest_ckpt":1000,"owner":"agent-b","updated_ms":1762245304512}`
	if string(b) != want {
		t.Fatalf("encoded %s", b)
	}
	got, err := DecodeHint(b)
	if err != nil || *got != *sampleHint() {
		t.Fatalf("decoded %+v, %v", got, err)
	}
}

func TestHintValidation(t *testing.T) {
	cases := map[string]func(h *Hint){
		"format":            func(h *Hint) { h.Format = 2 },
		"bad cluster":       func(h *Hint) { h.Cluster = "a b" },
		"bad cg":            func(h *Hint) { h.CG = "" },
		"bad owner":         func(h *Hint) { h.Owner = "a/b" },
		"head zero":         func(h *Hint) { h.HeadAtLeast = 0 },
		"checkpoint ahead":  func(h *Hint) { h.LatestCkpt = h.HeadAtLeast + 1 },
		"epoch zero":        func(h *Hint) { h.Epoch = 0 },
		"negative updated":  func(h *Hint) { h.UpdatedMs = -1 },
		"checkpoint at one": func(h *Hint) { h.HeadAtLeast, h.LatestCkpt = 1, 2 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			h := sampleHint()
			mutate(h)
			if _, err := EncodeHint(h); err == nil {
				t.Fatalf("encoded %+v", h)
			}
		})
	}
}

func TestHintDecodeIsStrict(t *testing.T) {
	good, err := EncodeHint(sampleHint())
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"not canonical": bytes.Replace(good, []byte(`{"cg"`), []byte(`{ "cg"`), 1),
		"unknown field": bytes.Replace(good, []byte(`{"cg"`), []byte(`{"a":1,"cg"`), 1),
		"truncated":     good[:len(good)-1],
		"float":         bytes.Replace(good, []byte(`"epoch":8`), []byte(`"epoch":8.0`), 1),
		"negative":      bytes.Replace(good, []byte(`"epoch":8`), []byte(`"epoch":-8`), 1),
		"commit record": []byte(`{"format":1}`),
	}
	for name, in := range cases {
		if _, err := DecodeHint(in); err == nil {
			t.Errorf("%s: decoded %s", name, in)
		}
	}
	if _, err := DecodeHint(bytes.Replace(good, []byte(`"format":1`), []byte(`"format":2`), 1)); !errors.Is(err, ErrUnsupportedFormat) {
		t.Fatalf("future format: %v", err)
	}
}

func FuzzDecodeHint(f *testing.F) {
	b, err := EncodeHint(sampleHint())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	f.Fuzz(func(t *testing.T, in []byte) {
		h, err := DecodeHint(in)
		if err != nil {
			return
		}
		out, err := EncodeHint(h)
		if err != nil {
			t.Fatalf("decoded hint does not re-encode: %v", err)
		}
		if !bytes.Equal(out, in) {
			t.Fatalf("decode/encode changed bytes:\n in %s\nout %s", in, out)
		}
	})
}
