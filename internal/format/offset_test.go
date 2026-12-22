package format

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func sampleOffset() *OffsetCommit {
	return &OffsetCommit{
		Format: OffsetFormat, Cluster: "c1", Group: "billing", Topic: "orders", Partition: 3, Gen: 7,
		Prev: &PrevLink{Gen: 6, SHA256: SumSHA256([]byte("six"))}, Offset: 1200, Member: "worker-1", Metadata: "run 42", Agent: "agent-b", CreatedMs: 1765411200000,
	}
}

func TestOffsetCommitRoundTrips(t *testing.T) {
	b, err := EncodeOffsetCommit(sampleOffset())
	if err != nil {
		t.Fatal(err)
	}
	want := `{"agent":"agent-b","cluster":"c1","created_ms":1765411200000,"format":1,"gen":7,"group":"billing","member":"worker-1","metadata":"run 42","offset":1200,"partition":3,"prev":{"gen":6,"sha256":"` +
		SumSHA256([]byte("six")).String() + `"},"topic":"orders"}`
	if string(b) != want {
		t.Fatalf("encoded %s", b)
	}
	if got, err := DecodeOffsetCommit(b); err != nil || !reflect.DeepEqual(got, sampleOffset()) {
		t.Fatalf("decoded %+v, %v", got, err)
	}
	first := sampleOffset()
	first.Gen, first.Prev, first.Offset, first.Metadata = 1, nil, 0, ""
	b, err = EncodeOffsetCommit(first)
	if err != nil || bytes.Contains(b, []byte("prev")) || bytes.Contains(b, []byte("metadata")) || !bytes.Contains(b, []byte(`"offset":0`)) {
		t.Fatalf("encoded %s, %v", b, err)
	}
	if got, err := DecodeOffsetCommit(b); err != nil || !reflect.DeepEqual(got, first) {
		t.Fatalf("decoded %+v, %v", got, err)
	}
}

func TestOffsetCommitValidation(t *testing.T) {
	for name, mutate := range map[string]func(*OffsetCommit){
		"format":        func(c *OffsetCommit) { c.Format = 2 },
		"cluster":       func(c *OffsetCommit) { c.Cluster = "" },
		"group":         func(c *OffsetCommit) { c.Group = "a/b" },
		"topic":         func(c *OffsetCommit) { c.Topic = strings.Repeat("x", MaxTopicLen+1) },
		"member":        func(c *OffsetCommit) { c.Member = "" },
		"agent":         func(c *OffsetCommit) { c.Agent = "a b" },
		"gen zero":      func(c *OffsetCommit) { c.Gen = 0 },
		"first linked":  func(c *OffsetCommit) { c.Gen = 1 },
		"no link":       func(c *OffsetCommit) { c.Prev = nil },
		"wrong link":    func(c *OffsetCommit) { c.Prev.Gen = 5 },
		"partition":     func(c *OffsetCommit) { c.Partition = MaxPartitions },
		"long metadata": func(c *OffsetCommit) { c.Metadata = strings.Repeat("x", MaxOffsetMetadata+1) },
		"not text":      func(c *OffsetCommit) { c.Metadata = "\xff" },
		"time":          func(c *OffsetCommit) { c.CreatedMs = -1 },
	} {
		c := sampleOffset()
		mutate(c)
		if _, err := EncodeOffsetCommit(c); err == nil {
			t.Errorf("%s: encoded %+v", name, c)
		}
	}
	good, _ := EncodeOffsetCommit(sampleOffset())
	for name, in := range map[string][]byte{
		"not canonical": bytes.Replace(good, []byte(`{"agent"`), []byte(`{ "agent"`), 1),
		"unknown field": bytes.Replace(good, []byte(`{"agent"`), []byte(`{"a":1,"agent"`), 1),
		"truncated":     good[:len(good)-1],
		"empty note":    bytes.Replace(good, []byte(`"run 42"`), []byte(`""`), 1),
		"negative":      bytes.Replace(good, []byte(`"offset":1200`), []byte(`"offset":-1`), 1),
	} {
		if _, err := DecodeOffsetCommit(in); err == nil {
			t.Errorf("%s: decoded %s", name, in)
		}
	}
	if _, err := DecodeOffsetCommit(bytes.Replace(good, []byte(`"format":1`), []byte(`"format":2`), 1)); !errors.Is(err, ErrUnsupportedFormat) {
		t.Fatalf("future format: %v", err)
	}
}

func TestOffsetChainKeys(t *testing.T) {
	c := OffsetChain{Group: "billing", Topic: "orders", Partition: 12}
	key := c.Key(9)
	if key != "groups/billing/orders/12/log/00000000000000000009.json" || key != OffsetKey("billing", "orders", 12, 9) || c.String() != "billing/orders/12" {
		t.Fatalf("%s, %s", key, c)
	}
	if got, gen, err := ParseOffsetKey(key); err != nil || got != c || gen != 9 {
		t.Fatalf("%+v %d %v", got, gen, err)
	}
	for _, k := range []string{
		"", "groups/billing/orders/12/log/9.json", "groups/billing/orders/012/log/00000000000000000009.json", "groups/billing/orders/-1/log/00000000000000000009.json",
		"groups/billing/orders/12/00000000000000000009.json", "groups/b b/orders/12/log/00000000000000000009.json", "groups/billing/orders/12/log/00000000000000000000.json",
		"groups/billing/orders/12/log/99999999999999999999.json", "cg/billing/orders/12/log/00000000000000000009.json", "groups/billing/orders/99999999/log/00000000000000000009.json",
	} {
		if _, _, err := ParseOffsetKey(k); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("ParseOffsetKey(%q) = %v", k, err)
		}
	}
}

func FuzzDecodeOffsetCommit(f *testing.F) {
	b, err := EncodeOffsetCommit(sampleOffset())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	f.Fuzz(func(t *testing.T, in []byte) {
		c, err := DecodeOffsetCommit(in)
		if err != nil {
			return
		}
		out, err := EncodeOffsetCommit(c)
		if err != nil {
			t.Fatalf("decoded offset does not re-encode: %v", err)
		}
		if !bytes.Equal(out, in) {
			t.Fatalf("decode/encode changed bytes:\n in %s\nout %s", in, out)
		}
	})
}
