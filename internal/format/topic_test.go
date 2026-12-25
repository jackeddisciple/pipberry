package format

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func sampleTopic() *TopicRevision {
	return &TopicRevision{
		Format: TopicFormat, Cluster: "c-01JB8Y8N4Q", Topic: "orders", TopicID: testAttempt, Rev: 1,
		Agent: "agent-a", CreatedMs: 1762245304512, Partitions: 4, CGSize: 1,
		RetentionMs: 7 * 24 * 3600 * 1000, MaxRecordBytes: 1 << 20,
		Producers: ProducerRules{Window: 5, ExpiryMs: 7 * 24 * 3600 * 1000},
	}
}

func TestTopicRevisionRoundTrips(t *testing.T) {
	for _, rev := range []*TopicRevision{sampleTopic(), func() *TopicRevision {
		r := sampleTopic()
		r.Rev, r.Prev, r.Partitions = 2, &RevLink{Rev: 1, SHA256: SumSHA256([]byte("rev1"))}, 8
		return r
	}()} {
		b, err := EncodeTopicRevision(rev)
		if err != nil {
			t.Fatal(err)
		}
		if err := CheckCanonical(b); err != nil {
			t.Fatalf("not canonical: %v", err)
		}
		got, err := DecodeTopicRevision(b)
		if err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(rev, got); diff != "" {
			t.Fatalf("round trip (-want +got):\n%s", diff)
		}
	}
}

func TestTopicRevisionIsStrict(t *testing.T) {
	good, err := EncodeTopicRevision(sampleTopic())
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"not canonical":  bytes.Replace(good, []byte(`{"agent"`), []byte(`{ "agent"`), 1),
		"unknown field":  bytes.Replace(good, []byte(`{"agent"`), []byte(`{"after":1,"agent"`), 1),
		"future format":  bytes.Replace(good, []byte(`"format":1`), []byte(`"format":2`), 1),
		"truncated":      good[:len(good)-1],
		"commit record":  []byte(`{"format":1}`),
		"float":          bytes.Replace(good, []byte(`"partitions":4`), []byte(`"partitions":4.0`), 1),
		"negative count": bytes.Replace(good, []byte(`"partitions":4`), []byte(`"partitions":-4`), 1),
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeTopicRevision(in); err == nil {
				t.Fatalf("decoded %s", in)
			}
		})
	}
	if _, err := DecodeTopicRevision(bytes.Replace(good, []byte(`"format":1`), []byte(`"format":2`), 1)); !errors.Is(err, ErrUnsupportedFormat) {
		t.Fatalf("future format: %v", err)
	}
}

func TestTopicRevisionValidation(t *testing.T) {
	cases := map[string]func(r *TopicRevision){
		"format":               func(r *TopicRevision) { r.Format = 2 },
		"bad cluster":          func(r *TopicRevision) { r.Cluster = "a/b" },
		"bad topic":            func(r *TopicRevision) { r.Topic = "" },
		"topic too long":       func(r *TopicRevision) { r.Topic = strings.Repeat("t", MaxTopicLen+1) },
		"bad agent":            func(r *TopicRevision) { r.Agent = ".." },
		"bad topic id":         func(r *TopicRevision) { r.TopicID = "nope" },
		"rev zero":             func(r *TopicRevision) { r.Rev = 0 },
		"rev 1 with prev":      func(r *TopicRevision) { r.Prev = &RevLink{Rev: 0} },
		"rev 2 without prev":   func(r *TopicRevision) { r.Rev = 2 },
		"prev not rev-1":       func(r *TopicRevision) { r.Rev, r.Prev = 3, &RevLink{Rev: 1} },
		"no partitions":        func(r *TopicRevision) { r.Partitions = 0 },
		"too many partitions":  func(r *TopicRevision) { r.Partitions = MaxPartitions + 1 },
		"cg size zero":         func(r *TopicRevision) { r.CGSize = 0 },
		"negative retention":   func(r *TopicRevision) { r.RetentionMs = -1 },
		"negative bytes":       func(r *TopicRevision) { r.RetentionBytes = -1 },
		"record limit zero":    func(r *TopicRevision) { r.MaxRecordBytes = 0 },
		"record limit too big": func(r *TopicRevision) { r.MaxRecordBytes = MaxRecordLimit + 1 },
		"window zero":          func(r *TopicRevision) { r.Producers.Window = 0 },
		"expiry zero":          func(r *TopicRevision) { r.Producers.ExpiryMs = 0 },
		"negative created":     func(r *TopicRevision) { r.CreatedMs = -1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			r := sampleTopic()
			mutate(r)
			if _, err := EncodeTopicRevision(r); err == nil {
				t.Fatalf("encoded %+v", r)
			}
		})
	}
}

func TestClusterInfoRoundTrips(t *testing.T) {
	for stride, want := range map[Stride]string{
		0:  `{"cluster":"cluster-a","created_ms":1762245304512,"format":1}`,
		64: `{"cluster":"cluster-a","created_ms":1762245304512,"format":2,"prune_stride":64}`,
	} {
		in := NewClusterInfo("cluster-a", 1762245304512, stride)
		b, err := EncodeClusterInfo(in)
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != want {
			t.Fatalf("encoded %s", b)
		}
		got, err := DecodeClusterInfo(b)
		if err != nil || *got != *in {
			t.Fatalf("decoded %+v, %v", got, err)
		}
	}
	for _, bad := range []string{
		`{"cluster":"cluster-a","created_ms":1,"format":2}`,
		`{"cluster":"cluster-a","created_ms":1,"format":1,"prune_stride":64}`,
		`{"cluster":"cluster-a","created_ms":1,"format":2,"prune_stride":1}`,
		`{"cluster":"cluster-a","created_ms":1,"format":2,"prune_stride":1048577}`,
		`{"cluster":"cluster-a","created_ms":1,"format":3,"prune_stride":64}`,
		`{"cluster":"a b","created_ms":1,"format":1}`,
		`{"cluster":"cluster-a","created_ms":-1,"format":1}`,
		`{"cluster":"cluster-a","created_ms":1,"format":1,"x":1}`,
	} {
		if _, err := DecodeClusterInfo([]byte(bad)); err == nil {
			t.Errorf("decoded %s", bad)
		}
	}
}

func TestGroupIDs(t *testing.T) {
	for _, tc := range []struct {
		topic      string
		part, size uint32
		want       string
		index      uint32
	}{
		{"orders", 0, 1, "orders.g0", 0},
		{"orders", 3, 1, "orders.g3", 3},
		{"orders", 7, 4, "orders.g1", 1},
		{"a.g1", 2, 1, "a.g1.g2", 2},
	} {
		got := GroupID(tc.topic, tc.part, tc.size)
		if got != tc.want {
			t.Fatalf("GroupID(%s, %d, %d) = %s", tc.topic, tc.part, tc.size, got)
		}
		topic, index, err := ParseGroupID(got)
		if err != nil || topic != tc.topic || index != tc.index {
			t.Fatalf("ParseGroupID(%s) = %s %d %v", got, topic, index, err)
		}
	}
	for _, bad := range []string{"orders", "orders.g", "orders.gx", ".g1", "orders.g01", "orders.g-1", "a/b.g1"} {
		if _, _, err := ParseGroupID(bad); err == nil {
			t.Errorf("parsed %q", bad)
		}
	}
	if err := ValidateID(GroupID(strings.Repeat("t", MaxTopicLen), MaxPartitions-1, 1)); err != nil {
		t.Fatalf("longest group id is invalid: %v", err)
	}
}

func FuzzDecodeTopicRevision(f *testing.F) {
	b, err := EncodeTopicRevision(sampleTopic())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	f.Fuzz(func(t *testing.T, in []byte) {
		r, err := DecodeTopicRevision(in)
		if err != nil {
			return
		}
		out, err := EncodeTopicRevision(r)
		if err != nil {
			t.Fatalf("decoded revision does not re-encode: %v", err)
		}
		if !bytes.Equal(out, in) {
			t.Fatalf("decode/encode changed bytes:\n in %s\nout %s", in, out)
		}
	})
}

func FuzzDecodeClusterInfo(f *testing.F) {
	for _, stride := range []Stride{0, 4096} {
		b, err := EncodeClusterInfo(NewClusterInfo("c-1", 1762245304512, stride))
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		c, err := DecodeClusterInfo(in)
		if err != nil {
			return
		}
		if out, err := EncodeClusterInfo(c); err != nil || !bytes.Equal(out, in) {
			t.Fatalf("decode/encode changed bytes: %v\n in %s\nout %s", err, in, out)
		}
	})
}
