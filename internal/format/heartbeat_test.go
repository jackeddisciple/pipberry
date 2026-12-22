package format

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func sampleHeartbeat() *Heartbeat {
	return &Heartbeat{
		Format: HeartbeatFormat, Cluster: "c-01JB8Y8N4Q", Agent: "agent-b", Incarnation: "01JC2Q7Y000000000000000000", Seq: 912,
		Endpoint: "http://10.0.0.7:9090", Owned: []OwnedGroup{{CG: "orders.g0", Epoch: 8}, {CG: "orders.g3", Epoch: 2}},
	}
}

func TestHeartbeatRoundTrips(t *testing.T) {
	b, err := EncodeHeartbeat(sampleHeartbeat())
	if err != nil {
		t.Fatal(err)
	}
	want := `{"agent":"agent-b","cluster":"c-01JB8Y8N4Q","endpoint":"http://10.0.0.7:9090","format":1,"incarnation":"01JC2Q7Y000000000000000000","owned_groups":[{"cg":"orders.g0","epoch":8},{"cg":"orders.g3","epoch":2}],"seq":912}`
	if string(b) != want {
		t.Fatalf("encoded %s", b)
	}
	got, err := DecodeHeartbeat(b)
	if err != nil || !reflect.DeepEqual(got, sampleHeartbeat()) {
		t.Fatalf("decoded %+v, %v", got, err)
	}

	bye := &Heartbeat{Format: HeartbeatFormat, Cluster: "c", Agent: "a", Incarnation: "01JC2Q7Y000000000000000000", Seq: 1, Leaving: true, Free: []string{"orders.g1", "orders.g2"}}
	b, err = EncodeHeartbeat(bye)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"agent":"a","cluster":"c","format":1,"free_groups":["orders.g1","orders.g2"],"incarnation":"01JC2Q7Y000000000000000000","leaving":true,"seq":1}`; string(b) != want {
		t.Fatalf("encoded %s", b)
	}
	if got, err := DecodeHeartbeat(b); err != nil || !reflect.DeepEqual(got, bye) {
		t.Fatalf("decoded %+v, %v", got, err)
	}
}

func TestHeartbeatValidation(t *testing.T) {
	cases := map[string]func(h *Heartbeat){
		"format":          func(h *Heartbeat) { h.Format = 2 },
		"bad cluster":     func(h *Heartbeat) { h.Cluster = "a b" },
		"bad agent":       func(h *Heartbeat) { h.Agent = "a/b" },
		"bad incarnation": func(h *Heartbeat) { h.Incarnation = "1" },
		"seq zero":        func(h *Heartbeat) { h.Seq = 0 },
		"not a url":       func(h *Heartbeat) { h.Endpoint = "10.0.0.7:9090" },
		"other scheme":    func(h *Heartbeat) { h.Endpoint = "ftp://10.0.0.7" },
		"credentials":     func(h *Heartbeat) { h.Endpoint = "http://u:p@10.0.0.7" },
		"path":            func(h *Heartbeat) { h.Endpoint = "http://10.0.0.7/api" },
		"query":           func(h *Heartbeat) { h.Endpoint = "http://10.0.0.7?x=1" },
		"long endpoint":   func(h *Heartbeat) { h.Endpoint = "http://" + strings.Repeat("a", MaxEndpointLen) },
		"bad group":       func(h *Heartbeat) { h.Owned[0].CG = "" },
		"epoch zero":      func(h *Heartbeat) { h.Owned[1].Epoch = 0 },
		"unsorted":        func(h *Heartbeat) { h.Owned[0], h.Owned[1] = h.Owned[1], h.Owned[0] },
		"twice":           func(h *Heartbeat) { h.Owned[1].CG = h.Owned[0].CG },
		"bad free group":  func(h *Heartbeat) { h.Free = []string{"a b"} },
		"free unsorted":   func(h *Heartbeat) { h.Free = []string{"orders.g2", "orders.g1"} },
		"free twice":      func(h *Heartbeat) { h.Free = []string{"orders.g1", "orders.g1"} },
		"owned and free":  func(h *Heartbeat) { h.Free = []string{"orders.g1", "orders.g3"} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			h := sampleHeartbeat()
			mutate(h)
			if _, err := EncodeHeartbeat(h); err == nil {
				t.Fatalf("encoded %+v", h)
			}
		})
	}
}

func TestHeartbeatDecodeIsStrict(t *testing.T) {
	good, err := EncodeHeartbeat(sampleHeartbeat())
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"not canonical": bytes.Replace(good, []byte(`{"agent"`), []byte(`{ "agent"`), 1),
		"unknown field": bytes.Replace(good, []byte(`{"agent"`), []byte(`{"a":1,"agent"`), 1),
		"truncated":     good[:len(good)-1],
		"leaving false": bytes.Replace(good, []byte(`"owned_groups"`), []byte(`"leaving":false,"owned_groups"`), 1),
		"negative":      bytes.Replace(good, []byte(`"seq":912`), []byte(`"seq":-9`), 1),
		"hint":          []byte(`{"format":1}`),
	}
	for name, in := range cases {
		if _, err := DecodeHeartbeat(in); err == nil {
			t.Errorf("%s: decoded %s", name, in)
		}
	}
	if _, err := DecodeHeartbeat(bytes.Replace(good, []byte(`"format":1`), []byte(`"format":2`), 1)); !errors.Is(err, ErrUnsupportedFormat) {
		t.Fatalf("future format: %v", err)
	}
}

func TestParseAgentKey(t *testing.T) {
	if id, err := ParseAgentKey(AgentKey("agent-b")); err != nil || id != "agent-b" {
		t.Fatalf("%q %v", id, err)
	}
	for _, k := range []string{"", "agents/", "agents/.json", "agents/a", "agents/a/b.json", "agent/a.json", "agents/a b.json"} {
		if _, err := ParseAgentKey(k); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("ParseAgentKey(%q) = %v", k, err)
		}
	}
}

func FuzzDecodeHeartbeat(f *testing.F) {
	b, err := EncodeHeartbeat(sampleHeartbeat())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	f.Fuzz(func(t *testing.T, in []byte) {
		h, err := DecodeHeartbeat(in)
		if err != nil {
			return
		}
		out, err := EncodeHeartbeat(h)
		if err != nil {
			t.Fatalf("decoded heartbeat does not re-encode: %v", err)
		}
		if !bytes.Equal(out, in) {
			t.Fatalf("decode/encode changed bytes:\n in %s\nout %s", in, out)
		}
	})
}
