package conformance

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
)

func TestEveryVectorLoads(t *testing.T) {
	vs, err := Load("vectors")
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) < 15 {
		t.Fatalf("%d vectors", len(vs))
	}
}

func TestLoadRejectsBadVectors(t *testing.T) {
	good, err := os.ReadFile("vectors/happy-path.json")
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"happy-path":   strings.Replace(string(good), `"topic"`, `"topik"`, 1),
		"other-name":   string(good),
		"happy-path-2": strings.Replace(string(good), `"name": "happy-path"`, `"name": "happy-path-2"`, 1) + "{",
		"typo":         strings.Replace(strings.Replace(string(good), `"name": "happy-path"`, `"name": "typo"`, 1), `"offset": 0`, `"error": "unknown"`, 1),
		"both":         strings.Replace(strings.Replace(string(good), `"name": "happy-path"`, `"name": "both"`, 1), `"offset": 0`, `"offset": 0, "error": "invalid"`, 1),
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, name+".json"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(dir); err == nil {
			t.Errorf("%s loaded", name)
		}
	}
	var v map[string]any
	if err := json.Unmarshal(good, &v); err != nil {
		t.Fatal(err)
	}
	v["name"] = "short"
	exp := v["expect"].(map[string]any)
	exp["results"] = exp["results"].([]any)[:1]
	short, _ := json.Marshal(v)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "short.json"), short, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir); err == nil || !strings.Contains(err.Error(), "results expected") {
		t.Errorf("short results: %v", err)
	}
	if _, err := Load(t.TempDir()); err == nil {
		t.Error("an empty directory loaded")
	}
}

func vector(t *testing.T, name string) Vector {
	vs, err := Load("vectors")
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vs {
		if v.Name == name {
			return v
		}
	}
	t.Fatalf("no vector %s", name)
	return Vector{}
}

func produce(t *testing.T, url string, req *pipberryv1.ProduceRequest) (*pipberryv1.ProduceResponse, error) {
	t.Helper()
	res, err := pipberryv1connect.NewLogServiceClient(http.DefaultClient, url).Produce(context.Background(), connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return res.Msg, nil
}

var pid = []byte{0x01, 0x95, 15: 1}

func one(v string) []*pipberryv1.Record { return []*pipberryv1.Record{{Value: []byte(v)}} }

// A client that changes the batch on retry fails lost-response even if
// it keeps the sequence.
func TestCheckCatchesARetryWithDifferentBytes(t *testing.T) {
	v := vector(t, "lost-response")
	cl := Start(v)
	defer cl.Close()
	url := cl.URLs()[0]
	if _, err := produce(t, url, &pipberryv1.ProduceRequest{Topic: "orders", ProducerId: pid, Records: []*pipberryv1.Record{{Value: []byte("a")}, {Value: []byte("b")}}}); err == nil {
		t.Fatal("the scripted drop did not happen")
	}
	if _, err := produce(t, url, &pipberryv1.ProduceRequest{Topic: "orders", ProducerId: pid, Records: []*pipberryv1.Record{{Value: []byte("a")}, {Value: []byte("B")}}}); err != nil {
		t.Fatal(err)
	}
	res, _ := produce(t, url, &pipberryv1.ProduceRequest{Topic: "orders", ProducerId: pid, Sequence: 1, Records: one("c")})
	off := func(n uint64) *uint64 { return &n }
	diffs := cl.Check([]Outcome{{Offset: off(0)}, {Offset: off(1)}, {Offset: &res.FirstOffset}})
	if len(diffs) != 1 || !strings.Contains(diffs[0], "identical bytes") {
		t.Fatalf("diffs %q", diffs)
	}
	if diffs := cl.Check(nil); len(diffs) != 4 {
		t.Fatalf("missing outcomes: %q", diffs)
	}
}

func TestSimulatedAgentDecidesLikeTheEngine(t *testing.T) {
	v := vector(t, "happy-path")
	cl := Start(v)
	defer cl.Close()
	url := cl.URLs()[0]
	steps := []struct {
		seq   uint64
		want  pipberryv1.Result
		first uint64
	}{
		{0, pipberryv1.Result_RESULT_COMMITTED, 0},
		{0, pipberryv1.Result_RESULT_DUPLICATE, 0},
		{2, pipberryv1.Result_RESULT_OUT_OF_ORDER_SEQUENCE, 0},
		{1, pipberryv1.Result_RESULT_COMMITTED, 1},
	}
	for i, s := range steps {
		res, err := produce(t, url, &pipberryv1.ProduceRequest{Topic: "orders", ProducerId: pid, Sequence: s.seq, Records: one("x")})
		if err != nil || res.Result != s.want || res.FirstOffset != s.first {
			t.Fatalf("step %d: %+v %v", i, res, err)
		}
	}
	other := []byte{0x01, 0x95, 15: 2}
	if res, _ := produce(t, url, &pipberryv1.ProduceRequest{Topic: "orders", ProducerId: other, Sequence: 4, Records: one("x")}); res.Result != pipberryv1.Result_RESULT_UNKNOWN_PRODUCER {
		t.Fatalf("unknown producer: %+v", res)
	}
	for seq := uint64(2); seq < 8; seq++ {
		_, _ = produce(t, url, &pipberryv1.ProduceRequest{Topic: "orders", ProducerId: pid, Sequence: seq, Records: one("x")})
	}
	if res, _ := produce(t, url, &pipberryv1.ProduceRequest{Topic: "orders", ProducerId: pid, Sequence: 0, Records: one("x")}); res.Result != pipberryv1.Result_RESULT_DUPLICATE || !res.OutOfWindow {
		t.Fatalf("out of window: %+v", res)
	}
	if res, _ := produce(t, url, &pipberryv1.ProduceRequest{Topic: "orders", Partition: 9, ProducerId: pid, Records: one("x")}); res.Result != pipberryv1.Result_RESULT_TOPIC_NOT_FOUND {
		t.Fatalf("missing partition: %+v", res)
	}
}
