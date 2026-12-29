package conformance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// call is all a client in another language needs: JSON over HTTP.
func call(t *testing.T, method, url string, in, out any) int {
	t.Helper()
	body, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	if out != nil && res.StatusCode == http.StatusOK {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("%s %s answered %s", method, url, raw)
		}
	}
	return res.StatusCode
}

func served(t *testing.T) string {
	t.Helper()
	vs, err := Vectors()
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(Handler(vs))
	t.Cleanup(srv.Close)
	return srv.URL
}

func mustLoad(t *testing.T) []Vector {
	t.Helper()
	vs, err := Load("vectors")
	if err != nil {
		t.Fatal(err)
	}
	return vs
}

var pid16 = append(bytes.Clone(pid), make([]byte, 16-len(pid))...)

func TestTheVectorsInTheBinaryAreThoseOnDisk(t *testing.T) {
	disk := mustLoad(t)
	var got []Vector
	if code := call(t, http.MethodGet, served(t)+"/vectors", nil, &got); code != http.StatusOK || len(got) != len(disk) {
		t.Fatalf("%d, %d vectors of %d", code, len(got), len(disk))
	}
	for i := range got {
		if got[i].Name != disk[i].Name || len(got[i].Steps) != len(disk[i].Steps) {
			t.Errorf("vector %d is %s, on disk %s", i, got[i].Name, disk[i].Name)
		}
	}
}

func TestAVectorOverHTTP(t *testing.T) {
	base := served(t)
	run := func(results string) (diffs []string) {
		t.Helper()
		var started Started
		if code := call(t, http.MethodPost, base+"/clusters", map[string]string{"vector": "trimmed-while-reading"}, &started); code != http.StatusOK || len(started.URLs) != 1 {
			t.Fatalf("start: %d %+v", code, started)
		}
		agent := started.URLs[0] + "/pipberry.v1.LogService/"
		at := fmt.Sprintf("%s/clusters/%s/", base, started.ID)
		v := vector(t, "trimmed-while-reading")
		seq := 0
		for _, s := range v.Steps {
			switch {
			case s.Send != nil:
				var recs []map[string][]byte
				for _, r := range s.Send.Records {
					recs = append(recs, map[string][]byte{"value": r.Bytes()})
				}
				if code := call(t, http.MethodPost, agent+"Produce", map[string]any{"topic": v.Topic.Name, "partition": s.Send.Partition, "producerId": pid16, "sequence": seq, "records": recs}, nil); code != http.StatusOK {
					t.Fatalf("produce: %d", code)
				}
				seq++
			case s.Trim != nil:
				if code := call(t, http.MethodPost, at+"trim", s.Trim, nil); code != http.StatusNoContent {
					t.Fatalf("trim: %d", code)
				}
			}
		}
		var verdict struct{ Diffs []string }
		if code := call(t, http.MethodPost, at+"check", json.RawMessage(results), &verdict); code != http.StatusOK {
			t.Fatalf("check: %d", code)
		}
		if code := call(t, http.MethodPost, at+"check", json.RawMessage(results), nil); code != http.StatusNotFound {
			t.Errorf("a cluster can be checked twice: %d", code)
		}
		if _, err := http.Get(started.URLs[0]); err == nil {
			t.Error("its agents are still there")
		}
		return verdict.Diffs
	}
	v := vector(t, "trimmed-while-reading")
	good, err := json.Marshal(map[string]any{"results": v.Expect.Results, "reads": v.Expect.Reads})
	if err != nil {
		t.Fatal(err)
	}
	if diffs := run(string(good)); diffs == nil || len(diffs) != 0 {
		t.Errorf("a perfect client: %q", diffs)
	}
	if diffs := run(`{"results": [], "reads": []}`); len(diffs) == 0 {
		t.Error("a client that did nothing passes")
	}
}

func TestWhatTheHandlerDoesNotKnow(t *testing.T) {
	base := served(t)
	for path, body := range map[string]string{
		"/clusters":         `{"vector": "nope"}`,
		"/clusters/9/trim":  `{}`,
		"/clusters/9/check": `{}`,
	} {
		if code := call(t, http.MethodPost, base+path, json.RawMessage(body), nil); code != http.StatusNotFound {
			t.Errorf("%s %s: %d", path, body, code)
		}
	}
	if code := call(t, http.MethodPost, base+"/clusters", json.RawMessage(`{"vektor": "happy-path"}`), nil); code != http.StatusBadRequest {
		t.Errorf("a typo: %d", code)
	}
}

// The browser test of an SDK runs the vectors from a page.
func TestPagesMayCallTheSimulatedAgents(t *testing.T) {
	base := served(t)
	var started Started
	call(t, http.MethodPost, base+"/clusters", map[string]string{"vector": "happy-path"}, &started)
	for _, url := range []string{base + "/vectors", started.URLs[0] + "/pipberry.v1.LogService/Produce"} {
		req, _ := http.NewRequest(http.MethodOptions, url, nil)
		req.Header.Set("Origin", "http://localhost:1234")
		req.Header.Set("Access-Control-Request-Method", "POST")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusNoContent || res.Header.Get("Access-Control-Allow-Origin") == "" {
			t.Errorf("%s: %d %v", url, res.StatusCode, res.Header)
		}
	}
	res, err := http.Post(started.URLs[0]+"/pipberry.v1.LogService/DescribeAgent", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.Header.Get(AgentHeader) == "" {
		t.Error("nobody says who answered")
	}
}
