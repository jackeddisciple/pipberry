package server

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func ask(t *testing.T, method, url string, header map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(testCtx(t), method, url, strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	return res
}

// preflight is what a browser asks before the SDK's first call from a page.
func preflight(t *testing.T, base, origin string) *http.Response {
	return ask(t, http.MethodOptions, base+pipberryv1connect.LogServiceProduceProcedure, map[string]string{
		"Origin": origin, "Access-Control-Request-Method": "POST", "Access-Control-Request-Headers": "authorization,connect-protocol-version,connect-timeout-ms,content-type",
	})
}

func TestPagesOfTheOriginsGivenMayCall(t *testing.T) {
	const app = "https://app.example.com"
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{AllowOrigins: []string{app}, Tokens: everything(t, "secret")})
	res := preflight(t, sv.url, app)
	if res.StatusCode != http.StatusNoContent || res.Header.Get("Access-Control-Allow-Origin") != app || !strings.Contains(res.Header.Get("Access-Control-Allow-Methods"), "POST") {
		t.Fatalf("preflight: %d %v", res.StatusCode, res.Header)
	}
	may := strings.ToLower(res.Header.Get("Access-Control-Allow-Headers"))
	for _, h := range []string{"authorization", "connect-protocol-version", "connect-timeout-ms", "content-type", "grpc-timeout", "x-grpc-web", "x-user-agent"} {
		if !strings.Contains(may, h) {
			t.Errorf("a page may not send %s: %q", h, may)
		}
	}

	// A page has to hear why it was refused, and by whom.
	for name, token := range map[string]string{"with a token": "secret", "without one": "wrong"} {
		res := ask(t, http.MethodPost, sv.url+pipberryv1connect.LogServiceListTopicsProcedure, map[string]string{"Origin": app, "Content-Type": "application/json", "Authorization": "Bearer " + token})
		if want := map[string]int{"secret": 200, "wrong": 401}[token]; res.StatusCode != want || res.Header.Get("Access-Control-Allow-Origin") != app || !strings.Contains(res.Header.Get("Access-Control-Expose-Headers"), AgentHeader) {
			t.Errorf("%s: %d %v", name, res.StatusCode, res.Header)
		}
	}
	if res := ask(t, http.MethodGet, sv.url+"/healthz", map[string]string{"Origin": app}); res.Header.Get("Access-Control-Allow-Origin") != app || res.Header.Get("Vary") != "Origin" {
		t.Errorf("healthz: %v", res.Header)
	}

	for _, other := range []string{"https://evil.example.com", "https://app.example.com.evil.com", "http://app.example.com", "https://app.example.com:8443", "null", "http://localhost:3000"} {
		if res := preflight(t, sv.url, other); res.StatusCode < 300 || res.Header.Get("Access-Control-Allow-Origin") != "" {
			t.Errorf("a page of %s may call: %d %v", other, res.StatusCode, res.Header)
		}
	}
	if res := ask(t, http.MethodGet, sv.url+"/healthz", nil); res.StatusCode != http.StatusOK || res.Header.Get("Access-Control-Allow-Origin") != "" || res.Header.Get("Vary") != "Origin" {
		t.Errorf("no page at all: %d %v", res.StatusCode, res.Header)
	}
}

func TestWhichOriginsAreMeant(t *testing.T) {
	for _, c := range []struct {
		allow, origin string
		want          bool
	}{
		{"*", "https://anything.example", true},
		{"*", "null", true},
		{"https://App.Example.com", "https://app.example.com", true},
		{"localhost", "http://localhost:5173", true},
		{"localhost", "https://localhost", true},
		{"localhost", "http://app.localhost:3000", true},
		{"localhost", "http://127.0.0.1:8080", true},
		{"localhost", "http://[::1]:8080", true},
		{"localhost", "http://localhost.evil.com", false},
		{"localhost", "http://notlocalhost", false},
		{"localhost", "http://192.168.1.4:3000", false},
		{"localhost", "file://localhost", false},
		{"localhost", "null", false},
		{"localhost", "", false},
	} {
		if got := mayCall([]string{"https://other.example", c.allow}, c.origin); got != c.want {
			t.Errorf("%q with %q allowed: %v", c.origin, c.allow, got)
		}
	}
}

// Whoever sets nothing gets what there was before: no page can use the agent.
func TestNoPageMayCallUnlessToldSo(t *testing.T) {
	sv := serve(t, memory.New(memory.Config{}), HTTPConfig{})
	if res := preflight(t, sv.url, "http://localhost:3000"); res.StatusCode != http.StatusMethodNotAllowed || len(res.Header.Values("Vary")) != 0 {
		t.Errorf("preflight: %d %v", res.StatusCode, res.Header)
	}
	res := ask(t, http.MethodPost, sv.url+pipberryv1connect.LogServiceListTopicsProcedure, map[string]string{"Origin": "http://localhost:3000", "Content-Type": "application/json"})
	if res.StatusCode != http.StatusOK || res.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("call: %d %v", res.StatusCode, res.Header)
	}
}
