package server

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/tlstest"
)

func newCA(t *testing.T, name string) *tlstest.CA {
	t.Helper()
	ca, err := tlstest.New(t.TempDir(), name)
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

func issue(t *testing.T, ca *tlstest.CA, name string) TLSFiles {
	t.Helper()
	cert, key, err := ca.Issue(name)
	if err != nil {
		t.Fatal(err)
	}
	return TLSFiles{Cert: cert, Key: key}
}

func secured(t *testing.T, f TLSFiles) *TLS {
	t.Helper()
	s, err := NewTLS(f, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	// Every handshake looks at the files again.
	s.server.every = 0
	return s
}

func serveTLS(t *testing.T, h http.Handler, s *TLS) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveOn(t, ln, h, s)
	return "https://" + ln.Addr().String()
}

func serveOn(t *testing.T, ln net.Listener, h http.Handler, s *TLS) {
	srv := NewHTTPServer("", h, s, slog.New(slog.DiscardHandler))
	go func() { _ = Serve(srv, ln) }()
	t.Cleanup(func() { _ = srv.Close() })
}

// caller trusts one CA and shows own, if there is one.
func caller(t *testing.T, ca *tlstest.CA, own TLSFiles) *http.Client {
	t.Helper()
	raw, err := os.ReadFile(ca.File)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &tls.Config{RootCAs: x509.NewCertPool()}
	cfg.RootCAs.AppendCertsFromPEM(raw)
	if own.Cert != "" {
		pair, err := tls.LoadX509KeyPair(own.Cert, own.Key)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, ForceAttemptHTTP2: true, DisableKeepAlives: true}}
}

// peer is who answers, or why nobody does.
func peer(c *http.Client, url string) (string, error) {
	res, err := c.Get(url + "/healthz")
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	return res.TLS.PeerCertificates[0].Subject.CommonName, nil
}

func TestTheAPIOverTLS(t *testing.T) {
	ca := newCA(t, "ca")
	a := startAgent(t, memory.New(memory.Config{}), "agent-a")
	mustCreate(t, a, "orders", 1)
	url := serveTLS(t, NewHandler(a, HTTPConfig{}), secured(t, issue(t, ca, "agent")))
	for _, opts := range [][]connect.ClientOption{nil, {connect.WithGRPC()}, {connect.WithGRPCWeb()}} {
		if _, err := pipberryv1connect.NewLogServiceClient(caller(t, ca, TLSFiles{}), url, opts...).DescribeCluster(testCtx(t), connect.NewRequest(&pipberryv1.DescribeClusterRequest{})); err != nil {
			t.Error(err)
		}
	}
	res, err := caller(t, ca, TLSFiles{}).Get(url + "/healthz")
	if err != nil || res.ProtoMajor != 2 {
		t.Errorf("no HTTP/2: %+v %v", res, err)
	}
	if _, err := peer(caller(t, newCA(t, "other"), TLSFiles{}), url); err == nil || !strings.Contains(err.Error(), "unknown authority") {
		t.Errorf("a client that trusts somebody else got %v", err)
	}
	old := caller(t, ca, TLSFiles{})
	old.Transport.(*http.Transport).TLSClientConfig.MaxVersion = tls.VersionTLS11
	if _, err := peer(old, url); err == nil {
		t.Error("took TLS 1.1")
	}
	plain, err := http.Get(strings.Replace(url, "https", "http", 1) + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Body.Close()
	if body, _ := io.ReadAll(plain.Body); plain.StatusCode != http.StatusBadRequest {
		t.Errorf("without TLS: %d %s", plain.StatusCode, body)
	}
}

// Certificates are renewed by whoever makes them, file by file, while the
// agent runs.
func TestACertificateIsRenewedInPlace(t *testing.T) {
	ca := newCA(t, "ca")
	files, next := issue(t, ca, "first"), issue(t, ca, "second")
	url := serveTLS(t, http.NotFoundHandler(), secured(t, files))
	c := caller(t, ca, TLSFiles{})
	want := func(name string) {
		t.Helper()
		if got, err := peer(c, url); err != nil || got != name {
			t.Fatalf("%q answers, not %q: %v", got, name, err)
		}
	}
	move := func(from, to string) {
		t.Helper()
		raw, err := os.ReadFile(from)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(to, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want("first")
	move(next.Cert, files.Cert)
	want("first")
	move(next.Key, files.Key)
	want("second")
	if err := os.WriteFile(files.Cert, []byte("half a cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	want("second")
}

func TestClientsNeedACertificateOfTheirCA(t *testing.T) {
	ca, clients := newCA(t, "ca"), newCA(t, "clients")
	files := issue(t, ca, "agent")
	files.ClientCA = clients.File
	url := serveTLS(t, http.NotFoundHandler(), secured(t, files))
	for name, own := range map[string]TLSFiles{"none": {}, "one of another CA": issue(t, ca, "stranger")} {
		if _, err := peer(caller(t, ca, own), url); err == nil {
			t.Errorf("%s was enough", name)
		}
	}
	if _, err := peer(caller(t, ca, issue(t, clients, "app")), url); err != nil {
		t.Error(err)
	}
}

func TestTLSFilesThatAreNoGood(t *testing.T) {
	ca := newCA(t, "ca")
	good, other := issue(t, ca, "agent"), issue(t, ca, "other")
	for name, f := range map[string]TLSFiles{
		"no such file":       {Cert: "nope.pem", Key: good.Key},
		"another key":        {Cert: good.Cert, Key: other.Key},
		"a CA without certs": {Cert: good.Cert, Key: good.Key, ClientCA: good.Key},
		"a missing CA":       {CA: "nope.pem"},
	} {
		if _, err := NewTLS(f, slog.New(slog.DiscardHandler)); err == nil {
			t.Errorf("%s is fine", name)
		}
	}
}

// Agents that want certificates from everybody get one from each other. And a
// token that came in over TLS never goes on without.
func TestForwardingOverTLS(t *testing.T) {
	ca := newCA(t, "ca")
	files := issue(t, ca, "agents")
	files.ClientCA, files.CA = ca.File, ca.File
	s := memory.New(memory.Config{})
	const token = "the-token"
	up := func(name, scheme string) (*Agent, string) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		cfg := testAgentConfig(s, name)
		live := liveConfig(name)
		live.Endpoint = scheme + "://" + ln.Addr().String()
		cfg.Liveness = live
		a, err := StartAgent(testCtx(t), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(a.Close)
		secure := secured(t, files)
		serveOn(t, ln, NewHandler(a, HTTPConfig{Tokens: everything(t, token), ForwardToOwner: true, TLS: secure}), secure)
		return a, "https://" + ln.Addr().String()
	}
	produce := func(url, topic string) *pipberryv1.ProduceResponse {
		t.Helper()
		req := connect.NewRequest(&pipberryv1.ProduceRequest{Topic: topic, ProducerId: producerA[:], Records: []*pipberryv1.Record{{Value: []byte("v")}}})
		req.Header().Set("Authorization", "Bearer "+token)
		res, err := pipberryv1connect.NewLogServiceClient(caller(t, ca, files), url).Produce(testCtx(t), req)
		if err != nil {
			t.Fatal(err)
		}
		return res.Msg
	}
	owner, _ := up("agent-b", "https")
	mustCreate(t, owner, "orders", 1)
	a, url := up("agent-a", "https")
	waitMembers(t, a, "agent-a", "agent-b")
	if r := produce(url, "orders"); r.Result != pipberryv1.Result_RESULT_COMMITTED {
		t.Fatalf("over TLS: %+v", r)
	}
	plain, _ := up("agent-c", "http")
	mustCreate(t, plain, "clicks", 1)
	waitMembers(t, a, "agent-a", "agent-b", "agent-c")
	if r := produce(url, "clicks"); r.Result != pipberryv1.Result_RESULT_NOT_OWNER || r.OwnerHint != "agent-c" {
		t.Fatalf("to an agent without TLS: %+v", r)
	}
}
