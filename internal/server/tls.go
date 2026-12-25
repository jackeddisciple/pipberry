package server

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// TLSFiles names PEM files. Those that serve are read again when they change,
// so that certificates are renewed without a restart.
type TLSFiles struct {
	Cert, Key string
	// ClientCA signs the certificates that clients have to show. If empty they
	// need none.
	ClientCA string
	// CA signs the certificates of the other agents, if no CA of the host does.
	CA string
}

// TLS is how an agent proves who it is and checks who others are.
type TLS struct {
	server *reread[*tls.Config]
	client *tls.Config
}

// NewTLS reads the files. Without a certificate there is only a client.
func NewTLS(f TLSFiles, log *slog.Logger) (*TLS, error) {
	t := &TLS{client: &tls.Config{MinVersion: tls.VersionTLS12}}
	if f.CA != "" {
		pool, err := pool(f.CA)
		if err != nil {
			return nil, err
		}
		t.client.RootCAs = pool
	}
	if f.Cert == "" {
		return t, nil
	}
	var err error
	t.server, err = newReread(log, f.serve, f.Cert, f.Key, f.ClientCA)
	if err != nil {
		return nil, err
	}
	t.client.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &t.server.get().Certificates[0], nil
	}
	return t, nil
}

// ClientTLS is what a client at the command line needs. It is nil if there are
// no files.
func ClientTLS(f TLSFiles) (*tls.Config, error) {
	if f == (TLSFiles{}) {
		return nil, nil
	}
	if (f.Cert == "") != (f.Key == "") {
		return nil, errors.New("a certificate goes with its key")
	}
	t, err := NewTLS(f, slog.New(slog.DiscardHandler))
	if err != nil {
		return nil, err
	}
	return t.client, nil
}

func (f TLSFiles) serve() (*tls.Config, error) {
	pair, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, fmt.Errorf("certificate %s: %w", f.Cert, err)
	}
	c := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}, NextProtos: []string{"h2", "http/1.1"}}
	if f.ClientCA != "" {
		if c.ClientCAs, err = pool(f.ClientCA); err != nil {
			return nil, err
		}
		c.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return c, nil
}

func pool(file string) (*x509.CertPool, error) {
	raw, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	p := x509.NewCertPool()
	if !p.AppendCertsFromPEM(raw) {
		return nil, fmt.Errorf("%s has no certificates", file)
	}
	return p, nil
}

// serves reports whether the agent itself speaks TLS.
func (t *TLS) serves() bool { return t != nil && t.server != nil }

// NewHTTPServer speaks HTTP/1.1 and HTTP/2, over TLS if there is a certificate.
// Without one HTTP/2 is in the clear, so that gRPC clients work on a local
// network. No write timeout: fetches long poll.
func NewHTTPServer(addr string, h http.Handler, secure *TLS, log *slog.Logger) *http.Server {
	s := &http.Server{Addr: addr, Handler: h, Protocols: new(http.Protocols), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelInfo)}
	s.Protocols.SetHTTP1(true)
	if secure.serves() {
		s.Protocols.SetHTTP2(true)
		s.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return secure.server.get(), nil }}
	} else {
		s.Protocols.SetUnencryptedHTTP2(true)
	}
	return s
}

// Serve answers on ln until s is shut down.
func Serve(s *http.Server, ln net.Listener) error {
	if s.TLSConfig != nil {
		return s.ServeTLS(ln, "", "")
	}
	return s.Serve(ln)
}

// reread is what was made of some files. It is made again when they change,
// and stays as it is if that fails.
type reread[T any] struct {
	files []string
	make  func() (T, error)
	log   *slog.Logger
	// every is how often the files are looked at, at most.
	every time.Duration
	began time.Time
	// next is when to look again, counted from began.
	next atomic.Int64
	now  atomic.Pointer[T]

	// mu is held by the one that looks. The others go on with what there is.
	mu   sync.Mutex
	seen []fs.FileInfo
}

func newReread[T any](log *slog.Logger, make func() (T, error), files ...string) (*reread[T], error) {
	r := &reread[T]{files: slices.DeleteFunc(files, func(f string) bool { return f == "" }), make: make, log: log, every: time.Second, began: time.Now()}
	r.seen = r.look()
	made, err := make()
	if err != nil {
		return nil, err
	}
	r.now.Store(&made)
	return r, nil
}

func (r *reread[T]) look() []fs.FileInfo {
	out := make([]fs.FileInfo, len(r.files))
	for i, f := range r.files {
		out[i], _ = os.Stat(f)
	}
	return out
}

func unchanged(a, b fs.FileInfo) bool {
	if a == nil || b == nil {
		return a == b
	}
	return os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

func (r *reread[T]) get() T {
	if at := time.Since(r.began); int64(at) >= r.next.Load() && r.mu.TryLock() {
		defer r.mu.Unlock()
		r.next.Store(int64(at + r.every))
		r.again()
	}
	return *r.now.Load()
}

func (r *reread[T]) again() {
	seen := r.look()
	if slices.EqualFunc(seen, r.seen, unchanged) {
		return
	}
	r.seen = seen
	made, err := r.make()
	if err != nil {
		r.log.Warn("changed files are no good, the old ones stay in use", "files", r.files, "err", err)
		return
	}
	r.log.Info("files changed and are in use", "files", r.files)
	r.now.Store(&made)
}
