// Package faultproxy puts Toxiproxy between a client and an object store.
// It works on TCP connections, so TLS and request signatures survive, and
// the store sees real requests whose replies are lost or that arrive late.
package faultproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"
)

const Program = "toxiproxy-server"

// Find locates Toxiproxy: the path given, if any, then next to this
// program, then on PATH.
func Find(path string) (string, error) {
	if path != "" {
		return exec.LookPath(path)
	}
	if self, err := os.Executable(); err == nil {
		if found, err := exec.LookPath(filepath.Join(filepath.Dir(self), Program)); err == nil {
			return found, nil
		}
	}
	found, err := exec.LookPath(Program)
	if err != nil {
		return "", fmt.Errorf("%s is neither next to pipberry nor on PATH: make bin/%s installs it", Program, Program)
	}
	return found, nil
}

// Server is a Toxiproxy process on a free local port.
type Server struct {
	api  string
	cmd  *exec.Cmd
	done chan struct{}
}

func Start(ctx context.Context, program string) (*Server, error) {
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	s := &Server{api: "http://127.0.0.1:" + port, cmd: exec.Command(program, "-host", "127.0.0.1", "-port", port), done: make(chan struct{})}
	var log bytes.Buffer
	s.cmd.Stdout, s.cmd.Stderr = &log, &log
	if err := s.cmd.Start(); err != nil {
		return nil, fmt.Errorf("faultproxy: %w", err)
	}
	go func() {
		_ = s.cmd.Wait()
		close(s.done)
	}()
	for {
		if err = call(ctx, http.MethodGet, s.api+"/version", nil, nil); err == nil {
			return s, nil
		}
		select {
		case <-s.done:
			return nil, fmt.Errorf("faultproxy: %s stopped: %s", program, bytes.TrimSpace(log.Bytes()))
		case <-ctx.Done():
			s.Close()
			return nil, fmt.Errorf("faultproxy: %s did not answer: %w", program, err)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (s *Server) Close() {
	_ = s.cmd.Process.Kill()
	<-s.done
}

func freePort() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	_, port, err := net.SplitHostPort(ln.Addr().String())
	return port, err
}

// Proxy forwards connections to one upstream. Its faults apply to all its
// connections, open ones included. The zero Fault heals it.
type Proxy struct {
	Addr string
	url  string

	mu sync.Mutex
	on []string
}

// Fault is what a proxy does to bytes. Unset fields do nothing.
type Fault struct {
	// LoseReplies closes a connection as soon as its next reply begins, so
	// the request was served and nobody hears of it.
	LoseReplies bool
	// Hold keeps request bytes back this long before they go upstream, even
	// once the client has given up.
	Hold time.Duration
	// Slow delays replies.
	Slow time.Duration
	// Silent drops everything in both directions: a network that is gone.
	Silent bool
}

// UpstreamOf is the host:port behind an endpoint URL.
func UpstreamOf(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" {
		return "", fmt.Errorf("faultproxy: %q is no endpoint URL", endpoint)
	}
	port := u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	return net.JoinHostPort(u.Hostname(), port), nil
}

func (s *Server) Proxy(ctx context.Context, name, upstream string) (*Proxy, error) {
	var got struct {
		Listen string `json:"listen"`
	}
	in := map[string]any{"name": name, "listen": "127.0.0.1:0", "upstream": upstream, "enabled": true}
	if err := call(ctx, http.MethodPost, s.api+"/proxies", in, &got); err != nil {
		return nil, err
	}
	return &Proxy{Addr: got.Listen, url: s.api + "/proxies/" + url.PathEscape(name)}, nil
}

type toxic struct {
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Stream     string         `json:"stream"`
	Toxicity   float64        `json:"toxicity"`
	Attributes map[string]any `json:"attributes"`
}

func (f Fault) toxics() []toxic {
	var out []toxic
	add := func(kind, stream string, attrs map[string]any) {
		out = append(out, toxic{Name: kind + "_" + stream, Type: kind, Stream: stream, Toxicity: 1, Attributes: attrs})
	}
	if f.LoseReplies {
		add("limit_data", "downstream", map[string]any{"bytes": 0})
	}
	if f.Hold > 0 {
		add("latency", "upstream", map[string]any{"latency": f.Hold.Milliseconds()})
	}
	if f.Slow > 0 {
		add("latency", "downstream", map[string]any{"latency": f.Slow.Milliseconds()})
	}
	if f.Silent {
		add("timeout", "upstream", map[string]any{"timeout": 0})
		add("timeout", "downstream", map[string]any{"timeout": 0})
	}
	return out
}

// Set replaces whatever the proxy does with f.
func (p *Proxy) Set(ctx context.Context, f Fault) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(p.on) > 0 {
		if err := call(ctx, http.MethodDelete, p.url+"/toxics/"+p.on[0], nil, nil); err != nil {
			return err
		}
		p.on = p.on[1:]
	}
	for _, t := range f.toxics() {
		if err := call(ctx, http.MethodPost, p.url+"/toxics", t, nil); err != nil {
			return err
		}
		p.on = append(p.on, t.Name)
	}
	return nil
}

func call(ctx context.Context, method, url string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("faultproxy: %w", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err == nil && res.StatusCode >= 300 {
		err = errors.New(res.Status + ": " + string(bytes.TrimSpace(raw)))
	}
	if err == nil && out != nil {
		err = json.Unmarshal(raw, out)
	}
	if err != nil {
		return fmt.Errorf("faultproxy: %s %s: %w", method, req.URL.Path, err)
	}
	return nil
}
