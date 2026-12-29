package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
)

//go:embed page.html
var page string

// policy lets the page run its own script and ask the playground it came from.
var policy = func() string {
	_, script, _ := strings.Cut(page, "<script>")
	script, _, _ = strings.Cut(script, "</script>")
	hash := sha256.Sum256([]byte(script))
	return "default-src 'none'; script-src 'sha256-" + base64.StdEncoding.EncodeToString(hash[:]) +
		"'; style-src 'unsafe-inline'; img-src data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
}()

const (
	aDay = 24 * time.Hour
	// look is how often the clock is looked at. A timer would sleep on when the
	// machine does.
	look       = 5 * time.Second
	partitions = 3
	// maxRequest holds a full batch of the SDKs, as JSON too.
	maxRequest = 2 << 20
)

type settings struct {
	// Tokens is how many there are a day, and PerAddress how many of them one
	// address gets.
	Tokens, PerAddress int
	// Limits of a token, on top of its topics.
	Limits []string
	// AddressHeader is where a proxy says who asks. Empty is without one.
	AddressHeader string
}

func defaults() settings {
	return settings{
		Tokens: 200, PerAddress: 3,
		Limits: []string{"open=8", "calls=20/s,10000/day", "write=256KiB/s,32MiB/day", "read=1MiB/s,256MiB/day"},
	}
}

// playground is a cluster that begins anew every day at midnight UTC.
type playground struct {
	settings
	// below is the part of the bucket with a prefix.
	below func(prefix string) store.Store
	log   *slog.Logger

	mu    sync.Mutex
	today *day
}

// day is one of those clusters, and who may use it.
type day struct {
	ends   time.Time
	agent  *server.Agent
	api    http.Handler
	tokens *server.Tokens
	// kept has a line for each token, for when the playground is restarted.
	kept store.Store

	// given counts the tokens, and by those of each address since the start.
	given int
	by    map[string]int
}

func newPlayground(s settings, below func(string) store.Store, log *slog.Logger) *playground {
	return &playground{settings: s, below: below, log: log}
}

// run has a cluster for each day until ctx ends.
func (p *playground) run(ctx context.Context) {
	clock := time.NewTicker(look)
	defer clock.Stop()
	for ctx.Err() == nil {
		p.turn(ctx, time.Now())
		select {
		case <-ctx.Done():
		case <-clock.C:
		}
	}
	p.replace(nil)
}

// turn begins the day if that was not done, and ends the one before.
func (p *playground) turn(ctx context.Context, now time.Time) {
	if p.open(now) != nil {
		return
	}
	d, err := p.begin(ctx, now.UTC().Truncate(aDay))
	if err != nil {
		p.log.Warn("the day cannot begin yet", "err", err)
		return
	}
	p.log.Info("a new day", "until", d.ends, "tokens", d.given)
	p.replace(d)
}

func (p *playground) replace(d *day) {
	p.mu.Lock()
	before := p.today
	p.today = d
	p.mu.Unlock()
	if before != nil {
		before.agent.Close()
	}
}

// open is today, or nil if that has not begun.
func (p *playground) open(now time.Time) *day {
	p.mu.Lock()
	defer p.mu.Unlock()
	if d := p.today; d != nil && now.Before(d.ends) {
		return d
	}
	return nil
}

func (p *playground) begin(ctx context.Context, start time.Time) (*day, error) {
	name := start.Format(time.DateOnly)
	d := &day{ends: start.Add(aDay), kept: p.below("tokens/" + name), by: map[string]int{}}
	grants, err := remembered(ctx, d.kept)
	if err != nil {
		return nil, err
	}
	d.given = len(grants)
	d.tokens = server.Accept(grants...)

	cfg := config.Defaults()
	cfg.Cluster = "playground"
	cfg.Write.MaxBatchDelay = config.Duration(20 * time.Millisecond)
	cfg.Write.GroupBuffer, cfg.Write.AgentBuffer = 8<<20, 128<<20
	ac := server.Configured(cfg)
	ac.Agent, ac.Version, ac.Logger, ac.Store = "playground", version(), p.log, p.below(name)
	ac.Reader.Cache = server.NewBlockCache(64 << 20)
	// There is nobody else who could take a group over.
	ac.Writer.IdleProbe = 0
	if d.agent, err = server.StartAgent(ctx, ac); err != nil {
		return nil, err
	}
	d.api = server.NewHandler(d.agent, server.HTTPConfig{Tokens: d.tokens, MaxRequestBytes: maxRequest})
	return d, nil
}

func remembered(ctx context.Context, kept store.Store) (out []server.Grant, _ error) {
	all := store.ListAll(ctx, kept, store.ListRequest{})
	if all.Outcome != store.OK {
		return nil, fmt.Errorf("listing the tokens: %v", all.Outcome)
	}
	for _, o := range all.Objects {
		r := kept.Get(ctx, store.GetRequest{Key: o.Key})
		if r.Outcome != store.OK {
			return nil, fmt.Errorf("reading token %s: %v", o.Key, r.Outcome)
		}
		g, err := server.ParseGrant(string(r.Body))
		if err != nil {
			return nil, fmt.Errorf("token %s: %w", o.Key, err)
		}
		out = append(out, g)
	}
	return out, nil
}

// issued is what somebody who asks for a token gets.
type issued struct {
	Token  string    `json:"token"`
	Topic  string    `json:"topic"`
	Until  time.Time `json:"until"`
	Limits []string  `json:"limits"`
}

// errNoneLeft says why there are no tokens before the next day.
type errNoneLeft string

func (e errNoneLeft) Error() string { return string(e) }

// give makes a token for a visitor from some address, with a topic to go with it.
func (p *playground) give(ctx context.Context, d *day, from string) (*issued, error) {
	if err := p.take(d, from); err != nil {
		return nil, err
	}
	name := "guest-" + strings.ToLower(rand.Text()[:8])
	out, grant, err := p.token(name)
	if err == nil {
		out.Until = d.ends
		err = d.settle(ctx, out.Topic, grant)
	}
	if err != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		d.given--
		d.by[from]--
		return nil, err
	}
	d.tokens.Add(grant)
	return out, nil
}

// token makes one for the topics that begin with a name.
func (s settings) token(name string) (*issued, server.Grant, error) {
	limits := append([]string{"topics=" + name + ".*"}, s.Limits...)
	token, grant, err := server.NewToken(name, []server.Scope{server.ScopeProduce, server.ScopeConsume}, limits...)
	return &issued{Token: token, Topic: name + ".orders", Limits: limits}, grant, err
}

func (p *playground) take(d *day, from string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case d.by[from] >= p.PerAddress:
		return errNoneLeft(fmt.Sprintf("you have had %d tokens today, there are more after midnight UTC", p.PerAddress))
	case d.given >= p.Tokens:
		return errNoneLeft(fmt.Sprintf("all %d tokens of today are gone, there are more after midnight UTC", p.Tokens))
	}
	d.given++
	d.by[from]++
	return nil
}

func (d *day) settle(ctx context.Context, topic string, g server.Grant) error {
	res, err := d.agent.CreateTopic(ctx, topics.Create{Name: topic, Partitions: partitions, CGSize: partitions, RetentionMs: aDay.Milliseconds()})
	if err != nil {
		return err
	}
	if res.Outcome != topics.OK {
		return fmt.Errorf("topic %s: %v %s", topic, res.Outcome, res.Reason)
	}
	if r := d.kept.Put(ctx, store.PutRequest{Key: g.Name, Body: []byte(g.String())}); r.Outcome != store.OK {
		return fmt.Errorf("writing down the token of %s: %v", g.Name, r.Outcome)
	}
	return nil
}

// status is how the playground is, for whoever asks.
type status struct {
	Tokens int       `json:"tokens"`
	Left   int       `json:"left"`
	Until  time.Time `json:"until"`
}

func (p *playground) handler() http.Handler {
	mux := http.NewServeMux()
	today := func(next func(http.ResponseWriter, *http.Request, *day)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if d := p.open(time.Now()); d != nil {
				next(w, r, d)
				return
			}
			later(w, http.StatusServiceUnavailable, look, "the playground is starting")
		}
	}
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", policy)
		_, _ = io.WriteString(w, page)
	})
	mux.Handle("GET /status", today(func(w http.ResponseWriter, _ *http.Request, d *day) {
		p.mu.Lock()
		defer p.mu.Unlock()
		say(w, http.StatusOK, status{Tokens: d.given, Left: max(p.Tokens-d.given, 0), Until: d.ends})
	}))
	mux.Handle("POST /token", today(func(w http.ResponseWriter, r *http.Request, d *day) {
		got, err := p.give(r.Context(), d, asker(r, p.AddressHeader))
		var none errNoneLeft
		switch {
		case errors.As(err, &none):
			later(w, http.StatusTooManyRequests, time.Until(d.ends), none.Error())
		case err != nil:
			p.log.Warn("no token for a visitor", "err", err)
			later(w, http.StatusServiceUnavailable, look, "that did not work out, try again in a moment")
		default:
			say(w, http.StatusCreated, got)
		}
	}))
	mux.Handle("/", today(func(w http.ResponseWriter, r *http.Request, d *day) { d.api.ServeHTTP(w, r) }))
	return server.CORS([]string{"*"}, mux)
}

func say(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func later(w http.ResponseWriter, code int, wait time.Duration, why string) {
	w.Header().Set("Retry-After", strconv.Itoa(int((wait+time.Second-1)/time.Second)))
	say(w, code, map[string]string{"error": why})
}

// asker is who sent a request, as far as handing out tokens goes: an IPv4
// address, or the 64 bits of an IPv6 one that a household shares.
func asker(r *http.Request, header string) string {
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	ip, err := netip.ParseAddr(r.Header.Get(header))
	if err != nil {
		if ip, err = netip.ParseAddr(host); err != nil {
			return host
		}
	}
	if ip = ip.Unmap(); ip.Is6() {
		return netip.PrefixFrom(ip.WithZone(""), 64).Masked().String()
	}
	return ip.String()
}

// ownStore reports whether an endpoint is a store next to the playground: on
// this machine, or a name without a dot, which only a network of containers has.
func ownStore(endpoint string) bool {
	if s3.Local(endpoint) {
		return true
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return false
	}
	host := u.Hostname()
	return host != "" && host[0] >= 'a' && host[0] <= 'z' && !strings.ContainsAny(host, ".:")
}
