package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path"
	"slices"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/metrics"
)

// Scope is a kind of request a token is good for.
type Scope string

const (
	ScopeProduce Scope = "produce"
	ScopeConsume Scope = "consume"
	ScopeAdmin   Scope = "admin"
	ScopeMetrics Scope = "metrics"
)

var Scopes = []Scope{ScopeProduce, ScopeConsume, ScopeAdmin, ScopeMetrics}

var (
	toProduce = []Scope{ScopeProduce}
	toConsume = []Scope{ScopeConsume}
	toChange  = []Scope{ScopeAdmin}
	toLook    = []Scope{ScopeProduce, ScopeConsume, ScopeAdmin}
	toScrape  = []Scope{ScopeMetrics}
)

// calls has the scopes each call takes, any one of them. One that is not here
// does not exist.
var calls = map[string][]Scope{
	pipberryv1connect.LogServiceProduceProcedure:           toProduce,
	pipberryv1connect.LogServiceFetchProcedure:             toConsume,
	pipberryv1connect.LogServiceCommitOffsetProcedure:      toConsume,
	pipberryv1connect.LogServiceFetchOffsetProcedure:       toConsume,
	pipberryv1connect.LogServiceCreateTopicProcedure:       toChange,
	pipberryv1connect.LogServiceAlterTopicProcedure:        toChange,
	pipberryv1connect.LogServiceTakeOverPartitionProcedure: toChange,
	pipberryv1connect.LogServiceHandOffPartitionProcedure:  toChange,
	pipberryv1connect.LogServiceDescribeTopicProcedure:     toLook,
	pipberryv1connect.LogServiceListTopicsProcedure:        toLook,
	pipberryv1connect.LogServiceDescribePartitionProcedure: toLook,
	pipberryv1connect.LogServiceDescribeAgentProcedure:     toLook,
	pipberryv1connect.LogServiceDescribeClusterProcedure:   toLook,
}

// Grant is whose a token is and what it is good for. The token itself is
// known by its hash alone.
type Grant struct {
	// Name is empty for a token that was written down as it is.
	Name   string
	Scopes []Scope
	Limits Limits
	hash   [sha256.Size]byte
}

const (
	tokenPrefix = "pipberry_"
	hashPrefix  = "sha256:"
)

// NewToken makes one that nobody can guess. Its limits are written as in a
// tokens file: topics=ada.* or write=1MiB/s,1GiB/day.
func NewToken(name string, scopes []Scope, limits ...string) (string, Grant, error) {
	raw := make([]byte, 32)
	_, _ = rand.Read(raw)
	token := tokenPrefix + base64.RawURLEncoding.EncodeToString(raw)
	g := Grant{Name: name, Scopes: scopes, hash: sha256.Sum256([]byte(token))}
	var err error
	if g.Limits, err = parseLimits(limits); err != nil {
		return "", g, err
	}
	return token, g, g.validate()
}

func (g Grant) validate() error {
	if err := format.ValidateID(g.Name); err != nil {
		return fmt.Errorf("name: %w", err)
	}
	if len(g.Scopes) == 0 {
		return fmt.Errorf("good for nothing, name some of %v", Scopes)
	}
	for _, s := range g.Scopes {
		if !slices.Contains(Scopes, s) {
			return fmt.Errorf("scope %q is none of %v", s, Scopes)
		}
	}
	if !g.Limits.none() && slices.Contains(g.Scopes, ScopeMetrics) {
		return errors.New("there are no limits for metrics, so a token that has some cannot be good for them")
	}
	return nil
}

func join(scopes []Scope) string {
	out := make([]string, len(scopes))
	for i, s := range scopes {
		out[i] = string(s)
	}
	return strings.Join(out, ",")
}

// String is the grant's line in a tokens file.
func (g Grant) String() string {
	return strings.Join(append([]string{g.Name, join(g.Scopes), fmt.Sprintf("%s%x", hashPrefix, g.hash)}, g.Limits.Fields()...), " ")
}

func bareGrant(token string) Grant { return Grant{Scopes: Scopes, hash: sha256.Sum256([]byte(token))} }

// ParseGrant reads a line of a tokens file. Its errors do not repeat what may be
// a token.
func ParseGrant(line string) (Grant, error) {
	f := strings.Fields(line)
	if len(f) == 1 && !strings.HasPrefix(line, hashPrefix) {
		return bareGrant(line), nil
	}
	if len(f) < 3 {
		return Grant{}, errors.New("neither a token nor a name, its scopes and a hash")
	}
	g := Grant{Name: f[0]}
	for s := range strings.SplitSeq(f[1], ",") {
		if s != "" {
			g.Scopes = append(g.Scopes, Scope(s))
		}
	}
	sum, err := hex.DecodeString(strings.TrimPrefix(f[2], hashPrefix))
	if err != nil || len(sum) != len(g.hash) || !strings.HasPrefix(f[2], hashPrefix) {
		return Grant{}, fmt.Errorf("%s has no %s and 64 hex digits, see pipberry token new", g.Name, hashPrefix)
	}
	copy(g.hash[:], sum)
	if g.Limits, err = parseLimits(f[3:]); err != nil {
		return Grant{}, fmt.Errorf("%s: %w", g.Name, err)
	}
	return g, g.validate()
}

// users are found by the hash of their token, so how long that takes tells
// nobody anything about one.
type users map[[sha256.Size]byte]*user

// Tokens are who may do what. Nil is everybody and everything, which suits
// local development only.
type Tokens struct{ users *reread[users] }

// ReadTokens takes tokens as they are, which are good for everything, and a
// file of grants, which is read again when it changes. Both may be empty.
func ReadTokens(file string, bare []string, log *slog.Logger) (*Tokens, error) {
	if file == "" && len(bare) == 0 {
		return nil, nil
	}
	var always []Grant
	for _, t := range bare {
		always = append(always, bareGrant(t))
	}
	if file == "" {
		return Accept(always...), nil
	}
	known := users{}
	r, err := newReread(log, func() (users, error) {
		more, err := readGrants(file)
		if err != nil {
			return nil, err
		}
		known = known.next(slices.Concat(always, more))
		return known, nil
	}, file)
	if err != nil {
		return nil, err
	}
	return &Tokens{r}, nil
}

// Accept lets in who has one of these tokens.
func Accept(grants ...Grant) *Tokens {
	r, _ := newReread(nil, func() (users, error) { return users{}.next(grants), nil })
	return &Tokens{r}
}

// Add lets in one more, until the file these came from changes.
func (t *Tokens) Add(g Grant) {
	t.users.mu.Lock()
	defer t.users.mu.Unlock()
	next := maps.Clone(*t.users.now.Load())
	next[g.hash] = &user{g, new(meter)}
	t.users.now.Store(&next)
}

// next has those of grants. What went through with a token stays counted.
func (c users) next(grants []Grant) users {
	out := make(users, len(grants))
	for _, g := range grants {
		m := new(meter)
		if before := c[g.hash]; before != nil {
			m = before.meter
		}
		out[g.hash] = &user{g, m}
	}
	return out
}

func readGrants(file string) ([]Grant, error) {
	raw, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	return parseGrants(file, raw)
}

func parseGrants(file string, raw []byte) ([]Grant, error) {
	var out []Grant
	names := map[string]bool{}
	lines := bufio.NewScanner(bytes.NewReader(raw))
	for n := 1; lines.Scan(); n++ {
		line := strings.TrimSpace(lines.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		g, err := ParseGrant(line)
		if err == nil && g.Name != "" && names[g.Name] {
			err = fmt.Errorf("%s is there twice", g.Name)
		}
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", file, n, err)
		}
		names[g.Name] = true
		out = append(out, g)
	}
	if err := lines.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s holds no tokens", file)
	}
	return out, nil
}

var errNeedsToken = errors.New("a valid bearer token is required")

// admit finds out who sends a request and whether they may. That is nobody if
// there are no tokens.
func (t *Tokens) admit(h http.Header, needs []Scope) (*user, *connect.Error) {
	if t == nil {
		return nil, nil
	}
	token, ok := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
	by := t.users.get()[sha256.Sum256([]byte(token))]
	switch {
	case !ok || by == nil:
		return nil, connect.NewError(connect.CodeUnauthenticated, errNeedsToken)
	case !slices.ContainsFunc(needs, func(s Scope) bool { return slices.Contains(by.Scopes, s) }):
		return by, connect.NewError(connect.CodePermissionDenied, fmt.Errorf("the token of %s is good for %s, and this takes %s", by.Name, join(by.Scopes), strings.ReplaceAll(join(needs), ",", " or ")))
	}
	return by, nil
}

// guard lets nobody make a call their token is not good for. It decides by the
// headers alone, before what is behind them is taken in.
func (a *Agent) guard(t *Tokens, next http.Handler) http.Handler {
	refuse := connect.NewErrorWriter()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		needs, exists := calls[r.URL.Path]
		if !exists {
			http.NotFound(w, r)
			return
		}
		by, no := t.admit(r.Header, needs)
		if no != nil {
			a.meters.refuse(no.Code())
		} else if by != nil {
			r = r.WithContext(context.WithValue(r.Context(), userKey{}, by))
			leave, err := a.enter(r.Context(), by, r.URL.Path)
			if err != nil {
				no = coded(err)
			} else {
				defer leave()
			}
		}
		if no != nil {
			no.Meta().Set(AgentHeader, a.ID())
			_ = refuse.Write(w, r, no)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// logChanges logs who changed what.
func (a *Agent) logChanges() connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			res, err := next(ctx, req)
			if call := req.Spec().Procedure; slices.Equal(calls[call], toChange) {
				by := ""
				if c := userOf(ctx); c != nil {
					by = c.Name
				}
				a.logChange(path.Base(call), by, req, res, err)
			}
			return res, err
		}
	}
}

// Scrape serves metrics to who has a token for them. refused, if not nil,
// hears of the others.
func (t *Tokens) Scrape(refused func(connect.Code), sources ...metrics.Source) http.Handler {
	h := metrics.Handler(sources...)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, no := t.admit(r.Header, toScrape)
		if no == nil {
			h.ServeHTTP(w, r)
			return
		}
		if refused != nil {
			refused(no.Code())
		}
		status := http.StatusUnauthorized
		if no.Code() == connect.CodePermissionDenied {
			status = http.StatusForbidden
		}
		http.Error(w, no.Message(), status)
	})
}

func (a *Agent) logChange(call, by string, req connect.AnyRequest, res connect.AnyResponse, err error) {
	attrs := []slog.Attr{slog.String("call", call)}
	if by != "" {
		attrs = append(attrs, slog.String("by", by))
	}
	code := "ok"
	if err != nil {
		code = coded(err).Code().String()
	} else if r, is := res.Any().(interface{ GetResult() pipberryv1.Result }); is {
		code = strings.ToLower(strings.TrimPrefix(r.GetResult().String(), "RESULT_"))
	}
	attrs = append(attrs, slog.String("code", code))
	if m, ok := req.Any().(proto.Message); ok {
		what, _ := protojson.Marshal(m)
		attrs = append(attrs, slog.String("request", string(what)))
	}
	a.log.LogAttrs(context.Background(), slog.LevelInfo, "admin call", attrs...)
}
