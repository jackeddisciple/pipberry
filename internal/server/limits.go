package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/api/gen/pipberry/v1/pipberryv1connect"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// Limits are how far a token reaches and how much may go through with it, on
// each agent. Without any it is good for every topic and as much as there is.
type Limits struct {
	// Topics are names, or beginnings of names that end in *.
	Topics []string
	// Open is how many calls there may be at the same time.
	Open int
	// Calls counts requests, and Write and Read the bytes of records.
	Calls, Write, Read Allowance
}

// Allowance is how much may go through in a second and in a day, which begins
// at midnight UTC. Zero is as much as there is.
type Allowance struct{ Second, Day int64 }

const secondsOfDay = 24 * 60 * 60

// unit is how amounts of something are written.
type unit struct {
	like  string
	text  func(int64) string
	parse func(string) (int64, error)
}

var (
	ofCalls = unit{
		"100",
		func(n int64) string { return strconv.FormatInt(n, 10) },
		func(s string) (int64, error) { return strconv.ParseInt(s, 10, 64) },
	}
	ofBytes = unit{
		"1MiB",
		func(n int64) string { return config.Size(n).String() },
		func(s string) (n int64, err error) {
			err = (*config.Size)(&n).UnmarshalText([]byte(s))
			return n, err
		},
	}
)

func (u unit) allowance(s string) (Allowance, error) {
	var a Allowance
	for part := range strings.SplitSeq(s, ",") {
		amount, per, _ := strings.Cut(part, "/")
		into := map[string]*int64{"s": &a.Second, "day": &a.Day}[per]
		n, err := u.parse(amount)
		if into == nil || *into != 0 || err != nil || n <= 0 {
			return a, fmt.Errorf("%q is not an amount such as %s/s or %[2]s/day, or both with a comma", s, u.like)
		}
		*into = n
	}
	return a, nil
}

func (u unit) String(a Allowance) string {
	var out []string
	if a.Second > 0 {
		out = append(out, u.text(a.Second)+"/s")
	}
	if a.Day > 0 {
		out = append(out, u.text(a.Day)+"/day")
	}
	return strings.Join(out, ",")
}

// parseLimits reads fields such as topics=ada.* or write=1MiB/s,1GiB/day.
func parseLimits(fields []string) (Limits, error) {
	var l Limits
	seen := map[string]bool{}
	for _, f := range fields {
		what, value, _ := strings.Cut(f, "=")
		if seen[what] {
			return l, fmt.Errorf("%s is there twice", what)
		}
		seen[what] = true
		var err error
		switch what {
		case "topics":
			l.Topics = strings.Split(value, ",")
			err = l.validate()
		case "open":
			if l.Open, err = strconv.Atoi(value); err != nil || l.Open <= 0 {
				err = fmt.Errorf("%q is not a number of calls such as 16", value)
			}
		case "calls":
			l.Calls, err = ofCalls.allowance(value)
		case "write":
			l.Write, err = ofBytes.allowance(value)
		case "read":
			l.Read, err = ofBytes.allowance(value)
		default:
			err = errors.New("no such limit, there are topics, open, calls, write and read")
		}
		if err != nil {
			return l, fmt.Errorf("%s: %w", what, err)
		}
	}
	return l, nil
}

func (l Limits) validate() error {
	for _, t := range l.Topics {
		name, open := strings.CutSuffix(t, "*")
		if err := format.ValidateID(name); err != nil && (!open || name == "" || format.ValidateID(name+"x") != nil) {
			return fmt.Errorf("%q is neither a topic nor the beginning of one and a *", t)
		}
	}
	return nil
}

// Fields are the limits as they stand in a tokens file.
func (l Limits) Fields() []string {
	var out []string
	open := ""
	if l.Open > 0 {
		open = strconv.Itoa(l.Open)
	}
	for _, f := range [][2]string{{"topics", strings.Join(l.Topics, ",")}, {"open", open}, {"calls", ofCalls.String(l.Calls)}, {"write", ofBytes.String(l.Write)}, {"read", ofBytes.String(l.Read)}} {
		if f[1] != "" {
			out = append(out, f[0]+"="+f[1])
		}
	}
	return out
}

func (l Limits) none() bool {
	return len(l.Topics) == 0 && l.Open == 0 && l.Calls == Allowance{} && l.Write == Allowance{} && l.Read == Allowance{}
}

func (l Limits) reaches(topic string) bool {
	return len(l.Topics) == 0 || slices.ContainsFunc(l.Topics, func(t string) bool {
		start, open := strings.CutSuffix(t, "*")
		return topic == t || open && strings.HasPrefix(topic, start)
	})
}

// patience is how long a call waits for its turn. One that would have to wait
// longer is sent away.
const patience = time.Second

// usage is how much of an allowance went through.
type usage struct {
	// until is when that is made up for, at so much a second.
	until time.Time
	day   int64
	used  int64
}

// room is how long to wait for the turn of a call that takes n, or when to come
// back if that is too long or the day has no n left.
func (u *usage) room(a Allowance, n int64, now time.Time) (hold, later time.Duration) {
	if day := now.Unix() / secondsOfDay; u.day != day {
		u.day, u.used = day, 0
	}
	if a.Day > 0 && u.used+n > a.Day {
		later = time.Unix((u.day+1)*secondsOfDay, 0).Sub(now)
	}
	if a.Second > 0 {
		hold = max(u.until.Sub(now), 0)
		later = max(later, hold-patience)
	}
	return hold, later
}

// take has a call that takes n through, unless it has to come back later. What
// goes through is made up for before the next: a second's worth has a second
// for that which is over already.
func (u *usage) take(a Allowance, n int64, now time.Time) (hold, later time.Duration) {
	if hold, later = u.room(a, n, now); later > 0 {
		return 0, later
	}
	u.used += n
	if a.Second > 0 {
		if start := now.Add(-time.Second); u.until.Before(start) {
			u.until = start
		}
		u.until = u.until.Add(time.Duration(float64(n) * float64(time.Second) / float64(a.Second)))
	}
	return hold, 0
}

// meter is what went through with a token on this agent.
type meter struct {
	mu                 sync.Mutex
	open               int
	calls, write, read usage
	// told is when the log last said that it was too much.
	told time.Time
}

// kind is one of the things that are counted.
type kind struct {
	name, verb string
	unit       unit
	of         func(*user) (Allowance, *usage)
}

var (
	calling = kind{"calls", "make calls at", ofCalls, func(c *user) (Allowance, *usage) { return c.Limits.Calls, &c.meter.calls }}
	writing = kind{"write", "write", ofBytes, func(c *user) (Allowance, *usage) { return c.Limits.Write, &c.meter.write }}
	reading = kind{"read", "read", ofBytes, func(c *user) (Allowance, *usage) { return c.Limits.Read, &c.meter.read }}
)

// user is who sent a request.
type user struct {
	Grant
	meter *meter
}

type userKey struct{}

// userOf is nil where nobody needs a token.
func userOf(ctx context.Context) *user {
	c, _ := ctx.Value(userKey{}).(*user)
	return c
}

// ask looks for room for n more of something, which is used up if take is set.
// It says how long to wait for it, or fails if that is too long.
func (c *user) ask(k kind, n int64, take bool, now time.Time) (hold time.Duration, _ *overLimit) {
	c.meter.mu.Lock()
	defer c.meter.mu.Unlock()
	a, u := k.of(c)
	look := u.room
	if take {
		look = u.take
	}
	hold, later := look(a, n, now)
	if later == 0 {
		return hold, nil
	}
	which, left := Allowance{Second: a.Second}, ""
	if a.Day > 0 && u.used+n > a.Day {
		which, left = Allowance{Day: a.Day}, fmt.Sprintf(" and has %s left", k.unit.text(a.Day-u.used))
		if u.used < a.Day {
			left += fmt.Sprintf(" where this takes %s", k.unit.text(n))
		}
	}
	amount := k.unit.String(which)
	return 0, &overLimit{limit: k.name + "=" + amount, may: k.verb + " " + amount + left, later: later}
}

// overLimit is what a token may do that a call would go over, and when that is
// no longer so.
type overLimit struct {
	limit, may string
	later      time.Duration
}

// retryAfter has the seconds until a call may be repeated.
const retryAfter = "Retry-After"

func (a *Agent) sendAway(c *user, over *overLimit) error {
	a.meters.refuse(connect.CodeResourceExhausted)
	if c.meter.loud(time.Now()) {
		a.log.Warn("a token is over its limit", "token", c.Name, "limit", over.limit)
	}
	seconds := (over.later + time.Second - 1) / time.Second
	no := connect.NewError(connect.CodeResourceExhausted, fmt.Errorf("%s may %s, come back in %v", c.Name, over.may, seconds*time.Second))
	no.Meta().Set(retryAfter, strconv.Itoa(int(seconds)))
	return no
}

// loud is whether the log should say so again.
func (m *meter) loud(now time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if now.Sub(m.told) < time.Minute {
		return false
	}
	m.told = now
	return true
}

// spend waits for the user's turn to use n of something, or says why it has to
// come back later.
func (a *Agent) spend(ctx context.Context, c *user, k kind, n int64) error {
	hold, over := c.ask(k, n, true, time.Now())
	if over != nil {
		return a.sendAway(c, over)
	}
	if hold == 0 {
		return nil
	}
	turn := time.NewTimer(hold)
	defer turn.Stop()
	select {
	case <-turn.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// enter is what a call has to get past before anything behind its headers is
// taken in. leave has to be called when it is over.
func (a *Agent) enter(ctx context.Context, c *user, call string) (leave func(), _ error) {
	m, most := c.meter, c.Limits.Open
	k, counted := map[string]kind{pipberryv1connect.LogServiceProduceProcedure: writing, pipberryv1connect.LogServiceFetchProcedure: reading}[call]
	if counted {
		if _, over := c.ask(k, 1, false, time.Now()); over != nil {
			return nil, a.sendAway(c, over)
		}
	}
	m.mu.Lock()
	full := most > 0 && m.open >= most
	if !full {
		m.open++
	}
	m.mu.Unlock()
	if full {
		return nil, a.sendAway(c, &overLimit{limit: fmt.Sprintf("open=%d", most), may: fmt.Sprintf("make calls %d at a time", most), later: time.Second})
	}
	leave = func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.open--
	}
	if err := a.spend(ctx, c, calling, 1); err != nil {
		leave()
		return nil, err
	}
	return leave, nil
}

// keepWithin holds a call to the topics of its token, and to the bytes it is
// good for.
func (a *Agent) keepWithin() connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			c := userOf(ctx)
			if c == nil || c.Limits.none() {
				return next(ctx, req)
			}
			if err := c.reaches(req.Any()); err != nil {
				a.meters.refuse(connect.CodePermissionDenied)
				return nil, err
			}
			switch m := req.Any().(type) {
			case *pipberryv1.ProduceRequest:
				if err := a.spend(ctx, c, writing, produced(m.Records)); err != nil {
					return nil, err
				}
			case *pipberryv1.FetchRequest:
				if most := c.Limits.Read.Second; most > 0 {
					m.MaxBytes = uint32(min(int64(cmp.Or(m.MaxBytes, reader.DefaultMaxFetchBytes)), most))
				}
			}
			res, err := next(ctx, req)
			if err != nil {
				return nil, err
			}
			switch m := res.Any().(type) {
			case *pipberryv1.FetchResponse:
				if err := a.spend(ctx, c, reading, fetched(m.Records)); err != nil {
					return nil, err
				}
			case *pipberryv1.ListTopicsResponse:
				m.Topics = slices.DeleteFunc(m.Topics, func(t *pipberryv1.TopicConfig) bool { return !c.Limits.reaches(t.Name) })
			case *pipberryv1.DescribeClusterResponse:
				for _, agent := range m.Agents {
					agent.OwnedGroups = slices.DeleteFunc(agent.OwnedGroups, func(g *pipberryv1.OwnedGroup) bool {
						topic, _, err := format.ParseGroupID(g.CommitGroup)
						return err != nil || !c.Limits.reaches(topic)
					})
				}
			}
			return res, nil
		}
	}
}

// reaches lets a request through if it is about a topic of the token, or about
// none and its answer is seen to.
func (c *user) reaches(request any) error {
	var topic string
	switch m := request.(type) {
	case interface{ GetTopic() string }:
		topic = m.GetTopic()
	case interface{ GetName() string }:
		topic = m.GetName()
	case *pipberryv1.ListTopicsRequest, *pipberryv1.DescribeAgentRequest, *pipberryv1.DescribeClusterRequest:
		return nil
	}
	if c.Limits.reaches(topic) {
		return nil
	}
	return connect.NewError(connect.CodePermissionDenied, fmt.Errorf("the token of %s is good for the topics %s, and this is about %q", c.Name, strings.Join(c.Limits.Topics, ","), topic))
}

func produced(records []*pipberryv1.Record) (n int64) {
	for _, r := range records {
		n += size(r.Key, r.Value, r.Headers)
	}
	return n
}

func fetched(records []*pipberryv1.FetchedRecord) (n int64) {
	for _, r := range records {
		n += size(r.Key, r.Value, r.Headers)
	}
	return n
}

// size measures a record as the engine does.
func size(key, value []byte, headers []*pipberryv1.Header) int64 {
	return int64(writer.RecordSize(&format.Record{Key: key, Value: value, Headers: headersIn(headers)}))
}
