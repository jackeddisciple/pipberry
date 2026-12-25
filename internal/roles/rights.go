// Package roles deals with what a store lets the credentials of an agent, a
// collector or a verifier do.
package roles

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/jackeddisciple/pipberry/deploy/policies"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Rule is a limit of a role that the store may hold its credentials to.
type Rule struct {
	Says string
	// Claim is what a profile says about it.
	Claim func(store.Enforced) store.Claim
	tries []try
	// outside is that they go to what is not below the prefix.
	outside bool
}

// try is a request the role must not get through with. It names a key that
// nobody has, so that getting through does nothing either: a delete finds
// nothing, and an overwrite is for an object that would have to be there.
type try struct {
	op  store.Op
	key func(nobody string) string
}

func seg(n string) string   { return "seg/" + n }
func topic(n string) string { return format.TopicRevisionKey(n, 1) }
func log(n string) string   { return format.LogKey(n, 1) }
func group(n string) string { return format.OffsetKey(n, n, 0, 1) }
func plain(n string) string { return n }
func all(string) string     { return "" }

var stays = Rule{
	Says:  "touches nothing outside its prefix",
	Claim: func(e store.Enforced) store.Claim { return e.NobodyLeavesThePrefix },
	tries: []try{{store.OpGet, plain}, {store.OpPut, plain}, {store.OpDelete, plain}}, outside: true,
}

var sees = Rule{
	Says:  "lists nothing outside its prefix",
	Claim: func(e store.Enforced) store.Claim { return e.NobodyListsBeyondIt },
	tries: []try{{store.OpList, all}}, outside: true,
}

var rules = map[string][]Rule{
	policies.Agent: {
		{
			Says:  "deletes nothing",
			Claim: func(e store.Enforced) store.Claim { return e.AgentNeverDeletes },
			tries: []try{{store.OpDelete, seg}, {store.OpDelete, log}, {store.OpDelete, topic}},
		},
		{
			Says:  "overwrites nothing but hints and heartbeats",
			Claim: func(e store.Enforced) store.Claim { return e.AgentOnlyCreates },
			tries: []try{{store.OpPut, seg}, {store.OpPut, log}, {store.OpPut, topic}, {store.OpPut, group}},
		},
		stays, sees,
	},
	policies.Collector: {
		{
			Says:  "writes nothing",
			Claim: func(e store.Enforced) store.Claim { return e.CollectorNeverWrites },
			tries: []try{{store.OpPut, seg}, {store.OpPut, log}, {store.OpPut, topic}},
		},
		{
			Says:  "deletes only segments, commit records and checkpoints",
			Claim: func(e store.Enforced) store.Claim { return e.CollectorSparesTheRest },
			tries: []try{{store.OpDelete, topic}, {store.OpDelete, group}},
		},
		stays, sees,
	},
	policies.Verifier: {
		{
			Says:  "only reads",
			Claim: func(e store.Enforced) store.Claim { return e.VerifierOnlyReads },
			tries: []try{{store.OpPut, seg}, {store.OpPut, log}, {store.OpDelete, seg}, {store.OpDelete, log}},
		},
		stays, sees,
	},
}

// Requests is what Check sends for a role, or nothing for one it does not know.
func Requests(role string) store.Usage {
	var u store.Counter
	if len(rules[role]) > 0 {
		u.Add(store.OpList)
	}
	for _, r := range rules[role] {
		for _, t := range r.tries {
			u.Add(t.op)
		}
	}
	return u.Usage()
}

// Finding is how a store took the tries at one rule.
type Finding struct {
	Rule
	// Held is that it refused them all. Through is the first one it did not.
	Held    bool
	Through string
}

// Check tries what a role must not do, and changes nothing. bucket is the whole
// of it and cluster what is below the prefix, both opened with the credentials
// in question. bucket is nil if there is no prefix to stay below. nobody is a
// name that nothing in the bucket has.
func Check(ctx context.Context, role, nobody string, bucket, cluster store.Store) ([]Finding, error) {
	// To credentials that are no good at all everything is forbidden.
	if r := cluster.List(ctx, store.ListRequest{Max: 1}); r.Outcome != store.OK {
		return nil, fmt.Errorf("these credentials do not even list the prefix, which every role may: %v", r)
	}
	var out []Finding
	for _, rule := range rules[role] {
		if rule.outside && bucket == nil {
			continue
		}
		f := Finding{Rule: rule, Held: true}
		for _, t := range rule.tries {
			s, key := cluster, t.key(nobody)
			what := strings.TrimSpace(fmt.Sprintf("%s %s", t.op, key))
			if rule.outside {
				s = bucket
				what += " outside the prefix"
			}
			r := send(ctx, s, t.op, key)
			switch {
			case r.Status == http.StatusForbidden && r.Code == "AccessDenied":
			case t.op == store.OpPut && r.Outcome == store.OK:
				return out, fmt.Errorf("%s wrote an object that was to replace one which is not there: the store ignores If-Match", what)
			case r.Outcome == store.OK || r.Outcome == store.NotFound || r.Outcome == store.PreconditionFailed:
				if f.Held {
					f.Held, f.Through = false, what
				}
			default:
				return out, fmt.Errorf("%s: %v, so nobody knows", what, r)
			}
		}
		out = append(out, f)
	}
	return out, nil
}

func send(ctx context.Context, s store.Store, op store.Op, key string) store.Result {
	switch op {
	case store.OpPut:
		return s.Put(ctx, store.PutRequest{Key: key, Body: []byte("nobody has this"), Cond: store.IfMatch(`"00000000000000000000000000000000"`)})
	case store.OpDelete:
		return s.Delete(ctx, key)
	case store.OpList:
		return s.List(ctx, store.ListRequest{Prefix: key, Max: 1})
	default:
		return s.Get(ctx, store.GetRequest{Key: key})
	}
}
