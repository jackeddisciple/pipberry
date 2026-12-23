package store

import (
	"context"
	"errors"
	"testing"
)

type recorder struct {
	calls []string
}

func (r *recorder) Put(_ context.Context, req PutRequest) Result {
	r.calls = append(r.calls, "put "+req.Key)
	return Result{Outcome: OK}
}

func (r *recorder) Get(_ context.Context, req GetRequest) Result {
	r.calls = append(r.calls, "get "+req.Key)
	return Result{Outcome: OK}
}

func (r *recorder) Head(_ context.Context, key string) Result {
	r.calls = append(r.calls, "head "+key)
	return Result{Outcome: OK}
}

func (r *recorder) List(_ context.Context, req ListRequest) Result {
	r.calls = append(r.calls, "list "+req.Prefix)
	return Result{Outcome: OK}
}

func (r *recorder) Delete(_ context.Context, key string) Result {
	r.calls = append(r.calls, "delete "+key)
	return Result{Outcome: OK}
}

func TestMutableKeys(t *testing.T) {
	mutable := []string{"cg/orders.g0/hint.json", "agents/agent-a.json"}
	immutable := []string{
		"cluster.json", "cg/orders.g0/log/00000000000000000001.json", "cg/orders.g0/ckpt/99999999999999999998.json",
		"topics/orders/rev-0000000001.json", "groups/billing/orders/0/log/00000000000000000001.json",
		"seg/2026/12/12/09/agent-a-1-01KC5BA700ZW00000000000000.seg", "cg//hint.json", "cg/hint.json",
		"cg/orders.g0/x/hint.json", "agentsx/a.json", "anything/else",
	}
	for _, k := range mutable {
		if !Mutable(k) {
			t.Errorf("%q should be mutable", k)
		}
	}
	for _, k := range immutable {
		if Mutable(k) {
			t.Errorf("%q should be immutable", k)
		}
	}
}

func TestGuardRefusesOverwritesAndDeletesOfImmutableKeys(t *testing.T) {
	ctx := context.Background()
	log := "cg/orders.g0/log/00000000000000000007.json"
	seg := "seg/2026/12/12/09/agent-a-1-01KC5BA700ZW00000000000000.seg"
	hint := "cg/orders.g0/hint.json"
	cases := []struct {
		name   string
		role   Role
		call   func(Store) Result
		passes bool
	}{
		{"create log", RoleAgent, func(s Store) Result { return s.Put(ctx, PutRequest{Key: log}) }, true},
		{"overwrite log", RoleAgent, func(s Store) Result { return s.Put(ctx, PutRequest{Key: log, Cond: Unconditional()}) }, false},
		{"cas log", RoleAgent, func(s Store) Result { return s.Put(ctx, PutRequest{Key: log, Cond: IfMatch(`"e"`)}) }, false},
		{"collector create log", RoleCollector, func(s Store) Result { return s.Put(ctx, PutRequest{Key: log}) }, false},
		{"collector writes hint", RoleCollector, func(s Store) Result { return s.Put(ctx, PutRequest{Key: hint, Cond: Unconditional()}) }, false},
		{"collector overwrite log", RoleCollector, func(s Store) Result { return s.Put(ctx, PutRequest{Key: log, Cond: Unconditional()}) }, false},
		{"overwrite segment", RoleAgent, func(s Store) Result { return s.Put(ctx, PutRequest{Key: seg, Cond: Unconditional()}) }, false},
		{"cas hint", RoleAgent, func(s Store) Result { return s.Put(ctx, PutRequest{Key: hint, Cond: IfMatch(`"e"`)}) }, true},
		{"overwrite hint", RoleAgent, func(s Store) Result { return s.Put(ctx, PutRequest{Key: hint, Cond: Unconditional()}) }, true},
		{"agent deletes log", RoleAgent, func(s Store) Result { return s.Delete(ctx, log) }, false},
		{"agent deletes segment", RoleAgent, func(s Store) Result { return s.Delete(ctx, seg) }, false},
		{"agent deletes heartbeat", RoleAgent, func(s Store) Result { return s.Delete(ctx, "agents/a.json") }, true},
		{"collector deletes segment", RoleCollector, func(s Store) Result { return s.Delete(ctx, seg) }, true},
		{"collector prunes log", RoleCollector, func(s Store) Result { return s.Delete(ctx, log) }, true},
		{"collector prunes checkpoint", RoleCollector, func(s Store) Result { return s.Delete(ctx, "cg/orders.g0/ckpt/99999999999999999992.json") }, true},
		{"collector deletes topic", RoleCollector, func(s Store) Result { return s.Delete(ctx, "topics/orders/rev-0000000001.json") }, false},
		{"collector deletes offsets", RoleCollector, func(s Store) Result { return s.Delete(ctx, "groups/g/orders/0/00000000000000000001.json") }, false},
		{"collector deletes cluster", RoleCollector, func(s Store) Result { return s.Delete(ctx, "cluster.json") }, false},
		{"collector deletes hint", RoleCollector, func(s Store) Result { return s.Delete(ctx, hint) }, false},
		{"reads pass", RoleAgent, func(s Store) Result {
			s.Get(ctx, GetRequest{Key: log})
			s.Head(ctx, log)
			return s.List(ctx, ListRequest{Prefix: "cg/"})
		}, true},
	}
	for _, c := range cases {
		inner := &recorder{}
		r := c.call(Protect(inner, c.role))
		if c.passes {
			if r.Outcome != OK || len(inner.calls) == 0 {
				t.Errorf("%s: refused (%v), calls %v", c.name, r, inner.calls)
			}
			continue
		}
		if r.Outcome != Fatal || r.Code != "GuardRefused" || !errors.Is(r.Err, ErrRefused) {
			t.Errorf("%s: result %v", c.name, r)
		}
		if len(inner.calls) != 0 {
			t.Errorf("%s: refused request reached the store: %v", c.name, inner.calls)
		}
	}
}
