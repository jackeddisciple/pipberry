package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrRefused marks a request the guard stopped before it reached the store.
var ErrRefused = errors.New("store: guard refused")

// Role decides what a guarded store may change.
type Role uint8

const (
	// RoleAgent creates immutable keys and overwrites only hints and heartbeats.
	RoleAgent Role = iota
	// RoleCollector reads, and deletes segments, commit records and
	// checkpoints. It creates nothing.
	RoleCollector
)

// Mutable reports whether a key may ever be overwritten. Everything else is
// written once with IfAbsent: commit records, checkpoints, topic revisions,
// consumer offsets, segments and the cluster record.
func Mutable(key string) bool {
	if strings.HasPrefix(key, "agents/") {
		return true
	}
	rest, ok := strings.CutPrefix(key, "cg/")
	if !ok {
		return false
	}
	cg, file, ok := strings.Cut(rest, "/")
	return ok && cg != "" && file == "hint.json"
}

// Collectable reports whether a key may ever be deleted by the collector.
// Topics, consumer offsets and the cluster record stay.
func Collectable(key string) bool {
	if strings.HasPrefix(key, "seg/") {
		return true
	}
	rest, ok := strings.CutPrefix(key, "cg/")
	if !ok {
		return false
	}
	_, file, _ := strings.Cut(rest, "/")
	return strings.HasPrefix(file, "log/") || strings.HasPrefix(file, "ckpt/")
}

// Protect wraps s so that immutable keys can only be created, by agents, and
// deleted only by the collector. Refusals are Fatal and never sent or billed.
func Protect(s Store, role Role) Store { return &guarded{Store: s, role: role} }

type guarded struct {
	Store
	role Role
}

func (g *guarded) Put(ctx context.Context, req PutRequest) Result {
	if g.role == RoleCollector {
		return refused("the collector role writes nothing, not %q", req.Key)
	}
	if !req.Cond.IsIfAbsent() && !Mutable(req.Key) {
		return refused("%s put to immutable key %q", req.Cond, req.Key)
	}
	return g.Store.Put(ctx, req)
}

func (g *guarded) Delete(ctx context.Context, key string) Result {
	switch {
	case g.role == RoleCollector && !Collectable(key):
		return refused("%q is never deleted", key)
	case g.role != RoleCollector && !Mutable(key):
		return refused("delete of immutable key %q needs the collector role", key)
	}
	return g.Store.Delete(ctx, key)
}

func refused(format string, args ...any) Result {
	return Result{Outcome: Fatal, Code: "GuardRefused", Err: fmt.Errorf("%w: "+format, append([]any{ErrRefused}, args...)...)}
}
