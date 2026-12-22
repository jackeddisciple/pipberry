// Package ownership decides, from a group's recovered chain alone, whether an
// agent may serve it, must take it over first, or must leave it to another
// agent, and builds the epoch change and seal records that move it.
package ownership

import (
	"fmt"

	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/format"
)

type Action uint8

const (
	_ Action = iota
	// Serve: this incarnation's own genesis or epoch change is in effect.
	Serve
	// TakeOver: write an epoch change at head+1 before serving.
	TakeOver
	// Defer: another agent owns the group, or was named to take it next.
	Defer
)

func (a Action) String() string {
	switch a {
	case Serve:
		return "serve"
	case TakeOver:
		return "take_over"
	case Defer:
		return "defer"
	default:
		return "invalid"
	}
}

// Holding is what a writer tells its host about its group whenever it
// changes. It is as old as the writer's last look at the chain.
type Holding struct {
	CG, Owner string
	Epoch     uint64
	// Serving: this writer's own epoch is in effect and not sealed.
	Serving   bool
	Sealed    bool
	Successor string
}

type Decision struct {
	Action Action
	// Reason goes into the epoch change when Action is TakeOver.
	Reason format.ChangeReason
	// Hint is who to send clients to when Action is Defer; empty when the
	// chain names nobody.
	Hint string
	Why  string
}

// Decide applies the ownership rules to st for agent. own is the epoch of
// the genesis or epoch change this incarnation created, zero if none: only
// that makes an agent the owner, never a record an earlier incarnation left.
// claim asks to take the group even from an owner that may be alive.
func Decide(st *chain.State, agent string, own uint64, claim bool) Decision {
	mine := st.Owner() == agent && st.Epoch() == own
	switch {
	case mine && !st.Sealed():
		return Decision{Action: Serve}
	case st.Sealed() && claim:
		return Decision{Action: TakeOver, Reason: format.ReasonHandoff, Why: "claimed a sealed group"}
	case st.Sealed() && mine:
		return Decision{Action: Defer, Hint: st.Successor(), Why: "this agent sealed the group"}
	case st.Sealed() && (st.Successor() == "" || st.Successor() == agent):
		return Decision{Action: TakeOver, Reason: format.ReasonHandoff, Why: fmt.Sprintf("%s sealed the group at epoch %d", st.Owner(), st.Epoch())}
	case st.Sealed():
		return Decision{Action: Defer, Hint: st.Successor(), Why: fmt.Sprintf("sealed for %s", st.Successor())}
	case st.Owner() == agent:
		return Decision{Action: TakeOver, Reason: format.ReasonTakeover, Why: fmt.Sprintf("epoch %d is an earlier incarnation's", st.Epoch())}
	case claim:
		return Decision{Action: TakeOver, Reason: format.ReasonTakeover, Why: fmt.Sprintf("claimed from %s", st.Owner())}
	default:
		return Decision{Action: Defer, Hint: st.Owner(), Why: "owner is " + st.Owner()}
	}
}

// EpochChange is the record that makes agent the owner at the next epoch,
// created at head+1.
func EpochChange(st *chain.State, agent string, reason format.ChangeReason, attempt string, createdMs int64) *format.Commit {
	c := next(st, format.KindEpochChange, agent, attempt, createdMs)
	c.Epoch = st.Epoch() + 1
	c.Change = &format.EpochChange{From: st.Epoch(), Owner: agent, Reason: reason}
	return c
}

// Seal is the record with which the owner stops at its epoch, naming a
// successor when it has one.
func Seal(st *chain.State, agent, successor, attempt string, createdMs int64) *format.Commit {
	c := next(st, format.KindSeal, agent, attempt, createdMs)
	c.Seal = &format.Seal{Successor: successor}
	return c
}

func next(st *chain.State, kind format.Kind, agent, attempt string, createdMs int64) *format.Commit {
	return &format.Commit{
		Format: format.CommitFormat, Cluster: st.Cluster(), CG: st.CG(), Gen: st.Head() + 1, Kind: kind, Epoch: st.Epoch(),
		Writer:    format.Writer{Agent: agent, Attempt: attempt},
		Prev:      &format.PrevLink{Gen: st.Head(), SHA256: st.HeadHash()},
		CreatedMs: createdMs,
	}
}

// OwnerOf is the agent a record puts or keeps in effect: the one a genesis
// or epoch change names, otherwise its writer, which must be the owner.
func OwnerOf(c *format.Commit) string {
	switch {
	case c.Genesis != nil:
		return c.Genesis.Owner
	case c.Change != nil:
		return c.Change.Owner
	default:
		return c.Writer.Agent
	}
}
