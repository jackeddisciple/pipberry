package writer

import (
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// Outcome is how a try to fill a slot went.
type Outcome string

const (
	// Committed: the store said so.
	Committed Outcome = "committed"
	// ReadBackOurs: that answer never came, but the slot holds the record.
	ReadBackOurs Outcome = "readback_ours"
	// Fenced: the slot went to another agent.
	Fenced Outcome = "fenced"
	// Impossible: the slot holds what the protocol cannot produce.
	Impossible Outcome = "impossible"
	// Uncertain: nobody knows yet, and the clients were told so. If the chain
	// decides it after all, the attempt has a second outcome.
	Uncertain Outcome = "uncertain"
	// Refused: the store turned it down before any of it could land.
	Refused Outcome = "refused"
)

// Outcomes lists them all.
func Outcomes() []Outcome {
	return []Outcome{Committed, ReadBackOurs, Fenced, Impossible, Uncertain, Refused}
}

// Attempt is one try to fill a slot. The host is told of each, and so are the
// clients whose batches it was for.
type Attempt struct {
	CG         string
	Kind       format.Kind
	Gen, Epoch uint64
	// ID is in the record as writer.attempt.
	ID string
	// Segment holds the batches unless they are inline.
	Segment string
	// Reason is why an epoch change was tried.
	Reason  format.ChangeReason
	Outcome Outcome
	// Creates is how often the record was sent.
	Creates  int
	Requests int
	// When each stage was over, by the writer's env.Now: the batch was sealed,
	// its blocks were stored, the record was sent, the slot was read back if it
	// had to be, and the outcome was known. A record without a batch has no
	// Sealed and no Stored.
	Sealed, Stored, Sent, ReadBack, Decided time.Duration
}

// timed notes when f first went to the store and when it was first read back.
func (f *flush) timed(kind opKind, now time.Duration) {
	switch kind {
	case opCommitPut:
		if f.creates++; f.creates == 1 {
			f.sentAt = now
		}
	case opCommitRead, opConflictRead, opBudgetRead, opMilestone:
		if f.readAt == 0 {
			f.readAt = now
		}
	default:
	}
}

// settle tells how f went. A record that was never sent was no attempt.
func (w *Writer) settle(f *flush, how Outcome) {
	if f.creates == 0 || f.outcome == how {
		return
	}
	f.outcome = how
	at := Attempt{
		CG: w.cfg.CG, Kind: f.kind, Gen: f.gen, Epoch: f.commit.Epoch, ID: f.commit.Writer.Attempt, Segment: f.seg.Key,
		Outcome: how, Creates: f.creates, Requests: len(f.reqs),
		Sealed: f.sealedAt, Stored: f.storedAt, Sent: f.sentAt, ReadBack: f.readAt, Decided: w.env.Now(),
	}
	if f.commit.Change != nil {
		at.Reason = f.commit.Change.Reason
	}
	for _, a := range f.reqs {
		a.attempt = &at
	}
	w.emit(core.Tell{Body: at})
}

// failedAs is the outcome of an attempt the writer halts over.
func failedAs(code core.Code, alert core.AlertCode) Outcome {
	switch {
	case alert == core.AlertImpossible || alert == core.AlertCorruptChain || alert == core.AlertReadAfterWrite:
		return Impossible
	case code == core.UnknownResult:
		return Uncertain
	default:
		return Refused
	}
}

// Standing is where a writer is at. The host is told whenever that changes.
type Standing struct {
	CG, Phase, Reason string
	Epoch, Head       uint64
}

func (w *Writer) tellStanding() {
	s := Standing{CG: w.cfg.CG, Phase: w.phase.String(), Reason: w.why, Epoch: w.st.Epoch(), Head: w.st.Head()}
	if s != w.stood {
		w.stood = s
		w.emit(core.Tell{Body: s})
	}
}
