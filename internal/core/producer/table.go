package producer

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"

	"github.com/jackeddisciple/pipberry/internal/format"
)

const (
	DefaultWindow   = 5
	DefaultExpiryMs = 7 * 24 * 60 * 60 * 1000
)

type Config struct {
	// Window is how many committed batches per key keep their offsets for
	// DUPLICATE answers.
	Window int
	// ExpiryMs drops a key after this much commit time without a write.
	// Commit timestamps are informational, so expiry only bounds memory.
	ExpiryMs int64
}

func (c Config) WithDefaults() Config {
	if c.Window <= 0 {
		c.Window = DefaultWindow
	}
	if c.ExpiryMs <= 0 {
		c.ExpiryMs = DefaultExpiryMs
	}
	return c
}

type Key struct {
	Part format.PartitionRef
	ID   format.UUID
}

func ComparePartitions(a, b format.PartitionRef) int {
	return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
}

func CompareKeys(a, b Key) int {
	return cmp.Or(ComparePartitions(a.Part, b.Part), bytes.Compare(a.ID[:], b.ID[:]))
}

// Batch is one committed producer batch and the offsets it was given.
type Batch struct {
	Seq, First, Last uint64
}

type Verdict uint8

const (
	_ Verdict = iota
	Accept
	Duplicate
	DuplicateOutOfWindow
	OutOfOrderSequence
	UnknownProducer
)

func (v Verdict) String() string {
	switch v {
	case Accept:
		return "ACCEPT"
	case Duplicate:
		return "DUPLICATE"
	case DuplicateOutOfWindow:
		return "DUPLICATE_OUT_OF_WINDOW"
	case OutOfOrderSequence:
		return "OUT_OF_ORDER_SEQUENCE"
	case UnknownProducer:
		return "UNKNOWN_PRODUCER"
	default:
		return "INVALID"
	}
}

// Decision answers an incoming sequence. Original is set for Duplicate.
type Decision struct {
	Verdict  Verdict
	Original Batch
}

// Entry is the committed state of one key. Entries are never modified in
// place, so a staged change cannot leak into the table.
type Entry struct {
	LastSeq     uint64
	LastWriteMs int64
	Recent      []Batch // oldest first, at most Window
}

func (e *Entry) expired(nowMs, expiryMs int64) bool { return nowMs-e.LastWriteMs >= expiryMs }

// Decide answers seq given the key's live entry, or nil if it has none.
func Decide(e *Entry, seq uint64) Decision {
	switch {
	case e == nil && seq == 0:
		return Decision{Verdict: Accept}
	case e == nil:
		return Decision{Verdict: UnknownProducer}
	case seq == e.LastSeq+1 && e.LastSeq+1 != 0:
		return Decision{Verdict: Accept}
	case seq <= e.LastSeq:
		for _, b := range e.Recent {
			if b.Seq == seq {
				return Decision{Verdict: Duplicate, Original: b}
			}
		}
		return Decision{Verdict: DuplicateOutOfWindow}
	default:
		return Decision{Verdict: OutOfOrderSequence}
	}
}

type Table struct {
	cfg     Config
	entries map[Key]*Entry
}

func NewTable(cfg Config) *Table {
	return &Table{cfg: cfg.WithDefaults(), entries: map[Key]*Entry{}}
}

func (t *Table) Config() Config { return t.cfg }
func (t *Table) Len() int       { return len(t.entries) }

// Lookup returns k's entry if it is live at commit time nowMs. The entry
// must not be modified.
func (t *Table) Lookup(k Key, nowMs int64) *Entry {
	if e := t.entries[k]; e != nil && !e.expired(nowMs, t.cfg.ExpiryMs) {
		return e
	}
	return nil
}

func (t *Table) Decide(k Key, seq uint64, nowMs int64) Decision {
	return Decide(t.Lookup(k, nowMs), seq)
}

// Expire drops every key idle for at least the expiry at commit time nowMs.
func (t *Table) Expire(nowMs int64) {
	//pipberry:orderless deletes only
	for k, e := range t.entries {
		if e.expired(nowMs, t.cfg.ExpiryMs) {
			delete(t.entries, k)
		}
	}
}

// Stage collects one record's batches so a rejected record changes nothing.
type Stage struct {
	t       *Table
	nowMs   int64
	changes map[Key]*Entry
}

func (t *Table) Stage(nowMs int64) *Stage {
	return &Stage{t: t, nowMs: nowMs, changes: map[Key]*Entry{}}
}

func (s *Stage) Lookup(k Key) *Entry {
	if e, ok := s.changes[k]; ok {
		return e
	}
	return s.t.Lookup(k, s.nowMs)
}

// Commit records b for k if its sequence is accepted, and returns the
// decision either way.
func (s *Stage) Commit(k Key, b Batch) Decision {
	cur := s.Lookup(k)
	d := Decide(cur, b.Seq)
	if d.Verdict != Accept {
		return d
	}
	next := &Entry{LastSeq: b.Seq, LastWriteMs: s.nowMs}
	if cur != nil {
		next.Recent = append(make([]Batch, 0, len(cur.Recent)+1), cur.Recent...)
	}
	next.Recent = append(next.Recent, b)
	if n := len(next.Recent) - s.t.cfg.Window; n > 0 {
		next.Recent = slices.Delete(next.Recent, 0, n)
	}
	s.changes[k] = next
	return d
}

// Merge applies a stage built from this table.
func (t *Table) Merge(s *Stage) {
	//pipberry:orderless copies into a map by key
	for k, e := range s.changes {
		t.entries[k] = e
	}
}

func (t *Table) Clone() *Table {
	c := &Table{cfg: t.cfg, entries: make(map[Key]*Entry, len(t.entries))}
	//pipberry:orderless copies into a map by key
	for k, e := range t.entries {
		c.entries[k] = e
	}
	return c
}

type State struct {
	Key
	LastSeq     uint64
	LastWriteMs int64
	Recent      []Batch
}

// Snapshot is a deep copy of the table in key order.
func (t *Table) Snapshot() []State {
	keys := make([]Key, 0, len(t.entries))
	for k := range t.entries {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, CompareKeys)
	out := make([]State, 0, len(keys))
	for _, k := range keys {
		e := t.entries[k]
		out = append(out, State{Key: k, LastSeq: e.LastSeq, LastWriteMs: e.LastWriteMs, Recent: slices.Clone(e.Recent)})
	}
	return out
}

// Restore rebuilds a table from a snapshot taken at commit time nowMs. It
// refuses a snapshot this configuration could not have produced: keys out
// of order, more batches than the window, or state already expired.
func Restore(cfg Config, states []State, nowMs int64) (*Table, error) {
	t := NewTable(cfg)
	for i, s := range states {
		switch {
		case i > 0 && CompareKeys(states[i-1].Key, s.Key) >= 0:
			return nil, fmt.Errorf("producer: snapshot keys out of order at %d", i)
		case len(s.Recent) == 0 || len(s.Recent) > t.cfg.Window:
			return nil, fmt.Errorf("producer: %s has %d recent batches, window is %d", s.ID, len(s.Recent), t.cfg.Window)
		case s.Recent[len(s.Recent)-1].Seq != s.LastSeq:
			return nil, fmt.Errorf("producer: %s last batch is not last_seq %d", s.ID, s.LastSeq)
		}
		e := &Entry{LastSeq: s.LastSeq, LastWriteMs: s.LastWriteMs, Recent: slices.Clone(s.Recent)}
		if e.expired(nowMs, t.cfg.ExpiryMs) {
			return nil, fmt.Errorf("producer: %s expired before %d", s.ID, nowMs)
		}
		t.entries[s.Key] = e
	}
	return t, nil
}
