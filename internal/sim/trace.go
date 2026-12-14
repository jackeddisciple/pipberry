package sim

import (
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"strconv"
	"time"
)

// Trace is the run's event log. Every line goes into a running SHA-256, so
// two runs agree on the hash only if they agree on every line; the text is
// kept only when asked for.
type Trace struct {
	clock interface{ Now() time.Duration }
	h     hash.Hash
	buf   []byte
	keep  bool
	text  []byte
	lines uint64
}

func NewTrace(clock interface{ Now() time.Duration }, keep bool) *Trace {
	return &Trace{clock: clock, h: sha256.New(), keep: keep}
}

// Line starts "<virtual ns> <lane> <kind>". Add fields, then End it.
func (t *Trace) Line(lane, kind string) Line {
	t.buf = strconv.AppendInt(t.buf[:0], int64(t.clock.Now()), 10)
	t.buf = append(t.buf, ' ')
	t.buf = append(t.buf, lane...)
	t.buf = append(t.buf, ' ')
	t.buf = append(t.buf, kind...)
	return Line{t}
}

func (t *Trace) Sum() string { return hex.EncodeToString(t.h.Sum(nil)) }

func (t *Trace) Lines() uint64 { return t.lines }

func (t *Trace) Text() string { return string(t.text) }

// Line appends key=value fields. Values must not hold spaces unless quoted
// with Q.
type Line struct{ t *Trace }

func (l Line) field(k string) {
	l.t.buf = append(l.t.buf, ' ')
	l.t.buf = append(l.t.buf, k...)
	l.t.buf = append(l.t.buf, '=')
}

func (l Line) S(k, v string) Line {
	l.field(k)
	l.t.buf = append(l.t.buf, v...)
	return l
}

func (l Line) Q(k, v string) Line {
	l.field(k)
	l.t.buf = strconv.AppendQuote(l.t.buf, v)
	return l
}

func (l Line) U(k string, v uint64) Line {
	l.field(k)
	l.t.buf = strconv.AppendUint(l.t.buf, v, 10)
	return l
}

func (l Line) D(k string, v time.Duration) Line {
	l.field(k)
	l.t.buf = strconv.AppendInt(l.t.buf, int64(v), 10)
	return l
}

func (l Line) End() {
	t := l.t
	t.buf = append(t.buf, '\n')
	t.h.Write(t.buf)
	if t.keep {
		t.text = append(t.text, t.buf...)
	}
	t.lines++
}
