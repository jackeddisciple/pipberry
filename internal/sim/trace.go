package sim

import (
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"strconv"
	"time"
)

// Trace is the run's event log, one JSON object a line:
//
//	{"ns":1394410114,"lane":"net","ev":"split","f":{"a":"agent-c","b":"agent-a"}}
//
// Every line goes into a running SHA-256, so two runs agree on the hash only
// if they agree on every line, and the hash of a saved trace.jsonl is the run's
// hash. When kept, the trace is also rendered as text, "<ns> <lane> <ev> k=v".
type Trace struct {
	clock  interface{ Now() time.Duration }
	h      hash.Hash
	buf    []byte
	txt    []byte
	fields int
	keep   bool
	text   []byte
	jsonl  []byte
	lines  uint64
}

func NewTrace(clock interface{ Now() time.Duration }, keep bool) *Trace {
	return &Trace{clock: clock, h: sha256.New(), keep: keep}
}

// Line starts an event of kind on lane. Add fields, then End it.
func (t *Trace) Line(lane, kind string) Line {
	now := int64(t.clock.Now())
	t.buf = append(t.buf[:0], `{"ns":`...)
	t.buf = strconv.AppendInt(t.buf, now, 10)
	t.buf = append(t.buf, `,"lane":`...)
	t.buf = appendJSON(t.buf, lane)
	t.buf = append(t.buf, `,"ev":`...)
	t.buf = appendJSON(t.buf, kind)
	t.buf = append(t.buf, `,"f":{`...)
	t.fields = 0
	if t.keep {
		t.txt = strconv.AppendInt(t.txt[:0], now, 10)
		t.txt = append(t.txt, ' ')
		t.txt = append(t.txt, lane...)
		t.txt = append(t.txt, ' ')
		t.txt = append(t.txt, kind...)
	}
	return Line{t}
}

func (t *Trace) Sum() string { return hex.EncodeToString(t.h.Sum(nil)) }

func (t *Trace) Lines() uint64 { return t.lines }

// Text is the kept trace as text, JSONL as JSON lines.
func (t *Trace) Text() string { return string(t.text) }

func (t *Trace) JSONL() []byte { return t.jsonl }

// appendJSON appends s as a JSON string. Bytes from 0x80 up pass through,
// so valid UTF-8 stays valid.
func appendJSON(b []byte, s string) []byte {
	const hexDigits = "0123456789abcdef"
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\':
			b = append(b, '\\', c)
		case c < 0x20:
			b = append(b, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
		default:
			b = append(b, c)
		}
	}
	return append(b, '"')
}

// Line appends fields. In the text view a value must not hold spaces
// unless quoted with Q.
type Line struct{ t *Trace }

func (l Line) field(k string) {
	t := l.t
	if t.fields > 0 {
		t.buf = append(t.buf, ',')
	}
	t.fields++
	t.buf = appendJSON(t.buf, k)
	t.buf = append(t.buf, ':')
	if t.keep {
		t.txt = append(t.txt, ' ')
		t.txt = append(t.txt, k...)
		t.txt = append(t.txt, '=')
	}
}

func (l Line) S(k, v string) Line {
	l.field(k)
	l.t.buf = appendJSON(l.t.buf, v)
	if l.t.keep {
		l.t.txt = append(l.t.txt, v...)
	}
	return l
}

func (l Line) Q(k, v string) Line {
	l.field(k)
	l.t.buf = appendJSON(l.t.buf, v)
	if l.t.keep {
		l.t.txt = strconv.AppendQuote(l.t.txt, v)
	}
	return l
}

func (l Line) U(k string, v uint64) Line {
	l.field(k)
	l.t.buf = strconv.AppendUint(l.t.buf, v, 10)
	if l.t.keep {
		l.t.txt = strconv.AppendUint(l.t.txt, v, 10)
	}
	return l
}

func (l Line) D(k string, v time.Duration) Line {
	l.field(k)
	l.t.buf = strconv.AppendInt(l.t.buf, int64(v), 10)
	if l.t.keep {
		l.t.txt = strconv.AppendInt(l.t.txt, int64(v), 10)
	}
	return l
}

func (l Line) End() {
	t := l.t
	t.buf = append(t.buf, '}', '}', '\n')
	t.h.Write(t.buf)
	if t.keep {
		t.jsonl = append(t.jsonl, t.buf...)
		t.text = append(t.text, t.txt...)
		t.text = append(t.text, '\n')
	}
	t.lines++
}
