// Package trace reads the traces simulated runs write, and holds the schema
// they follow.
package trace

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Event is one line of a trace.
type Event struct {
	NS   int64
	Lane string
	Ev   string
	// F holds the fields in the order they were written.
	F []Field
}

// Field is a string or an integer.
type Field struct {
	Key   string
	Str   string
	Int   int64
	IsInt bool
}

func (f Field) Value() string {
	if f.IsInt {
		return strconv.FormatInt(f.Int, 10)
	}
	return f.Str
}

func (e *Event) At() time.Duration { return time.Duration(e.NS) }

func (e *Event) field(key string) *Field {
	for i := range e.F {
		if e.F[i].Key == key {
			return &e.F[i]
		}
	}
	return nil
}

// Has reports whether the event carries key.
func (e *Event) Has(key string) bool { return e.field(key) != nil }

// Str is the field as text, or empty.
func (e *Event) Str(key string) string {
	if f := e.field(key); f != nil {
		return f.Value()
	}
	return ""
}

// Int is an integer field, or zero.
func (e *Event) Int(key string) int64 {
	if f := e.field(key); f != nil {
		return f.Int
	}
	return 0
}

// String is the line pipberry sim run --trace prints.
func (e *Event) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d %s %s", e.NS, e.Lane, e.Ev)
	for _, f := range e.F {
		v := f.Value()
		if !f.IsInt && strings.ContainsAny(v, " \"\n") {
			v = strconv.Quote(v)
		}
		b.WriteString(" " + f.Key + "=" + v)
	}
	return b.String()
}

// Parse reads a trace, one JSON object a line, strictly: a line of another
// shape is an error, while an event or field the schema does not know is not.
func Parse(jsonl []byte) ([]Event, error) {
	var out []Event
	sc := bufio.NewScanner(bytes.NewReader(jsonl))
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		e, err := parseLine(sc.Bytes())
		if err != nil {
			return nil, fmt.Errorf("trace line %d: %w", len(out)+1, err)
		}
		if n := len(out); n > 0 && e.NS < out[n-1].NS {
			return nil, fmt.Errorf("trace line %d: time runs back from %d to %d", n+1, out[n-1].NS, e.NS)
		}
		out = append(out, e)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("trace line %d: %w", len(out)+1, err)
	}
	return out, nil
}

func parseLine(line []byte) (Event, error) {
	var raw struct {
		NS   *int64          `json:"ns"`
		Lane string          `json:"lane"`
		Ev   string          `json:"ev"`
		F    json.RawMessage `json:"f"`
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&raw); err != nil {
		return Event{}, err
	}
	if dec.More() {
		return Event{}, fmt.Errorf("more than one object")
	}
	if raw.NS == nil || *raw.NS < 0 || raw.Lane == "" || raw.Ev == "" || raw.F == nil {
		return Event{}, fmt.Errorf("want ns, lane, ev and f")
	}
	e := Event{NS: *raw.NS, Lane: raw.Lane, Ev: raw.Ev}
	fd := json.NewDecoder(bytes.NewReader(raw.F))
	fd.UseNumber()
	if t, err := fd.Token(); err != nil || t != json.Delim('{') {
		return Event{}, fmt.Errorf("f is not an object")
	}
	for fd.More() {
		k, err := fd.Token()
		if err != nil {
			return Event{}, err
		}
		v, err := fd.Token()
		if err != nil {
			return Event{}, err
		}
		f := Field{Key: k.(string)}
		switch v := v.(type) {
		case string:
			f.Str = v
		case json.Number:
			if f.Int, err = v.Int64(); err != nil {
				return Event{}, fmt.Errorf("field %s: %w", f.Key, err)
			}
			f.IsInt = true
		default:
			return Event{}, fmt.Errorf("field %s is neither a string nor an integer", f.Key)
		}
		e.F = append(e.F, f)
	}
	return e, nil
}
