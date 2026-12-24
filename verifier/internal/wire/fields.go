package wire

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"slices"
)

// ErrVersion marks an object of a format this verifier does not know. It is
// not damage: the object cannot be judged.
var ErrVersion = errors.New("unsupported format")

// doc collects the first thing wrong with a document while it is read.
type doc struct{ err error }

func (d *doc) fail(format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf(format, args...)
	}
}

// schema lists an object's fields. Anything else in it is an error.
type schema struct{ required, optional []string }

type fields struct {
	d    *doc
	path string
	v    value
}

func (d *doc) open(v value, path string, s schema) fields {
	f := fields{d: d, path: path, v: v}
	if v.kind != object {
		d.fail("%s is %v, not an object", path, v.kind)
		return f
	}
	for _, name := range s.required {
		if !f.has(name) {
			d.fail("%s is missing", f.at(name))
		}
	}
	for _, name := range v.names {
		if !slices.Contains(s.required, name) && !slices.Contains(s.optional, name) {
			d.fail("unknown field %s", f.at(name))
		}
	}
	return f
}

// openStored parses a stored object of format 1.
func openStored(b []byte, what string, s schema) (*doc, fields, error) {
	d, f, _, err := openVersions(b, what, s, 1)
	return d, f, err
}

// openVersions opens a record of any format up to newest, and says which.
func openVersions(b []byte, what string, s schema, newest uint64) (*doc, fields, uint64, error) {
	v, err := parse(b)
	if err != nil {
		return nil, fields{}, 0, err
	}
	if v.kind != object {
		return nil, fields{}, 0, fmt.Errorf("%s is %v, not an object", what, v.kind)
	}
	version := uint64(1)
	if n, ok := (fields{v: v}).get("format"); ok {
		if n.kind != integer || n.neg || n.num == 0 || n.num > newest {
			return nil, fields{}, 0, fmt.Errorf("%w: %s format %s", ErrVersion, what, n.raw)
		}
		version = n.num
	}
	d := &doc{}
	return d, d.open(v, "", s), version, nil
}

func (f fields) at(name string) string {
	if f.path == "" {
		return name
	}
	return f.path + "." + name
}

func (f fields) get(name string) (value, bool) {
	i := slices.Index(f.v.names, name)
	if i < 0 {
		return value{}, false
	}
	return f.v.items[i], true
}

func (f fields) has(name string) bool {
	_, ok := f.get(name)
	return ok
}

// want returns a field of the kind asked for. A missing one was reported
// by open.
func (f fields) want(name string, k kind) (value, bool) {
	v, ok := f.get(name)
	if !ok {
		return value{}, false
	}
	if v.kind != k {
		f.d.fail("%s is %v, not %v", f.at(name), v.kind, k)
		return value{}, false
	}
	return v, true
}

func (f fields) uint(name string, least, most uint64) uint64 {
	v, ok := f.want(name, integer)
	switch {
	case !ok:
		return 0
	case v.neg:
		f.d.fail("%s is negative", f.at(name))
	case v.num < least || v.num > most:
		f.d.fail("%s is %d, not in %d..%d", f.at(name), v.num, least, most)
	}
	return v.num
}

func (f fields) gen(name string) uint64    { return f.uint(name, 1, math.MaxUint64) }
func (f fields) offset(name string) uint64 { return f.uint(name, 0, math.MaxUint64) }
func (f fields) millis(name string) int64  { return int64(f.uint(name, 0, math.MaxInt64)) }

func (f fields) flag(name string) bool {
	v, _ := f.want(name, boolean)
	return v.truth
}

func (f fields) text(name string, ok func(string) bool) string {
	v, found := f.want(name, text)
	if found && !ok(v.str) {
		f.d.fail("%s %q is not valid", f.at(name), v.str)
	}
	return v.str
}

func (f fields) id(name string) string { return f.text(name, validID) }

func (f fields) optionalID(name string) string {
	if !f.has(name) {
		return ""
	}
	return f.id(name)
}

func (f fields) hash(name string) Hash {
	v, found := f.want(name, text)
	h, ok := parseHash(v.str)
	if found && !ok {
		f.d.fail("%s is not a SHA-256", f.at(name))
	}
	return h
}

func (f fields) uuid(name string) UUID {
	v, found := f.want(name, text)
	u, ok := parseUUID(v.str)
	if found && !ok {
		f.d.fail("%s %q is not a producer ID", f.at(name), v.str)
	}
	return u
}

// base64 returns at least one byte, written the only way there is.
func (f fields) base64(name string) []byte {
	v, found := f.want(name, text)
	b, err := base64.StdEncoding.DecodeString(v.str)
	if found && (err != nil || len(b) == 0 || base64.StdEncoding.EncodeToString(b) != v.str) {
		f.d.fail("%s is not base64", f.at(name))
	}
	return b
}

// each calls fn for every element of a list with at least one.
func (f fields) each(name string, s schema, fn func(fields)) {
	v, ok := f.want(name, list)
	if ok && len(v.items) == 0 {
		f.d.fail("%s is empty", f.at(name))
	}
	for i, item := range v.items {
		if f.d.err != nil {
			return
		}
		fn(f.d.open(item, fmt.Sprintf("%s[%d]", f.at(name), i), s))
	}
}

func (f fields) object(name string, s schema) fields {
	v, ok := f.want(name, object)
	if !ok {
		return fields{d: f.d, path: f.at(name)}
	}
	return f.d.open(v, f.at(name), s)
}
