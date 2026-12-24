package packer

import (
	"bytes"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Upload is a segment on its way to the store, under a random key of its own.
type Upload struct {
	Key  string
	Body []byte
	Sum  [32]byte
	// gone is set once the segment vanished after our own 412, until another
	// attempt may have landed.
	gone bool
}

func (u *Upload) Put(id uint64) core.StorePut {
	return core.StorePut{ID: id, Key: u.Key, Body: u.Body, Cond: store.IfAbsent(), SHA256: u.Sum}
}

func (u *Upload) Read(id uint64) core.StoreGet { return core.StoreGet{ID: id, Key: u.Key} }

// Step is what an upload needs next.
type Step uint8

const (
	Done Step = iota + 1
	Put
	PutLater // after a pause, with the same bytes and key
	Read
	ReadLater
	Rename // and put it under another key
	Refused
)

func (u *Upload) AfterPut(r core.StoreResult) Step {
	switch {
	case r.Outcome == store.OK:
		return Done
	case r.Outcome == store.PreconditionFailed:
		return Read
	case r.Outcome.Retryable():
		u.gone = false
		return PutLater
	}
	return Refused
}

// AfterRead settles a 412 on our own key: an earlier attempt landed, or (never
// in practice) the random key collided. A 404 means it landed and was
// collected, which GC does once every slot the segment names is filled: other
// writers took them. The same bytes go up once more and the commits find out;
// a second 404 is the store breaking read after write, unless an upload in
// between got no clear answer and landed too.
func (u *Upload) AfterRead(r core.StoreResult) Step {
	switch {
	case r.Outcome == store.OK && bytes.Equal(r.Body, u.Body):
		return Done
	case r.Outcome == store.OK:
		return Rename
	case r.Outcome == store.NotFound && !u.gone:
		u.gone = true
		return Put
	case r.Outcome.Retryable():
		return ReadLater
	}
	return Refused
}
