package store

import (
	"encoding/json"
	"fmt"
	"strconv"
	"sync/atomic"
)

type Op uint8

const (
	OpPut Op = iota + 1
	OpGet
	OpHead
	OpList
	OpDelete
)

var opNames = [...]string{OpPut: "put", OpGet: "get", OpHead: "head", OpList: "list", OpDelete: "delete"}

func Ops() []Op { return []Op{OpPut, OpGet, OpHead, OpList, OpDelete} }

func (o Op) Valid() bool { return o >= OpPut && o <= OpDelete }

func (o Op) String() string {
	if !o.Valid() {
		return "invalid(" + strconv.Itoa(int(o)) + ")"
	}
	return opNames[o]
}

// Class is a provider's pricing category. R2 and S3 agree: writes and lists
// are class A, reads are class B, deletes are free.
type Class uint8

const (
	ClassA Class = iota + 1
	ClassB
	ClassFree
)

func (c Class) String() string {
	switch c {
	case ClassA:
		return "class_a"
	case ClassB:
		return "class_b"
	case ClassFree:
		return "free"
	default:
		return "invalid(" + strconv.Itoa(int(c)) + ")"
	}
}

func (o Op) Class() Class {
	switch o {
	case OpPut, OpList:
		return ClassA
	case OpGet, OpHead:
		return ClassB
	case OpDelete:
		return ClassFree
	default:
		return 0
	}
}

// Counter counts requests as they are sent, including retries and failures.
// The zero value is ready; a nil Counter counts nothing.
type Counter struct {
	n [OpDelete + 1]atomic.Uint64
}

func (c *Counter) Add(op Op) {
	if c != nil && op.Valid() {
		c.n[op].Add(1)
	}
}

func (c *Counter) Usage() Usage {
	if c == nil {
		return Usage{}
	}
	return Usage{Put: c.n[OpPut].Load(), Get: c.n[OpGet].Load(), Head: c.n[OpHead].Load(), List: c.n[OpList].Load(), Delete: c.n[OpDelete].Load()}
}

// Usage is a snapshot of request counts.
type Usage struct {
	Put    uint64 `json:"put"`
	Get    uint64 `json:"get"`
	Head   uint64 `json:"head"`
	List   uint64 `json:"list"`
	Delete uint64 `json:"delete"`
}

func (u Usage) Count(op Op) uint64 {
	switch op {
	case OpPut:
		return u.Put
	case OpGet:
		return u.Get
	case OpHead:
		return u.Head
	case OpList:
		return u.List
	case OpDelete:
		return u.Delete
	default:
		return 0
	}
}

func (u Usage) ByClass(c Class) uint64 {
	var n uint64
	for _, op := range Ops() {
		if op.Class() == c {
			n += u.Count(op)
		}
	}
	return n
}

func (u Usage) Total() uint64 { return u.Put + u.Get + u.Head + u.List + u.Delete }

func (u Usage) Add(o Usage) Usage {
	return Usage{Put: u.Put + o.Put, Get: u.Get + o.Get, Head: u.Head + o.Head, List: u.List + o.List, Delete: u.Delete + o.Delete}
}

func (u Usage) Sub(prev Usage) Usage {
	return Usage{Put: u.Put - prev.Put, Get: u.Get - prev.Get, Head: u.Head - prev.Head, List: u.List - prev.List, Delete: u.Delete - prev.Delete}
}

// MarshalJSON adds the class totals, which are what a provider bills.
func (u Usage) MarshalJSON() ([]byte, error) {
	type plain Usage
	return json.Marshal(struct {
		plain
		ClassA uint64 `json:"class_a"`
		ClassB uint64 `json:"class_b"`
	}{plain(u), u.ByClass(ClassA), u.ByClass(ClassB)})
}

// UnmarshalJSON takes back what MarshalJSON writes. The totals follow from
// the rest.
func (u *Usage) UnmarshalJSON(b []byte) error {
	type plain Usage
	return json.Unmarshal(b, (*plain)(u))
}

func (u Usage) String() string {
	return fmt.Sprintf("put=%d get=%d head=%d list=%d delete=%d (A=%d B=%d)",
		u.Put, u.Get, u.Head, u.List, u.Delete, u.ByClass(ClassA), u.ByClass(ClassB))
}
