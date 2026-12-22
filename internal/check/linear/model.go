package linear

import (
	"github.com/anishathalye/porcupine"

	"github.com/jackeddisciple/pipberry/internal/check/history"
)

// node is a log as of its last batch. Logs share their past, so appending
// copies nothing, and two logs are equal when their length and rolling hash
// are. jump reaches further back than prev, to find an offset in log steps.
type node struct {
	first, end uint64
	hash       uint64
	records    []uint64
	depth      int
	prev, jump *node
}

var empty = func() *node {
	n := &node{}
	n.prev, n.jump = n, n
	return n
}()

func (n *node) append(records []uint64) *node {
	m := &node{first: n.end, end: n.end + uint64(len(records)), hash: n.hash, records: records, depth: n.depth + 1, prev: n, jump: n}
	if j := n.jump; n.depth-j.depth == j.depth-j.jump.depth {
		m.jump = j.jump
	}
	for _, r := range records {
		m.hash = mix(m.hash, r)
	}
	return m
}

func mix(h, r uint64) uint64 {
	h = (h ^ r) * 0x9e3779b97f4a7c15
	return h ^ h>>32
}

// holds reports whether the log has records at first.
func (n *node) holds(first uint64, records []uint64) bool {
	if len(records) == 0 {
		return true
	}
	if first+uint64(len(records)) > n.end {
		return false
	}
	last := first + uint64(len(records)) - 1
	for n.first > last {
		if n.jump.first > last {
			n = n.jump
		} else {
			n = n.prev
		}
	}
	for i := len(records) - 1; i >= 0; i-- {
		off := first + uint64(i)
		for n.first > off {
			n = n.prev
		}
		if n.records[off-n.first] != records[i] {
			return false
		}
	}
	return true
}

// model is one partition: an append adds its records at the end, a fresh
// read that reaches the end sees the whole log as it is. An append nobody settled may have
// landed anywhere after its call; one that never did sits after the rest.
var model = porcupine.Model{
	Init: func() any { return empty },
	Step: func(state, input, _ any) (bool, any) {
		log, o := state.(*node), input.(*history.Op)
		if o.Kind == history.Read {
			end := o.End == log.end || o.End < log.end && !o.SawEnd()
			return o.Outcome == history.Pending || end && log.holds(o.First, o.Records), log
		}
		if o.Outcome == history.OK && !o.FirstUnknown && o.First != log.end {
			return false, log
		}
		return true, log.append(o.Records)
	},
	Equal: func(a, b any) bool {
		x, y := a.(*node), b.(*node)
		return x == y || x.end == y.end && x.hash == y.hash
	},
	Hash: func(state any) uint64 { return state.(*node).hash },
}
