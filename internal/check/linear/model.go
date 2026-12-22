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
// read that reaches the end sees the whole log as it is. An append nobody
// settled may have landed anywhere after its call, or never.
var model = porcupine.Model{
	Init: func() any { return empty },
	Step: func(state, input, _ any) (bool, any) {
		log, s := state.(*node), input.(step)
		switch {
		case s.op.Kind == history.Read:
			end := s.op.End == log.end || s.op.End < log.end && !s.op.SawEnd()
			return s.op.Outcome == history.Pending || end && log.holds(s.op.First, s.op.Records), log
		case s.placed:
			return s.first == log.end, log.append(s.op.Records)
		case s.unseen == nil:
			return true, log.append(s.op.Records)
		case s.op.Outcome == history.Pending && log.end >= s.unseen.top:
			return true, log
		default:
			return s.unseen.free(log.end, len(s.op.Records)), log.append(make([]uint64, len(s.op.Records)))
		}
	},
	Equal: func(a, b any) bool {
		x, y := a.(*node), b.(*node)
		return x == y || x.end == y.end && x.hash == y.hash
	},
	Hash: func(state any) uint64 { return state.(*node).hash },
}
