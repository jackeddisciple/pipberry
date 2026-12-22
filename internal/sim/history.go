package sim

import (
	"strconv"

	"github.com/jackeddisciple/pipberry/internal/check/history"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/format"
)

func (w *World) point() history.Point {
	return history.Point{Event: w.s.Fired(), At: w.s.Now()}
}

// asked records an operation as its client first sends it. It stays pending
// unless the client hears an answer that settles it.
func (w *World) asked(op history.Op) *history.Op {
	op.Call = w.point()
	w.history = append(w.history, &op)
	return &op
}

func (w *World) heard(op *history.Op, agent string, out history.Outcome) {
	op.Agent, op.Outcome, op.Return = agent, out, w.point()
}

func (w *World) reads(client string, f reader.Fetch) *history.Op {
	return w.asked(history.Op{Client: client, Ref: f.Ref(), Kind: history.Read, First: f.Offset, Fresh: f.Mode == reader.Fresh})
}

func (w *World) answered(op *history.Op, agent string, res *reader.Result) {
	if res.Code != core.OK {
		w.heard(op, agent, history.Failed)
		return
	}
	op.Records, op.End = hashes(res.Records, func(r *reader.Record) ([]byte, []byte) { return r.Key, r.Value }), res.HighWatermark
	w.heard(op, agent, history.OK)
	mode := reader.Cached
	if op.Fresh {
		mode = reader.Fresh
	}
	w.tr.Line(op.Client, "read").S("agent", agent).S("part", partName(op.Ref)).S("mode", mode.String()).U("first", op.First).U("records", uint64(len(op.Records))).U("end", op.End).End()
}

func partName(ref format.PartitionRef) string {
	return ref.Topic + "/" + strconv.FormatUint(uint64(ref.Partition), 10)
}

func hashes[T any](records []T, of func(*T) (key, value []byte)) []uint64 {
	out := make([]uint64, len(records))
	for i := range records {
		out[i] = history.Hash(of(&records[i]))
	}
	return out
}
