package reader

import (
	"slices"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// peek is PlantReadsFromListing: a fetch with nothing to answer goes
// through seg/ for the newest segment, and takes what it holds for
// committed. Only a build tagged planted gets here.
func (r *Reader) peek(f *fetch) {
	f.peeked = true
	r.peekList(f)
}

func (r *Reader) peekList(f *fetch) {
	id := r.ids.Next()
	r.ops[id] = op{kind: opPeekList, fetch: f}
	r.emit(core.StoreList{ID: id, Prefix: "seg/", StartAfter: r.newest, Max: r.cfg.ListPage})
}

func (r *Reader) peekedList(f *fetch, res core.StoreResult) {
	if res.Outcome != store.OK || len(res.Keys) == 0 {
		r.atEnd(f)
		return
	}
	r.newest = res.Keys[len(res.Keys)-1]
	if res.Truncated {
		r.peekList(f)
		return
	}
	id := r.ids.Next()
	r.ops[id] = op{kind: opPeekGet, fetch: f}
	r.emit(core.StoreGet{ID: id, Key: r.newest})
}

func (r *Reader) peekedGet(f *fetch, res core.StoreResult) {
	seg, err := format.DecodeSegment(res.Body)
	if res.Outcome != store.OK || err != nil || !slices.Contains(seg.Header.Intents, format.Intent{CG: r.cfg.CG, Gen: r.st.Head() + 1}) {
		r.atEnd(f)
		return
	}
	p, _ := r.st.Partition(f.req.Ref())
	if f.req.Offset != p.Next {
		r.atEnd(f)
		return
	}
	var out []Record
	for _, b := range seg.Blocks {
		if b.Topic != f.req.Topic || b.Partition != f.req.Partition {
			continue
		}
		for _, rec := range b.Records {
			out = append(out, Record{Offset: p.Next + uint64(len(out)), TimestampMs: seg.Header.CreatedMs + rec.TimestampDelta, Key: rec.Key, Value: rec.Value, Headers: rec.Headers})
		}
	}
	r.finish(f, Result{Code: core.OK, Records: out, HighWatermark: p.Next + uint64(len(out)), LogStart: p.LogStart})
}
