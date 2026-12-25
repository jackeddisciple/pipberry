// Package soak runs a cluster for hours under load while things go wrong
// around it, and knows what every reader has to find.
package soak

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"sync"
)

// Stream is a topic and the load on it.
type Stream struct {
	Topic      string `json:"topic"`
	Partitions int    `json:"partitions"`
	CGSize     int    `json:"cg_size"`
	// Writers send to each partition, all with their own producers.
	Writers int `json:"writers"`
	// Rate is records a second over the topic, of Min to Max bytes each.
	Rate float64 `json:"rate"`
	Min  int     `json:"min_bytes"`
	Max  int     `json:"max_bytes"`
}

// value is what the n-th record of a writer to a partition holds: who it is,
// and bytes that follow from that.
func (s Stream) value(partition, writer int, n uint64) []byte {
	who := fmt.Appendf(nil, "%s %d %d %d\n", s.Topic, partition, writer, n)
	h := fnv.New64a()
	_, _ = h.Write(who)
	r := rand.New(rand.NewPCG(h.Sum64(), 0))
	size := len(who) + s.Min + r.IntN(s.Max-s.Min+1)
	for len(who) < size {
		who = binary.LittleEndian.AppendUint64(who, r.Uint64())
	}
	return who[:size]
}

// id names the n-th record of a writer to a partition.
type id struct {
	writer int
	n      uint64
}

func (i id) String() string { return fmt.Sprintf("record %d of writer %d", i.n, i.writer) }

type place struct{ n, offset uint64 }

// writing is how far a writer and the reader behind it are with each other.
type writing struct {
	// settled counts the records whose outcome the writer knows. They are
	// settled in the order they were sent.
	settled uint64
	// found is one more than the last that was read.
	found uint64
	// ahead were acknowledged and not read yet, and early read before their
	// writer heard of them.
	ahead, early []place
	// open may be there or not, but once at most.
	open map[uint64]bool
}

const (
	// blockSize is how many offsets share a sum.
	blockSize = 1024
	// recall is how far back a reader may start again.
	recall = 1 << 14
)

// partition compares what writers are told with what one reader finds that
// goes over every offset. It forgets what both agree on, but for a sum of it
// that later readers are held against.
type partition struct {
	Stream
	number int
	bad    func(format string, args ...any)

	mu      sync.Mutex
	writers []writing
	// next is where the reader is, and recent what it found just before.
	next      uint64
	recent    []id
	committed uint64
	sum       uint64
	sums      []uint64
	// landed counts those that were unclear and there after all, and head is
	// where the log ends at least.
	landed, head uint64
}

func newPartition(s Stream, number int, bad func(string, ...any)) *partition {
	p := &partition{Stream: s, number: number, writers: make([]writing, s.Writers)}
	p.bad = func(format string, args ...any) { bad("%s/%d: %s", s.Topic, number, fmt.Sprintf(format, args...)) }
	for i := range p.writers {
		p.writers[i].open = map[uint64]bool{}
	}
	return p
}

// who finds out which record this is, or says no if it is none.
func (p *partition) who(raw []byte) (id, bool) {
	var topic string
	var number int
	var i id
	head, _, _ := bytes.Cut(raw[:min(len(raw), 200)], []byte("\n"))
	if n, err := fmt.Sscanf(string(head), "%s %d %d %d", &topic, &number, &i.writer, &i.n); err != nil || n != 4 {
		return i, false
	}
	if topic != p.Topic || number != p.number || i.writer < 0 || i.writer >= p.Writers {
		return i, false
	}
	return i, bytes.Equal(raw, p.value(number, i.writer, i.n))
}

func (p *partition) lost(i id, at uint64) {
	p.bad("%v was acknowledged at offset %d and is not there", i, at)
}

// acked is told the outcome of the next record of a writer, like unclear and
// refused.
func (p *partition) acked(writer int, n, offset uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := &p.writers[writer]
	w.settled = n + 1
	p.head = max(p.head, offset+1)
	switch {
	case len(w.early) > 0 && w.early[0].n == n:
		if at := w.early[0].offset; at != offset {
			p.bad("%v was acknowledged at offset %d and is at %d", id{writer, n}, offset, at)
		}
		w.early = w.early[1:]
	case w.found > n || offset < p.next:
		p.lost(id{writer, n}, offset)
	default:
		w.ahead = append(w.ahead, place{n, offset})
	}
}

func (p *partition) unclear(writer int, n uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := &p.writers[writer]
	w.settled = n + 1
	if len(w.early) > 0 && w.early[0].n == n {
		w.early = w.early[1:]
		p.landed++
		return
	}
	w.open[n] = true
}

func (p *partition) refused(writer int, n uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := &p.writers[writer]
	w.settled = n + 1
	if len(w.early) > 0 && w.early[0].n == n {
		p.bad("%v is at offset %d and was refused", id{writer, n}, w.early[0].offset)
		w.early = w.early[1:]
	}
}

// resume says where the reader starts again.
func (p *partition) resume(offset uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case offset < p.committed:
		p.bad("the group had committed offset %d and is back at %d", p.committed, offset)
	case offset > p.next:
		p.bad("the group is at offset %d and had read up to %d", offset, p.next)
	}
}

func (p *partition) commit(offset uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.committed = max(p.committed, offset)
}

// read is told every record the reader finds.
func (p *partition) read(offset uint64, raw []byte) {
	who, ours := p.who(raw)
	p.mu.Lock()
	defer p.mu.Unlock()
	if !ours {
		p.bad("offset %d holds something nobody sent: %.60q", offset, raw)
	}
	if offset < p.next {
		if back := p.next - offset; back > uint64(len(p.recent)) {
			p.bad("a reader went from offset %d back to %d", p.next, offset)
		} else if was := p.recent[uint64(len(p.recent))-back]; ours && was != who {
			p.bad("offset %d held %v and now holds %v", offset, was, who)
		}
		return
	}
	if offset > p.next {
		p.bad("a reader came from offset %d to %d", p.next, offset)
	}
	p.next = offset + 1
	if len(p.recent) == 2*recall {
		p.recent = append(p.recent[:0], p.recent[recall:]...)
	}
	p.recent = append(p.recent, who)
	if p.sum = mix(p.sum, offset, who); p.next%blockSize == 0 {
		p.sums, p.sum = append(p.sums, p.sum), 0
	}
	if !ours {
		return
	}
	w := &p.writers[who.writer]
	if w.open[who.n] {
		delete(w.open, who.n)
		p.landed++
		return
	}
	if who.n < w.found {
		p.bad("%v is at offset %d after record %d", who, offset, w.found-1)
		return
	}
	w.found = who.n + 1
	for len(w.ahead) > 0 && w.ahead[0].n < who.n {
		p.lost(id{who.writer, w.ahead[0].n}, w.ahead[0].offset)
		w.ahead = w.ahead[1:]
	}
	switch {
	case who.n >= w.settled:
		w.early = append(w.early, place{who.n, offset})
	case len(w.ahead) == 0 || w.ahead[0].n != who.n:
		p.bad("%v is at offset %d and was refused, or is there twice", who, offset)
	default:
		if at := w.ahead[0].offset; at != offset {
			p.bad("%v was acknowledged at offset %d and is at %d", who, at, offset)
		}
		w.ahead = w.ahead[1:]
	}
}

// finish is told where the log ends, once every outcome is known and the
// reader had time to get there.
func (p *partition) finish(end uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.next != end {
		p.bad("a reader got to offset %d of %d", p.next, end)
	}
	for i := range p.writers {
		for _, a := range p.writers[i].ahead {
			p.lost(id{i, a.n}, a.offset)
		}
		for _, e := range p.writers[i].early {
			p.bad("%v is at offset %d and its writer never heard of it", id{i, e.n}, e.offset)
		}
	}
}

// at is where the reader is.
func (p *partition) at() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.next
}

// behind is how many records the reader has not got to.
func (p *partition) behind() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.head - min(p.head, p.next)
}

func mix(sum, offset uint64, i id) uint64 {
	for _, v := range [...]uint64{offset, uint64(i.writer), i.n} {
		sum = (sum ^ v) * 0x9e3779b97f4a7c15
		sum ^= sum >> 32
	}
	return sum
}

// look is another reader, which comes later and starts anywhere.
type look struct {
	p       *partition
	started bool
	next    uint64
	sum     uint64
	// whole is that it saw the block under way from its first offset.
	whole bool
}

func (p *partition) look() *look { return &look{p: p} }

// read is told every record it finds, and where the log starts by now: a
// reader that retention overtakes goes on there.
func (l *look) read(offset, logStart uint64, raw []byte) {
	who, ours := l.p.who(raw)
	if !ours {
		l.p.bad("offset %d holds something nobody sent: %.60q", offset, raw)
	}
	if l.started && offset != l.next && offset != logStart {
		l.p.bad("a reader came from offset %d to %d", l.next, offset)
	}
	if !l.started || offset != l.next {
		l.whole = false
	}
	if l.started, l.next = true, offset+1; offset%blockSize == 0 {
		l.sum, l.whole = 0, true
	}
	l.sum = mix(l.sum, offset, who)
	if !l.whole || l.next%blockSize != 0 {
		return
	}
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	if b := offset / blockSize; b < uint64(len(l.p.sums)) && l.p.sums[b] != l.sum {
		l.p.bad("offsets %d to %d are not what they were", b*blockSize, offset)
	}
}
