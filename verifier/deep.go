package verifier

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

// tailGuess covers the footer of a segment with some ninety blocks.
const tailGuess = 4096

// orphan is why a segment without live data is still there.
type orphan int

const (
	inUse orphan = iota
	collectable
	young
	openSlot
	unreadable
)

var orphanSays = map[orphan]string{
	collectable: "hold nothing live and every slot they name is taken, so they can be collected",
	young:       "hold nothing live and are younger than the grace period",
	openSlot:    "hold nothing live and name a slot that is empty, so they could still be committed",
}

type inspected struct {
	key      string
	size     int64
	class    orphan
	findings []Finding
}

// deep reads the segments, or a sample of them.
func (a *audit) deep(ctx context.Context) error {
	refs := map[string][]ref{}
	for _, cg := range slices.Sorted(maps.Keys(a.chains)) {
		c := a.chains[cg]
		for _, r := range c.refs {
			if c.live(r) && !r.Inline() {
				refs[r.Segment] = append(refs[r.Segment], r)
			}
		}
	}
	keys := slices.Sorted(maps.Keys(a.inv.segments))
	keys = slices.DeleteFunc(keys, func(key string) bool { return !a.opts.sampled(key) || len(refs[key]) > 0 && a.opts.State.checked(key) })

	totals := map[orphan]*Finding{}
	count, bytes := map[orphan]int{}, map[orphan]int64{}
	if err := inOrder(ctx, a.opts.Parallel, slices.Values(keys), func(ctx context.Context, key string) (inspected, error) {
		return a.inspect(ctx, key, refs[key])
	}, func(s inspected) error {
		a.segmentsRead++
		for _, f := range s.findings {
			a.found.add(f)
		}
		if s.class == inUse && len(s.findings) == 0 {
			a.opts.State.check(s.key)
		}
		if orphanSays[s.class] == "" {
			return nil
		}
		f := totals[s.class]
		if f == nil {
			f = &Finding{Code: OrphanSegment}
			totals[s.class] = f
		}
		if len(f.Keys) < perScope {
			f.Keys = append(f.Keys, s.key)
		}
		count[s.class]++
		bytes[s.class] += s.size
		return nil
	}); err != nil {
		return err
	}
	for _, class := range slices.Sorted(maps.Keys(totals)) {
		f := *totals[class]
		f.Message = fmt.Sprintf("%d segments (%d bytes) %s", count[class], bytes[class], orphanSays[class])
		a.found.add(f)
	}
	return nil
}

// sampled picks segments by a hash of their key, so that a sample can be
// repeated.
func (o Options) sampled(key string) bool {
	if o.Sample <= 0 || o.Sample >= 1 {
		return true
	}
	sum := sha256.Sum256(append(binary.BigEndian.AppendUint64(nil, o.SampleSeed), key...))
	return float64(binary.BigEndian.Uint64(sum[:])) < o.Sample*math.MaxUint64
}

// segment reads parts of one segment. Small ones are fetched once, whole.
type segment struct {
	a     *audit
	key   string
	size  int64
	whole []byte
}

func (s *segment) read(ctx context.Context, offset uint64, size int64) ([]byte, error) {
	if s.whole == nil {
		return s.a.get(ctx, s.key, int64(offset), size)
	}
	n := uint64(len(s.whole))
	return s.whole[min(offset, n):min(offset+uint64(size), n)], nil
}

// inspect reads one segment and everything live in it.
func (a *audit) inspect(ctx context.Context, key string, refs []ref) (inspected, error) {
	out, err := a.look(ctx, key, refs)
	if !errors.Is(err, ErrNotFound) {
		return out, err
	}
	// Collected since it was listed, which is fine if nothing needs it.
	out = inspected{key: key}
	for _, r := range refs {
		f, err := a.gone(ctx, key, r)
		if err != nil {
			return out, err
		}
		if f != nil {
			out.findings = append(out.findings, *f)
			break
		}
	}
	return out, nil
}

func (a *audit) look(ctx context.Context, key string, refs []ref) (inspected, error) {
	out := inspected{key: key, size: a.inv.segments[key]}
	s := &segment{a: a, key: key, size: out.size}
	report := func(code Code, format string, args ...any) *Finding {
		f := Finding{Code: code, Keys: []string{key}, Message: fmt.Sprintf(format, args...)}
		if len(refs) > 0 {
			f.CG, f.Gen = refs[0].cg, refs[0].gen
		}
		out.findings = append(out.findings, f)
		return &out.findings[len(out.findings)-1]
	}
	broken := func(what string, err error) {
		if errors.Is(err, wire.ErrVersion) {
			a.unjudged.Add(1)
			report(ObjectFormat, "%v", err)
		} else {
			report(BlockFraming, "%s: %v", what, err)
		}
	}

	if len(refs) > 0 && s.size <= a.opts.whole {
		whole, err := a.get(ctx, key, 0, 0)
		if err != nil {
			return out, err
		}
		s.whole, s.size = append([]byte{}, whole...), int64(len(whole))
	}
	header, err := s.header(ctx)
	if isRead(err) {
		return out, err
	}
	if len(refs) == 0 {
		out.class = a.classify(key, header)
		if err != nil {
			f := report(BlockFraming, "the segment holds nothing live and cannot be read: %v", err)
			f.Severity, f.Consequence = Warning, "It can never be collected"
		}
		return out, nil
	}
	if errors.Is(err, wire.ErrVersion) {
		broken("header", err)
		return out, nil
	}
	if err != nil {
		broken("header", err)
	}
	spans, err := s.footer(ctx, header)
	if isRead(err) {
		return out, err
	}
	if err != nil {
		broken("footer", err)
	}
	for _, r := range refs {
		b, err := s.read(ctx, r.Offset, int64(r.Length))
		if err != nil {
			return out, err
		}
		at := fmt.Sprintf("%s at generation %d of %s", nameOf(r.Partition), r.gen, r.cg)
		if header != nil && !slices.Contains(header.Intents, wire.Slot{CG: r.cg, Gen: r.gen}) {
			f := report(IntentSlot, "the segment is referenced by %s and does not list that slot", at)
			f.CG, f.Gen = r.cg, r.gen
		}
		if code, wrong := judge(r, b, header, spans); wrong != "" {
			f := report(code, "%s: %s", at, wrong)
			f.CG, f.Gen = r.cg, r.gen
		}
	}
	return out, nil
}

// held judges the blocks a record holds itself. They were hashed along with
// the record, so any that are wrong were written that way and count even
// below the log start.
func held(cg string, gen uint64, c *wire.Commit) []Finding {
	var out []Finding
	for _, r := range refsOf(cg, gen, c.Entries) {
		if !r.Inline() {
			continue
		}
		if code, wrong := judge(r, r.Data, nil, nil); wrong != "" {
			out = append(out, Finding{Code: code, CG: cg, Gen: gen, Keys: []string{wire.CommitName(cg, gen)}, Message: fmt.Sprintf("%s: %s", nameOf(r.Partition), wrong)})
		}
	}
	return out
}

func (a *audit) held(s step) {
	for _, f := range s.bad {
		if f.Code == ObjectFormat {
			a.unjudged.Add(1)
		}
		a.found.add(f)
	}
}

// judge compares a reference to the bytes it points at. spans is nil if the
// footer could not be read.
func judge(r ref, b []byte, header *wire.Header, spans []wire.Span) (Code, string) {
	switch {
	case len(b) < int(r.Length):
		return BlockBytes, fmt.Sprintf("the range [%d,%d] runs past the end of the segment", r.Offset, r.Length)
	case wire.Sum(b) != r.SHA256:
		return BlockBytes, "the bytes do not match their SHA-256"
	}
	block, err := wire.DecodeBlock(b)
	switch {
	case errors.Is(err, wire.ErrVersion):
		return ObjectFormat, err.Error()
	case err != nil:
		return BlockFraming, err.Error()
	case block.Partition != r.Partition:
		return BlockFraming, fmt.Sprintf("the block is for %s", nameOf(block.Partition))
	case block.Records != r.Records:
		return BlockFraming, fmt.Sprintf("the block holds %d records, not %d", block.Records, r.Records)
	case block.Producer != r.Producer || block.Seq != r.Seq:
		return BlockFraming, fmt.Sprintf("the block is batch %d of producer %s, not %d of %s", block.Seq, block.Producer, r.Seq, r.Producer)
	case header != nil && spans != nil && !slices.Contains(spans, wire.Span{Offset: r.Offset, Length: r.Length, SHA256: r.SHA256}):
		return BlockFraming, "the footer lists no such block"
	}
	return "", ""
}

// readError marks a failure to read, as opposed to bytes that are wrong.
type readError struct{ error }

func (e readError) Unwrap() error { return e.error }

func isRead(err error) bool {
	var r readError
	return errors.As(err, &r)
}

func (s *segment) header(ctx context.Context) (*wire.Header, error) {
	for size := int64(wire.HeaderGuess); ; {
		b, err := s.read(ctx, 0, size)
		if err != nil {
			return nil, readError{err}
		}
		h, err := wire.DecodeHeader(b)
		var short *wire.ShortError
		if errors.As(err, &short) && int64(len(b)) == size {
			size = int64(short.Need)
			continue
		}
		return h, err
	}
}

func (s *segment) footer(ctx context.Context, h *wire.Header) ([]wire.Span, error) {
	size := min(int64(tailGuess), s.size)
	b, err := s.read(ctx, uint64(s.size-size), max(size, 1))
	if err != nil {
		return nil, readError{err}
	}
	n, err := wire.FooterLength(b[max(len(b)-wire.TrailerSize, 0):])
	if err != nil {
		return nil, err
	}
	if int64(n) > s.size {
		return nil, fmt.Errorf("a footer of %d bytes in a segment of %d", n, s.size)
	}
	if int64(n) > size {
		if b, err = s.read(ctx, uint64(s.size)-uint64(n), int64(n)); err != nil {
			return nil, readError{err}
		}
	}
	spans, err := wire.DecodeFooter(b[len(b)-int(n):])
	if err != nil || h == nil {
		return nil, err
	}
	return spans, wire.CheckTiling(h.Length, spans, s.size-int64(n))
}

// classify says whether garbage collection may take a segment without live
// data: only once no commit can ever reference it.
func (a *audit) classify(key string, h *wire.Header) orphan {
	if h == nil {
		return unreadable
	}
	for _, slot := range h.Intents {
		if c := a.chains[slot.CG]; c == nil || slot.Gen > c.head {
			return openSlot
		}
	}
	if a.opts.Now.UnixMilli()-wire.SegmentCreated(key) < a.opts.Grace.Milliseconds() {
		return young
	}
	return collectable
}
