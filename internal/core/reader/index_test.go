package reader

import (
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/format"
)

// segmentEntry is what one commit says of one partition, a block per append.
func segmentEntry(gen, first uint64, appends int) *format.Entry {
	e := &format.Entry{Topic: p0.Topic, Partition: p0.Partition, Offsets: format.OffsetRange{First: first, Last: first + uint64(2*appends) - 1}}
	key := format.SegmentKey(int64(gen)*250, "agent-a", 7, format.NewULID(gen*250, [10]byte{byte(gen), byte(gen >> 8)}))
	for i := range appends {
		e.Blocks = append(e.Blocks, format.BlockRef{
			Segment: key, Range: format.ByteRange{Offset: uint64(60 + 700*i), Length: 700}, SHA256: format.SumSHA256(fmt.Append(nil, gen, i)),
			Records: 2, Producer: format.ProducerSeq{ID: prodA, Seq: first + uint64(i)},
		})
	}
	return e
}

func heapInUse() int64 {
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// A log is indexed for as long as it is kept, so this is what decides how much
// memory an agent takes.
func TestTheIndexIsSmall(t *testing.T) {
	r, err := New(Config{Cluster: "c1", CG: cg})
	if err != nil {
		t.Fatal(err)
	}
	const appends = 100_000
	before := heapInUse()
	for i := range uint64(appends) {
		r.indexEntry(i+2, int64(i)*250, segmentEntry(i+2, 2*i, 1))
	}
	if got := float64(heapInUse()-before) / appends; got > 135 {
		t.Errorf("%.0f bytes an append", got)
	}
	r.index[p0].trim(2 * (appends - 1000))
	if got := heapInUse() - before; got > 300<<10 {
		t.Errorf("%d bytes for the 1000 appends that are left", got)
	}
	runtime.KeepAlive(r)
}

func TestTheDocsKnowHowLargeABlockOfTheIndexIs(t *testing.T) {
	for file, says := range map[string]string{
		"protocols/read.md": "%d bytes for each block", "operations/README.md": "%d bytes for each batch",
	} {
		page, err := os.ReadFile("../../../docs/" + file)
		if err != nil {
			t.Fatal(err)
		}
		if says := fmt.Sprintf(says, reflect.TypeFor[block]().Size()); !strings.Contains(strings.Join(strings.Fields(string(page)), " "), says) {
			t.Errorf("%s does not say %q", file, says)
		}
	}
}

// listed is a partition's commits, one after the other.
type listed struct {
	last      uint64
	createdMs int64
	blocks    []planned
}

// However the index keeps its blocks, it answers as a list of commits does.
func TestTheIndexAnswersAsAListOfCommitsDoes(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		pi, list := &partIndex{ref: p0}, []listed(nil)
		next, gen, now := uint64(0), uint64(1), int64(1_000_000)
		add := func(rt *rapid.T) {
			gen += uint64(rapid.IntRange(1, 3).Draw(rt, "gens"))
			now += int64(rapid.IntRange(-20, 4000).Draw(rt, "ms"))
			e := &format.Entry{Topic: p0.Topic, Partition: p0.Partition}
			e.Offsets.First = next
			c := listed{createdMs: now}
			inline := rapid.Bool().Draw(rt, "inline")
			agent := rapid.SampledFrom([]string{"a", "agent-b"}).Draw(rt, "agent")
			for i := range rapid.IntRange(1, 5).Draw(rt, "blocks") {
				b := format.BlockRef{SHA256: format.SumSHA256(fmt.Append(nil, gen, i)), Records: uint32(rapid.IntRange(1, 9).Draw(rt, "records")), Producer: format.ProducerSeq{ID: format.UUID{byte(i + 1)}, Seq: gen}}
				if size := uint32(rapid.IntRange(1, 1000).Draw(rt, "bytes")); inline {
					b.Inline = size
				} else {
					b.Segment, b.Range = format.SegmentKey(now, agent, gen, format.NewULID(uint64(now), [10]byte{byte(gen)})), format.ByteRange{Offset: uint64(i) << 30, Length: size}
				}
				e.Blocks = append(e.Blocks, b)
				c.blocks = append(c.blocks, planned{first: next, last: next + uint64(b.Records) - 1, gen: gen, createdMs: now, ref: b, part: p0})
				next += uint64(b.Records)
			}
			e.Offsets.Last, c.last = next-1, next-1
			pi.add(gen, now, e)
			list = append(list, c)
		}
		rt.Repeat(map[string]func(*rapid.T){
			"": func(rt *rapid.T) {
				n := 0
				for _, c := range list {
					n += len(c.blocks)
				}
				if pi.len() != n {
					rt.Fatalf("%d blocks, want %d", pi.len(), n)
				}
			},
			"add": add,
			"add many": func(rt *rapid.T) {
				for range rapid.IntRange(50, 200).Draw(rt, "commits") {
					add(rt)
				}
			},
			"trim": func(rt *rapid.T) {
				start := rapid.Uint64Range(0, next+1).Draw(rt, "start")
				pi.trim(start)
				for len(list) > 0 && list[0].last < start {
					list = list[1:]
				}
			},
			"blocks from": func(rt *rapid.T) {
				offset, budget := rapid.Uint64Range(0, next+1).Draw(rt, "offset"), rapid.IntRange(0, 20_000).Draw(rt, "budget")
				var want []planned
				left := budget
				for _, c := range list {
					for _, b := range c.blocks {
						if b.last < offset || left < 0 {
							continue
						}
						if len(want) > 0 && left < b.ref.Size() {
							left = -1
							continue
						}
						want = append(want, b)
						left = max(left-b.ref.Size(), 0)
					}
				}
				if diff := cmp.Diff(want, pi.blocksFrom(offset, budget), cmp.AllowUnexported(planned{})); diff != "" {
					rt.Fatalf("from %d, %d bytes (-want +got):\n%s", offset, budget, diff)
				}
			},
			"expired": func(rt *rapid.T) {
				p := Retain{Bytes: rapid.Int64Range(0, 50_000).Draw(rt, "keep bytes"), Ms: rapid.Int64Range(0, 1).Draw(rt, "by age")}
				cutoff := now - rapid.Int64Range(0, 200_000).Draw(rt, "age")
				n := 0
				if p.Bytes > 0 {
					var kept int64
					for n = len(list); n > 0; n-- {
						for _, b := range list[n-1].blocks {
							kept += int64(b.ref.Size())
						}
						if kept > p.Bytes && n < len(list) {
							break
						}
					}
				}
				for p.Ms > 0 && n < len(list) && list[n].createdMs < cutoff {
					n++
				}
				var want uint64
				if n > 0 {
					want = list[n-1].last + 1
				}
				if got := pi.expired(p, cutoff); got != want {
					rt.Fatalf("%+v before %d: the log would start at %d, want %d", p, cutoff, got, want)
				}
			},
		})
	})
}
