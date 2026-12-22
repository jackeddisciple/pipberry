package sim

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/history"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// ConsumerGroup is a set of members reading one partition and committing
// the next offset to read to the group's offset chain, as the protocol for
// consumer offsets describes: each commit creates the next generation with
// create-if-absent, a 412 means another member got there first, and the
// latest generation is the group's offset. Members share the partition, so
// their commits race.
//
// The chain lives in the simulated store under the offset keys. Its body is
// a stand-in until the offset record format exists.
type ConsumerGroup struct {
	w       *World
	name    string
	ref     format.PartitionRef
	members []*Member
	// acked holds the commits members were told landed.
	acked []OffsetAck
}

// OffsetCommit is the body of one generation of a group's offset chain.
type OffsetCommit struct {
	Gen    uint64 `json:"gen"`
	Offset uint64 `json:"offset"`
	Member string `json:"member"`
	Inc    uint64 `json:"inc"`
	Nonce  uint64 `json:"nonce"`
}

func (c OffsetCommit) encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	return b
}

type OffsetAck struct {
	Member string
	Key    string
	Body   []byte
}

func offsetPrefix(group string, ref format.PartitionRef) string {
	return "groups/" + group + "/" + ref.Topic + "/" + strconv.FormatUint(uint64(ref.Partition), 10) + "/log/"
}

// parseOffsetGen reads the generation out of an offset chain key.
func parseOffsetGen(prefix, key string) (uint64, bool) {
	rest, ok := strings.CutPrefix(key, prefix)
	if !ok {
		return 0, false
	}
	digits, ok := strings.CutSuffix(rest, ".json")
	if !ok || len(digits) != 20 {
		return 0, false
	}
	g, err := strconv.ParseUint(digits, 10, 64)
	return g, err == nil && g > 0
}

func newConsumerGroup(w *World, i int, ref format.PartitionRef, members int) *ConsumerGroup {
	g := &ConsumerGroup{w: w, name: clientName("group", i), ref: ref}
	for j := range members {
		g.members = append(g.members, newMember(w, g, g.name+"-m"+strconv.Itoa(j)))
	}
	return g
}

// Member reads its group's partition from the group's committed offset,
// commits its position every few polls, and now and then crashes: it loses
// everything and resumes from whatever the chain holds.
type Member struct {
	w      *World
	g      *ConsumerGroup
	name   string
	r      *Stream
	mode   reader.Mode
	inc    uint64
	target string
	// next is the offset to read; known is the newest generation seen and
	// committed the offset it holds.
	next, known, committed uint64
	call                   uint64
	op                     *history.Op
	tries, polls, every    int
	// pending is a commit in flight; nonce numbers this member's commits.
	pending  *OffsetCommit
	nonce    uint64
	draining bool
	done     bool
}

func newMember(w *World, g *ConsumerGroup, name string) *Member {
	r := w.e.Stream("client/" + name)
	m := &Member{w: w, g: g, name: name, r: r, mode: reader.Mode(r.IntN(2)), inc: 1}
	m.target = w.cfg.Agents[r.IntN(len(w.cfg.Agents))]
	return m
}

func (m *Member) Done() bool { return m.done }

func (m *Member) start() { m.w.s.After(m.r.Between(0, 50*time.Millisecond), m.boot) }

// live reports, when called later, whether this incarnation still lives.
func (m *Member) live() func() bool {
	inc := m.inc
	return func() bool { return m.inc == inc && !m.done }
}

// alive wraps fn so it runs only if this incarnation still lives.
func (m *Member) alive(fn func()) func() {
	ok := m.live()
	return func() {
		if ok() {
			fn()
		}
	}
}

func (m *Member) boot() {
	m.next, m.known, m.committed, m.polls, m.pending, m.draining = 0, 0, 0, 0, nil, false
	m.every = 1 + m.r.IntN(5)
	m.load(func() {
		m.next = m.committed
		m.poll()
	})
}

func (m *Member) key(gen uint64) string {
	return format.OffsetKey(m.g.name, m.g.ref.Topic, m.g.ref.Partition, gen)
}

// load probes the chain past the newest generation seen until a slot is
// empty. It never moves the read position: a poll may be in flight.
func (m *Member) load(then func()) {
	gen, ok := m.known+1, m.live()
	m.w.st.Do(m.name, core.StoreGet{Key: m.key(gen)}, func(r store.Result) {
		if !ok() {
			return
		}
		switch r.Outcome {
		case store.OK:
			var c OffsetCommit
			if err := json.Unmarshal(r.Body, &c); err != nil || c.Gen != gen {
				m.w.violate("INV-14", fmt.Sprintf("%s read %s: %q", m.name, m.key(gen), r.Body))
				m.finish()
				return
			}
			m.known, m.committed = gen, c.Offset
			m.load(then)
		case store.NotFound:
			m.w.tr.Line(m.name, "offsets.loaded").U("gen", m.known).U("offset", m.committed).End()
			then()
		default:
			m.tries++
			m.w.s.After(backoff(m.r, m.tries-1), m.alive(func() { m.load(then) }))
		}
	})
}

func (m *Member) poll() {
	mode := m.mode
	if m.w.producersDone() {
		mode = reader.Fresh
	}
	f := reader.Fetch{Topic: m.g.ref.Topic, Partition: m.g.ref.Partition, Offset: m.next, MaxBytes: 16 << 10, Mode: mode, MaxWait: m.r.Between(20*time.Millisecond, 200*time.Millisecond)}
	m.op = m.w.reads(m.name, f)
	m.call = m.w.call(m.name, m.target, f, func(call uint64, from string, body any) {
		if call == m.call && !m.done {
			m.reply(from, mode, body.(reader.Result))
		}
	}, func(call uint64) {
		if call == m.call && !m.done {
			m.lost()
		}
	})
}

func (m *Member) reply(from string, mode reader.Mode, res reader.Result) {
	m.call = 0
	m.w.answered(m.op, from, &res)
	if res.Code != core.OK {
		if res.Code == core.OffsetOutOfRange || res.Code == core.TopicNotFound || res.Code == core.InvalidRequest {
			m.w.violate("INV-05", fmt.Sprintf("%s at %d: %s answered %v: %s", m.name, m.next, from, res.Code, res.Reason))
			m.finish()
			return
		}
		m.retry()
		return
	}
	m.tries = 0
	for i, rec := range res.Records {
		if want := m.next + uint64(i); rec.Offset != want {
			m.w.violate("INV-05", fmt.Sprintf("%s: %s answered offset %d where %d was due", m.name, from, rec.Offset, want))
			m.finish()
			return
		}
		m.w.observe(Observation{Client: m.name, Agent: from, Ref: m.g.ref, Offset: rec.Offset, Key: rec.Key, Value: rec.Value})
	}
	m.next += uint64(len(res.Records))
	m.polls++
	if !m.w.quiet && m.w.cfg.MemberCrash > 0 && m.r.Decide("member.crash", m.w.cfg.MemberCrash) {
		m.crash()
		return
	}
	caughtUp := len(res.Records) == 0 && mode == reader.Fresh && m.w.producersDone() && res.HighWatermark <= m.next
	switch {
	case caughtUp:
		m.draining = true
		m.commit()
	case m.polls%m.every == 0 && m.next > m.committed && m.pending == nil:
		m.commit()
		m.w.s.After(m.r.Between(0, 20*time.Millisecond), m.alive(m.poll))
	default:
		m.w.s.After(m.r.Between(0, 20*time.Millisecond), m.alive(m.poll))
	}
}

func (m *Member) lost() {
	m.call = 0
	m.target = m.w.nextAgent(m.target)
	m.retry()
}

func (m *Member) retry() {
	m.tries++
	m.w.s.After(backoff(m.r, m.tries-1), m.alive(m.poll))
}

func (m *Member) crash() {
	m.w.tr.Line(m.name, "member.crash").U("inc", m.inc).U("next", m.next).End()
	m.inc++
	m.call = 0
	m.w.s.After(m.r.Between(100*time.Millisecond, 2*time.Second), m.alive(m.boot))
}

// commit writes this member's position at the slot past the newest
// generation it has seen, unless the chain is already there.
func (m *Member) commit() {
	if m.pending != nil {
		return
	}
	if m.next <= m.committed {
		m.settled()
		return
	}
	m.nonce++
	m.pending = &OffsetCommit{Gen: m.known + 1, Offset: m.next, Member: m.name, Inc: m.inc, Nonce: m.nonce}
	if m.w.cfg.Plant == PlantOffsetsPastLog {
		m.pending.Offset++
	}
	m.send()
}

func (m *Member) send() {
	c, ok := m.pending, m.live()
	key, body := m.key(c.Gen), c.encode()
	m.w.st.Do(m.name, core.StorePut{Key: key, Body: body, Cond: store.IfAbsent()}, func(r store.Result) {
		if !ok() || m.pending != c {
			return
		}
		switch r.Outcome {
		case store.OK:
			m.landed(c, key, body)
		case store.PreconditionFailed:
			m.raced()
		default:
			m.readBack(c, key, body)
		}
	})
}

// readBack decides a commit whose answer proved nothing: the slot holds
// our bytes, someone else's, or nothing, in which case the identical
// bytes go again.
func (m *Member) readBack(c *OffsetCommit, key string, body []byte) {
	m.tries++
	m.w.s.After(backoff(m.r, m.tries-1), m.alive(func() {
		ok := m.live()
		m.w.st.Do(m.name, core.StoreGet{Key: key, Reserved: true}, func(r store.Result) {
			if !ok() || m.pending != c {
				return
			}
			switch {
			case r.Outcome == store.OK && bytes.Equal(r.Body, body):
				m.landed(c, key, body)
			case r.Outcome == store.OK:
				m.raced()
			case r.Outcome == store.NotFound:
				m.send()
			default:
				m.readBack(c, key, body)
			}
		})
	}))
}

func (m *Member) landed(c *OffsetCommit, key string, body []byte) {
	m.tries, m.pending = 0, nil
	m.known, m.committed = c.Gen, c.Offset
	m.g.acked = append(m.g.acked, OffsetAck{Member: m.name, Key: key, Body: body})
	m.w.tr.Line(m.name, "offsets.commit").U("gen", c.Gen).U("offset", c.Offset).End()
	m.settled()
}

// raced: another member took the slot. Reload, and commit again only if
// this member is still ahead of the chain.
func (m *Member) raced() {
	m.pending = nil
	m.w.tr.Line(m.name, "offsets.raced").U("gen", m.known+1).End()
	m.load(m.settled)
}

// settled finishes a draining member once the chain holds its position,
// committing again if it does not.
func (m *Member) settled() {
	if !m.draining || m.pending != nil {
		return
	}
	if m.next > m.committed {
		m.commit()
		return
	}
	m.finish()
}

func (m *Member) finish() {
	m.done = true
	m.w.tr.Line(m.name, "member.done").U("next", m.next).U("committed", m.committed).End()
}

// checkOffsets is INV-14 over the final bucket: each group's chain has no
// holes, its offsets never go back and stay within the partition's log,
// and every commit a member was told landed is there with its bytes.
func (c *checker) checkOffsets() {
	for _, g := range c.w.consumerGroups {
		prefix := offsetPrefix(g.name, g.ref)
		l := c.ledger(g.ref)
		if l == nil || c.w.watch.offsets[prefix].broken {
			continue
		}
		var prev, gen uint64
		lo, _ := slices.BinarySearch(c.keys, prefix)
		for _, key := range c.keys[lo:] {
			if !strings.HasPrefix(key, prefix) {
				break
			}
			at, ok := parseOffsetGen(prefix, key)
			if !ok {
				c.fail("INV-14", "%s is not an offset chain key", key)
				continue
			}
			if gen++; at != gen {
				c.fail("INV-14", "%s: generation %d is missing below %d", g.name, gen, at)
				break
			}
			var oc OffsetCommit
			if err := json.Unmarshal(c.b[key], &oc); err != nil || oc.Gen != gen {
				c.fail("INV-14", "%s: generation %d does not decode: %q", g.name, gen, c.b[key])
				break
			}
			if oc.Offset < prev {
				c.fail("INV-14", "%s: generation %d moves the offset back from %d to %d", g.name, gen, prev, oc.Offset)
			}
			if limit := uint64(len(l.logs[g.ref])); oc.Offset > limit {
				c.fail("INV-14", "%s: generation %d commits offset %d past the log's %d records", g.name, gen, oc.Offset, limit)
			}
			prev = oc.Offset
		}
		for _, a := range g.acked {
			if raw, ok := c.b[a.Key]; !ok || !bytes.Equal(raw, a.Body) {
				c.fail("INV-14", "%s was told %s landed and the chain does not hold it", a.Member, a.Key)
			}
		}
	}
}
