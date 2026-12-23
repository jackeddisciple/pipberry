package sim

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/check/history"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/offsets"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// ConsumerGroup is a set of members reading one partition and committing
// the next offset to read to the group's offset chain, each through the
// agent it talks to. Members share the partition, so their commits race.
type ConsumerGroup struct {
	w       *World
	name    string
	ref     format.PartitionRef
	chain   format.OffsetChain
	members []*Member
	// acked holds the commits members were told landed, and told is the
	// newest generation any of them heard of.
	acked []OffsetAck
	told  uint64
}

type OffsetAck struct {
	Member string
	Commit *format.OffsetCommit
}

func newConsumerGroup(w *World, i int, ref format.PartitionRef, members int) *ConsumerGroup {
	g := &ConsumerGroup{w: w, name: clientName("group", i), ref: ref}
	g.chain = format.OffsetChain{Group: g.name, Topic: ref.Topic, Partition: ref.Partition}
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
	// polled is the agent the fetch in flight went to.
	polled              string
	op                  *history.Op
	tries, polls, every int
	// asking is the offset request in flight, one at a time; nonce numbers
	// this member's commits.
	asking   *question
	nonce    uint64
	draining bool
	done     bool
}

// question is an offset request a member repeats, to one agent after the
// other, until it is answered, as the SDK does.
type question struct {
	body  any
	to    string
	call  uint64
	tries int
	// floor is the newest generation anyone knew of when it was first sent.
	floor uint64
	done  func(offsets.Result)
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
	m.next, m.known, m.committed, m.polls, m.asking, m.draining = 0, 0, 0, 0, nil, false
	m.every = 1 + m.r.IntN(5)
	m.load(func() {
		m.next = m.committed
		m.poll()
	})
}

// load asks where the group is. It never moves the read position: a poll
// may be in flight.
func (m *Member) load(then func()) {
	m.ask(offsets.Read{Chain: m.g.chain}, func(res offsets.Result) {
		m.saw(res.Commit)
		m.w.tr.Line(m.name, "offsets.loaded").U("gen", m.known).U("offset", m.committed).End()
		then()
	})
}

func (m *Member) saw(c *format.OffsetCommit) {
	if c != nil {
		m.known, m.committed = c.Gen, c.Offset
	}
}

func (m *Member) ask(body any, done func(offsets.Result)) {
	m.asking = &question{body: body, floor: m.g.told, done: done}
	m.send()
}

func (m *Member) send() {
	q := m.asking
	q.to = m.target
	q.call = m.w.call(m.name, q.to, q.body, func(call uint64, from string, body any) {
		if m.asking == q && call == q.call {
			m.heard(q, from, body.(offsets.Result))
		}
	}, func(call uint64) {
		if m.asking == q && call == q.call {
			m.again(q)
		}
	})
}

// leave moves on from an agent, unless the member's other request already
// did, as the SDK does.
func (m *Member) leave(agent string) {
	if m.target == agent {
		m.target = m.w.nextAgent(agent)
	}
}

func (m *Member) again(q *question) {
	m.leave(q.to)
	q.tries, q.call = q.tries+1, 0
	m.w.s.After(backoff(m.r, q.tries-1), func() {
		if m.asking == q {
			m.send()
		}
	})
}

func (m *Member) heard(q *question, from string, res offsets.Result) {
	switch res.Code {
	case core.OK, core.OffsetConflict:
		m.w.watch.offsetTold(m, q, from, &res)
		if res.Commit != nil {
			m.g.told = max(m.g.told, res.Commit.Gen)
		}
		m.asking = nil
		q.done(res)
	case core.UnknownResult, core.Unavailable:
		m.again(q)
	default:
		m.w.violate("INV-14", fmt.Sprintf("%s: %s answered %+v with %v: %s", m.name, from, q.body, res.Code, res.Reason))
		m.finish()
	}
}

func (m *Member) poll() {
	mode := m.mode
	if m.w.producersDone() {
		mode = reader.Fresh
	}
	f := reader.Fetch{Topic: m.g.ref.Topic, Partition: m.g.ref.Partition, Offset: m.next, MaxBytes: 16 << 10, Mode: mode, MaxWait: m.r.Between(20*time.Millisecond, 200*time.Millisecond)}
	m.op, m.polled = m.w.reads(m.name, f), m.target
	m.call = m.w.call(m.name, m.polled, f, func(call uint64, from string, body any) {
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
	if m.w.skipped(m.name, from, m.g.ref, &m.next, &res) {
		m.w.s.After(m.r.Between(0, 20*time.Millisecond), m.alive(m.poll))
		return
	}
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
	case m.polls%m.every == 0 && m.next > m.committed && m.asking == nil:
		m.commit()
		m.w.s.After(m.r.Between(0, 20*time.Millisecond), m.alive(m.poll))
	default:
		m.w.s.After(m.r.Between(0, 20*time.Millisecond), m.alive(m.poll))
	}
}

func (m *Member) lost() {
	m.call = 0
	m.leave(m.polled)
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

// commit puts the group at this member's position, unless it is there.
func (m *Member) commit() {
	if m.asking != nil {
		return
	}
	if m.next <= m.committed {
		m.settled()
		return
	}
	m.nonce++
	on := m.known
	c := offsets.Commit{Chain: m.g.chain, Offset: m.next, Member: m.name, Metadata: fmt.Sprintf("%d.%d", m.inc, m.nonce), On: &on}
	if m.w.cfg.Plant == PlantOffsetsPastLog {
		c.Offset++
	}
	m.ask(c, func(res offsets.Result) {
		m.saw(res.Commit)
		if res.Code == core.OK {
			m.g.acked = append(m.g.acked, OffsetAck{Member: m.name, Commit: res.Commit})
			m.w.tr.Line(m.name, "offsets.commit").U("gen", m.known).U("offset", m.committed).End()
		} else {
			// Another member took the slot. This one commits again only if it
			// is still ahead of the group.
			m.w.tr.Line(m.name, "offsets.raced").U("gen", on+1).End()
		}
		m.settled()
	})
}

// settled finishes a draining member once the chain holds its position,
// committing again if it does not.
func (m *Member) settled() {
	if !m.draining || m.asking != nil {
		return
	}
	if m.next > m.committed {
		m.commit()
		return
	}
	m.finish()
}

func (m *Member) finish() {
	m.done, m.asking = true, nil
	m.w.tr.Line(m.name, "member.done").U("next", m.next).U("committed", m.committed).End()
}

// offsetProblem is what is wrong with raw as generation gen of a group's
// chain, after prev, the bytes of the one before.
func offsetProblem(chain format.OffsetChain, gen uint64, raw, prev []byte) (*format.OffsetCommit, string) {
	c, err := format.DecodeOffsetCommit(raw)
	switch {
	case err != nil:
		return nil, fmt.Sprintf("generation %d does not decode: %v", gen, err)
	case c.Gen != gen || c.Chain() != chain:
		return nil, fmt.Sprintf("generation %d says it is %v generation %d", gen, c.Chain(), c.Gen)
	case gen > 1 && c.Prev.SHA256 != format.SumSHA256(prev):
		return nil, fmt.Sprintf("generation %d does not link to the one before", gen)
	}
	return c, ""
}

// checkOffsets is INV-14 over the final bucket: each group's chain has no
// holes, its offsets never go back and stay within the partition's log,
// and every commit a member was told landed is there. Members only ever
// commit past the generation they build on, so going back is a bug here.
func (c *checker) checkOffsets() {
	for _, g := range c.w.consumerGroups {
		prefix := g.prefix()
		l := c.ledger(g.ref)
		if l == nil || c.w.watch.offsets[g.chain].broken {
			continue
		}
		var recs []*format.OffsetCommit
		var last []byte
		offset := uint64(0)
		lo, _ := slices.BinarySearch(c.keys, prefix)
		for _, key := range c.keys[lo:] {
			if !strings.HasPrefix(key, prefix) {
				break
			}
			_, at, err := format.ParseOffsetKey(key)
			if err != nil {
				c.fail("INV-14", "%s is not an offset chain key", key)
				continue
			}
			gen := uint64(len(recs)) + 1
			if at != gen {
				c.fail("INV-14", "%s: generation %d is missing below %d", g.name, gen, at)
				break
			}
			rec, why := offsetProblem(g.chain, gen, c.b[key], last)
			if why != "" {
				c.fail("INV-14", "%s: %s", g.name, why)
				break
			}
			if rec.Offset < offset {
				c.fail("INV-14", "%s: generation %d moves the offset back from %d to %d", g.name, gen, offset, rec.Offset)
			}
			if limit := uint64(len(l.logs[g.ref])); rec.Offset > limit {
				c.fail("INV-14", "%s: generation %d commits offset %d past the log's %d records", g.name, gen, rec.Offset, limit)
			}
			recs, last, offset = append(recs, rec), c.b[key], rec.Offset
		}
		for _, a := range g.acked {
			if a.Commit.Gen > uint64(len(recs)) || !sameCommit(recs[a.Commit.Gen-1], a.Commit) {
				c.fail("INV-14", "%s was told generation %d of %s landed and the chain does not hold it", a.Member, a.Commit.Gen, g.name)
			}
		}
	}
}

func (g *ConsumerGroup) prefix() string {
	key := g.chain.Key(1)
	return key[:strings.LastIndexByte(key, '/')+1]
}

func sameCommit(a, b *format.OffsetCommit) bool {
	return a.Offset == b.Offset && a.Member == b.Member && a.Metadata == b.Metadata
}
