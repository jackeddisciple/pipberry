package sim

import (
	"fmt"
	"strconv"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// AdminConfig turns on the admin workload: every so often during the active
// phase the admin creates a topic, grows one, or changes its retention,
// through any agent, as the CLI does. Each new partition gets a producer.
type AdminConfig struct {
	// Every bounds the gap between actions. Zero turns the admin off.
	Every [2]time.Duration
	// Topics is the most topics the admin creates.
	Topics int
	// Partitions bounds a created topic and Grow the partitions one alter
	// adds, both rounded up to whole groups of CGSize.
	Partitions, Grow [2]int
	CGSize           int
	// Batches bounds each new partition's producer.
	Batches [2]int
	// Retention bounds the age a change sets.
	Retention [2]time.Duration
}

func (c AdminConfig) On() bool { return c.Every[1] > 0 }

// AdminRequest asks an agent's topic catalog: a topics.Create, Alter or
// Describe.
type AdminRequest struct{ Body any }

// Admin sends one request at a time and retries it, identical, until the
// catalog decides it.
type Admin struct {
	w      *World
	r      *Stream
	target string
	topics []*adminTopic
	// cur is the request in flight; tries counts its attempts.
	cur   *adminOp
	call  uint64
	tries int
	done  bool
}

// adminTopic is what the admin was told: the topic's settled shape.
type adminTopic struct {
	name        string
	partitions  uint32
	cgSize      uint32
	retentionMs int64
	created     bool
	// rev is the revision the admin last saw settled; alters build on it,
	// so a copy delivered late cannot undo a newer change.
	rev uint64
}

type adminOp struct {
	t    *adminTopic
	body any
	// apply records what an OK answer settled.
	apply func(*format.TopicRevision)
}

func newAdmin(w *World) *Admin {
	r := w.e.Stream("client/admin")
	return &Admin{w: w, r: r, target: w.cfg.Agents[r.IntN(len(w.cfg.Agents))]}
}

func (a *Admin) start() {
	cfg := a.w.cfg.Admin
	for at := a.r.Between(cfg.Every[0], cfg.Every[1]); at < a.w.cfg.Active; at += a.r.Between(cfg.Every[0], cfg.Every[1]) {
		a.w.During(at, a.act)
	}
}

// act starts the next action unless one is still in flight.
func (a *Admin) act() {
	if a.cur != nil {
		return
	}
	cfg := a.w.cfg.Admin
	var live []*adminTopic
	for _, t := range a.topics {
		if t.created {
			live = append(live, t)
		}
	}
	roll := a.r.IntN(100)
	switch {
	case len(a.topics) < cfg.Topics && (len(live) == 0 || roll < 40):
		a.create()
	case len(live) == 0:
	case roll < 70:
		a.grow(live[a.r.IntN(len(live))])
	default:
		a.retain(live[a.r.IntN(len(live))])
	}
}

func (a *Admin) create() {
	cfg := a.w.cfg.Admin
	t := &adminTopic{name: "events-" + strconv.Itoa(len(a.topics)), partitions: a.wholeGroups(cfg.Partitions), cgSize: uint32(max(cfg.CGSize, 1))}
	a.topics = append(a.topics, t)
	a.send(&adminOp{t: t, body: topics.Create{Name: t.name, Partitions: t.partitions, CGSize: t.cgSize}, apply: func(rev *format.TopicRevision) {
		t.created, t.retentionMs, t.rev = true, rev.RetentionMs, rev.Rev
		a.spawn(t, 0, rev.Partitions)
	}})
}

func (a *Admin) wholeGroups(bounds [2]int) uint32 {
	size := max(a.w.cfg.Admin.CGSize, 1)
	return uint32((between(a.r, bounds[0], bounds[1]) + size - 1) / size * size)
}

func (a *Admin) grow(t *adminTopic) {
	from := t.partitions
	to := min(from+a.wholeGroups(a.w.cfg.Admin.Grow), format.MaxPartitions)
	a.send(&adminOp{t: t, body: topics.Alter{Name: t.name, Partitions: &to, IfRev: t.rev}, apply: func(rev *format.TopicRevision) {
		t.partitions, t.rev = rev.Partitions, rev.Rev
		a.spawn(t, from, rev.Partitions)
	}})
}

func (a *Admin) retain(t *adminTopic) {
	ms := int64(a.r.Between(a.w.cfg.Admin.Retention[0], a.w.cfg.Admin.Retention[1]) / time.Millisecond)
	a.send(&adminOp{t: t, body: topics.Alter{Name: t.name, RetentionMs: &ms, IfRev: t.rev}, apply: func(rev *format.TopicRevision) {
		t.retentionMs, t.rev = rev.RetentionMs, rev.Rev
	}})
}

// spawn starts a producer on each new partition, so every new group opens
// and takes writes.
func (a *Admin) spawn(t *adminTopic, from, to uint32) {
	cfg := a.w.cfg.Admin
	for p := from; p < to; p++ {
		name := clientName("producer-"+t.name, int(p))
		pr := newProducer(a.w, name, format.PartitionRef{Topic: t.name, Partition: p}, between(a.r, cfg.Batches[0], cfg.Batches[1]))
		a.w.producers = append(a.w.producers, pr)
		pr.start()
	}
}

func (a *Admin) send(op *adminOp) {
	a.cur = op
	a.w.tr.Line("admin", "admin.send").S("op", fmt.Sprintf("%T", op.body)).S("topic", op.t.name).S("agent", a.target).End()
	a.call = a.w.call("admin", a.target, AdminRequest{Body: op.body}, a.reply, a.lost)
}

func (a *Admin) reply(call uint64, from string, body any) {
	if call != a.call {
		return
	}
	a.call = 0
	res := body.(topics.Result)
	a.w.tr.Line("admin", "admin.reply").S("agent", from).S("outcome", res.Outcome.String()).S("topic", a.cur.t.name).End()
	switch res.Outcome {
	case topics.OK:
		op := a.cur
		a.cur, a.tries = nil, 0
		op.apply(res.Topic)
		a.settle()
	case topics.Unavailable, topics.Unknown:
		a.retry()
	default:
		a.w.violate("TOPIC", fmt.Sprintf("admin: %s answered %v for %T on %s: %s", from, res.Outcome, a.cur.body, a.cur.t.name, res.Reason))
		a.cur = nil
		a.settle()
	}
}

func (a *Admin) lost(call uint64) {
	if call != a.call {
		return
	}
	a.call = 0
	a.target = a.w.nextAgent(a.target)
	a.retry()
}

func (a *Admin) retry() {
	a.tries++
	a.w.s.After(backoff(a.r, a.tries-1), func() {
		if a.cur != nil && a.call == 0 {
			a.send(a.cur)
		}
	})
}

// settle marks the admin done once the active phase is over and nothing
// is in flight.
func (a *Admin) settle() {
	if a.w.quiet && a.cur == nil {
		a.done = true
	}
}

// liveTopics are the admin's topics as it last saw them settled.
func (a *Admin) liveTopics() []Topic {
	var out []Topic
	for _, t := range a.topics {
		if t.created {
			out = append(out, Topic{Name: t.name, Partitions: t.partitions, CGSize: t.cgSize})
		}
	}
	return out
}

// checkTopics compares each topic's revision chain in the final bucket
// with what the admin was told: revisions are contiguous, partitions only
// grow, and the newest revision holds the last shape the admin settled.
func (c *checker) checkTopics() {
	if c.w.admin == nil {
		return
	}
	for _, t := range c.w.admin.topics {
		var last *format.TopicRevision
		for rev := uint64(1); ; rev++ {
			raw, ok := c.b[format.TopicRevisionKey(t.name, rev)]
			if !ok {
				break
			}
			r, err := format.DecodeTopicRevision(raw)
			switch {
			case err != nil:
				c.fail("TOPIC", "%s revision %d: %v", t.name, rev, err)
				return
			case r.Rev != rev:
				c.fail("TOPIC", "%s revision %d holds revision %d", t.name, rev, r.Rev)
			case last != nil && (r.Partitions < last.Partitions || r.TopicID != last.TopicID || r.CGSize != last.CGSize):
				c.fail("TOPIC", "%s revision %d does not follow revision %d", t.name, rev, last.Rev)
			}
			last = r
		}
		switch {
		case !t.created && last == nil:
		case last == nil:
			c.fail("TOPIC", "%s was created and has no revision", t.name)
		case t.created && (last.Partitions != t.partitions || last.CGSize != t.cgSize || last.RetentionMs != t.retentionMs):
			c.fail("TOPIC", "%s ends at %d partitions of %d and retention %d ms, the admin settled %d of %d and %d ms", t.name, last.Partitions, last.CGSize, last.RetentionMs, t.partitions, t.cgSize, t.retentionMs)
		}
	}
}
