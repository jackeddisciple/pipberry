package inspect

import (
	"slices"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/trace"
)

const none = -1

// ref is a number one of an agent's machines gave a request, a timer or a
// question, or was given by who asked it.
type ref struct {
	machine string
	n       int64
}

// lane is what an agent or a client has at hand.
type lane struct {
	// A turn is what it does about one event, at one instant. begun is that
	// event, and doing the newest effect that the next line may carry out.
	at                   int64
	begun, doing, opened int
	asking               *ref

	timers, heard, asked map[ref]int
	starts, orders       map[string]int
	told                 map[string]int // the newest answer, by question and group
	// Two queues: machines are asked and answered in order.
	asks, passing         []int
	deleted               int
	crashed, paused, pass int
	booting               int
}

func newLane() *lane {
	return &lane{
		begun: none, doing: none, opened: none, deleted: none, crashed: none, paused: none, pass: none, booting: none,
		timers: map[ref]int{}, heard: map[ref]int{}, asked: map[ref]int{}, starts: map[string]int{}, orders: map[string]int{}, told: map[string]int{},
	}
}

func (l *lane) begin(i int) { l.begun, l.doing, l.opened = i, none, none }

type chains struct {
	events []trace.Event
	from   [][]int
	lanes  map[string]*lane
	// reqs is the newest of a store request's send, fault and apply, and who
	// the machine that made it.
	reqs map[int64]int
	who  map[int64]*ref
	// wrote is the last write of a key, or its delete.
	wrote map[string]int
	// msgs is a message's send, and its copy once the first has arrived.
	msgs, copies map[int64]int
	// answers leads from a machine's reply to the request it answers, passed
	// from a request to the reply that made the agent pass it on, and client
	// from a request to the client that hears the end of it.
	answers, passed map[int]int
	client          map[int]string
	// turnedAway holds the answers clients got without a machine's.
	turnedAway []int
	// leaving is the operator's last order to an agent to leave, policy leads
	// from a trim to the retention that may have ordered it, and opened from
	// a request to when its group had last opened.
	leaving        map[string]int
	policy, opened map[int]int
}

// causes says for each event which others it follows from. Requests,
// messages, timers and questions carry numbers that tell, and what a request
// finds in the store was put there by the last write of its key. The rest is
// known because an agent does one thing at a time: what it writes down until
// its next event is what it did about the last. What is not certain is left
// out.
func causes(events []trace.Event) [][]int {
	c := &chains{
		events: events, from: make([][]int, len(events)), lanes: map[string]*lane{},
		reqs: map[int64]int{}, who: map[int64]*ref{}, wrote: map[string]int{}, msgs: map[int64]int{}, copies: map[int64]int{},
		answers: map[int]int{}, passed: map[int]int{}, client: map[int]string{}, leaving: map[string]int{}, policy: map[int]int{}, opened: map[int]int{},
	}
	for i := range events {
		c.add(i)
	}
	c.deliver()
	return c.from
}

func (c *chains) follow(i, cause int) {
	if cause != none && cause != i && !slices.Contains(c.from[i], cause) {
		c.from[i] = append(c.from[i], cause)
	}
}

func at[K comparable](m map[K]int, k K) int {
	if i, ok := m[k]; ok {
		return i
	}
	return none
}

// just is the event right before i if it is one of kinds, on the same lane
// at the same instant.
func (c *chains) just(i int, kinds ...string) int {
	if i > 0 && c.events[i-1].NS == c.events[i].NS && c.events[i-1].Lane == c.events[i].Lane && slices.Contains(kinds, c.events[i-1].Ev) {
		return i - 1
	}
	return none
}

func (c *chains) lane(name string) *lane {
	l := c.lanes[name]
	if l == nil {
		l = newLane()
		c.lanes[name] = l
	}
	return l
}

func (c *chains) add(i int) {
	e := &c.events[i]
	l := c.lane(e.Lane)
	if l.at != e.NS {
		l.at = e.NS
		l.begin(none)
	}
	n, m := e.Int("n"), e.Int("m")
	switch e.Ev {
	case "handle":
		c.handle(i, l)
	case "effect":
		c.effect(i, l)
	case "gc.delete":
		c.follow(i, l.begun)
		l.doing, l.asking = i, nil
	case "store.send":
		c.follow(i, l.doing)
		c.reqs[n], c.who[n] = i, l.asking
	case "store.refused":
		c.follow(i, l.doing)
		if l.asking != nil {
			l.heard[*l.asking] = i
		}
	case "fault", "apply":
		c.follow(i, at(c.reqs, n))
		c.reqs[n] = i
		if e.Ev == "apply" {
			c.finds(i)
		}
	case "record", "late":
		c.follow(i, c.just(i, "apply", "record"))
	case "store.reply", "store.timeout":
		c.follow(i, at(c.reqs, n))
		if who := c.who[n]; who != nil {
			l.heard[*who] = i
		} else {
			l.deleted = i
		}
	case "net.send":
		c.msgs[m] = i
		switch {
		case e.Str("kind") != "reply":
			c.follow(i, c.just(i, "admin.send"))
		case c.carriedOut(i, l):
			c.client[c.question(c.from[i][len(c.from[i])-1])] = e.Str("to")
		default:
			c.follow(i, l.opened)
			if k := slices.IndexFunc(l.passing, func(reply int) bool { return c.settles(reply, "topics.Create", "topics.Alter") }); k >= 0 && e.Str("to") == trace.LaneAdmin {
				c.follow(i, l.passing[k])
				c.client[c.answers[l.passing[k]]] = trace.LaneAdmin
				l.passing = slices.Delete(l.passing, k, k+1)
			} else {
				c.turnedAway = append(c.turnedAway, i)
			}
		}
	case "net.dup":
		c.follow(i, at(c.msgs, m))
		c.copies[m] = i
	case "net.drop":
		c.follow(i, at(c.msgs, m))
	case "net.recv":
		c.follow(i, at(c.msgs, m))
		if again, ok := c.copies[m]; ok {
			c.msgs[m] = again
		}
		l.begin(i)
	case "violation":
		c.violation(i)
	case "leave", "roll":
		c.leaving[e.Str("agent")] = i
	case "crash":
		c.follow(i, c.just(i, "death"))
		if left := at(l.told, "liveness.Leave "); left != none && c.events[left].NS == e.NS {
			c.follow(i, left)
		}
		*l = *newLane()
		l.at, l.crashed = e.NS, i
	case "restart":
		c.follow(i, l.crashed)
		l.booting = i
	case "pause":
		l.paused = i
	case "resume":
		c.follow(i, l.paused)
	case "gc.pass":
		l.pass = i
	case "order":
		c.follow(i, l.begun)
		l.orders[e.Str("cg")] = i
	case "group.open", "retention", "gc.prune":
		if !c.carriedOut(i, l) {
			c.follow(i, l.begun)
		} else if trim := c.answers[c.from[i][len(c.from[i])-1]]; e.Ev == "retention" && trim != none {
			c.follow(trim, at(c.policy, trim))
			c.passed[trim] = at(c.policy, trim)
		}
		if e.Ev == "group.open" {
			l.opened = i
		}
	case "ack", "read", "client.skip", "ownership", "trim", "admin.reply", "offsets.loaded", "offsets.commit", "offsets.raced",
		"producer.done", "producer.rate", "consumer.done", "member.done", "member.crash":
		c.follow(i, l.begun)
	}
	c.follow(i, c.just(i, "buggify"))
}

// finds links what a request finds in the store to the last write of its key.
func (c *chains) finds(i int) {
	e := &c.events[i]
	op, outcome := e.Str("op"), e.Str("outcome")
	if outcome == "precondition_failed" || outcome == "not_found" || op != "put" && outcome == "ok" {
		c.follow(i, at(c.wrote, e.Str("key")))
	}
	if (op == "put" || op == "delete") && outcome == "ok" {
		c.wrote[e.Str("key")] = i
	}
}

// carriedOut links i to the machine's reply that it carries out, if it does.
func (c *chains) carriedOut(i int, l *lane) bool {
	last := len(l.passing) - 1
	if last < 0 || l.passing[last] != l.doing {
		return false
	}
	c.follow(i, l.doing)
	l.passing, l.doing = l.passing[:last], none
	return true
}

// settles says whether a reply answers a request of one of these kinds.
func (c *chains) settles(reply int, bodies ...string) bool {
	q := at(c.answers, reply)
	return q != none && slices.Contains(bodies, c.events[q].Str("body"))
}

// question walks from a reply to the request of a client that it settles:
// an agent may ask several of its machines in turn.
func (c *chains) question(reply int) int {
	for {
		q := at(c.answers, reply)
		if q == none || at(c.passed, q) == none {
			return q
		}
		reply = c.passed[q]
	}
}

func (c *chains) effect(i int, l *lane) {
	e := &c.events[i]
	who := ref{e.Str("machine"), e.Int("id")}
	l.doing = i
	switch e.Str("eff") {
	case "timer":
		l.timers[who] = i
		if l.begun != none && c.events[l.begun].Str("ev") == "timer" {
			return // A clock that ticks on is nobody's doing.
		}
	case "reply":
		q := at(l.asked, ref{who.machine, e.Int("to")})
		c.follow(i, q)
		c.answers[i] = q
		if q != none {
			_, cg, _ := strings.Cut(who.machine, "/")
			l.told[c.events[q].Str("body")+" "+cg] = i
		}
		if q != none && at(c.passed, q) != none && c.events[c.passed[q]].Str("eff") == "ask" {
			ask := &c.events[c.passed[q]]
			l.heard[ref{ask.Str("machine"), ask.Int("id")}] = i
		} else {
			l.passing = append(l.passing, i)
		}
	case "ask":
		l.asks = append(l.asks, i)
	default:
		l.asking = &who
	}
	c.follow(i, l.begun)
}

func (c *chains) handle(i int, l *lane) {
	e := &c.events[i]
	who := ref{e.Str("machine"), e.Int("id")}
	kind, cg, _ := strings.Cut(who.machine, "/")
	first := e.Str("ev") == "request" && e.Str("body") == "writer.Describe" && e.Int("from") == 1
	if e.Str("ev") != "start" && !first {
		l.booting = none
	}
	switch e.Str("ev") {
	case "start":
		switch o := at(l.orders, cg); {
		case e.Lane == trace.LaneGC:
			c.follow(i, l.pass)
		case l.booting != none:
			c.follow(i, l.booting)
		case o > at(l.starts, who.machine) && (kind == "writer" || kind == "reader"):
			c.follow(i, o)
		}
		l.starts[who.machine] = i
	case "store":
		if heard := at(l.heard, who); heard != none {
			c.follow(i, heard)
		} else {
			c.follow(i, l.deleted)
		}
	case "timer":
		c.follow(i, at(l.timers, who))
	case "answer":
		c.follow(i, at(l.heard, who))
	case "request":
		l.asked[ref{who.machine, e.Int("from")}] = i
		switch by := c.passedOn(e, l, cg); {
		case first:
			c.follow(i, at(l.starts, who.machine))
		case e.Lane == trace.LaneGC:
			c.follow(i, l.pass)
		case e.Str("body") == "reader.Retain":
			c.follow(i, at(l.told, "writer.Describe "+cg))
		case e.Str("body") == "writer.Trim":
			c.policy[i] = at(l.told, "reader.Retain "+cg)
		case e.Str("body") == "liveness.Leave":
			c.follow(i, at(c.leaving, e.Lane))
		case by != none:
			c.follow(i, by)
			c.passed[i] = by
		}
	}
	l.begin(i)
}

// after says which question's answer makes an agent ask another.
var after = map[string][]string{
	"reader.Acked":    {"writer.Produce"},
	"liveness.Locate": {"writer.Produce"},
	"writer.TakeOver": {"liveness.Locate"},
	"writer.Produce":  {"writer.TakeOver"},
	"liveness.Done":   {"writer.TakeOver", "writer.HandOff"},
	"offsets.Commit":  {"reader.Reach"},
}

// passedOn finds what made an agent ask a machine for e: another machine, the
// answer it had from one, or an order of liveness.
func (c *chains) passedOn(e *trace.Event, l *lane, cg string) int {
	body := e.Str("body")
	if strings.HasPrefix(body, "packer.") {
		if len(l.asks) == 0 {
			return none
		}
		ask := l.asks[0]
		l.asks = l.asks[1:]
		return ask
	}
	for k, reply := range l.passing {
		if c.settles(reply, after[body]...) {
			l.passing = slices.Delete(l.passing, k, k+1)
			return reply
		}
	}
	if o := at(l.orders, cg); o != none && (body == "writer.TakeOver" && c.events[o].Str("action") == "take" || body == "writer.HandOff" && c.events[o].Str("action") == "hand") {
		delete(l.orders, cg)
		return o
	}
	return none
}

// brings is the kind of message a client's request comes in.
func brings(body string) string {
	switch body {
	case "writer.Produce":
		return "produce"
	case "reader.Fetch":
		return "fetch"
	case "writer.TakeOver", "writer.HandOff":
		return "ownership"
	case "writer.Trim":
		return "trim"
	case "reader.Reach", "offsets.Commit":
		return "commit_offset"
	case "offsets.Read":
		return "fetch_offset"
	case "topics.Create", "topics.Alter":
		return "admin"
	}
	return ""
}

type mail struct{ agent, client, kind string }

// deliver links requests to the messages they came in. Neither says so, but
// an agent takes a client's messages in order, and its answer says whose
// request it was.
func (c *chains) deliver() {
	waiting := map[mail][]int{}
	take := func(k mail) int {
		if len(waiting[k]) == 0 {
			return none
		}
		i := waiting[k][0]
		waiting[k] = waiting[k][1:]
		return i
	}
	opened, down := map[string]int{}, map[string]bool{}
	unanswered := map[string][]int{}
	for i := range c.events {
		e := &c.events[i]
		switch e.Ev {
		case "net.recv":
			sent := i
			for len(c.from[sent]) > 0 && c.events[sent].Ev != "net.send" {
				sent = c.from[sent][0]
			}
			if down[e.Lane] || c.events[sent].Ev != "net.send" {
				continue
			}
			if kind := c.events[sent].Str("kind"); kind != "reply" {
				k := mail{e.Lane, e.Str("from"), kind}
				waiting[k] = append(waiting[k], i)
			}
		case "restart":
			down[e.Lane] = false
		case "crash":
			down[e.Lane] = true
			c.leftOver(e.Lane, unanswered[e.Lane], waiting)
			delete(unanswered, e.Lane)
			for k := range waiting {
				if k.agent == e.Lane {
					delete(waiting, k)
				}
			}
		case "net.send":
			if _, away := slices.BinarySearch(c.turnedAway, i); away {
				c.follow(i, c.oldest(waiting, e.Lane, e.Str("to"), take))
			}
		case "group.open":
			opened[e.Lane+"/"+e.Str("cg")] = i
		case "handle":
			kind := brings(e.Str("body"))
			if e.Str("ev") != "request" || kind == "" || at(c.passed, i) != none {
				continue
			}
			_, cg, _ := strings.Cut(e.Str("machine"), "/")
			c.opened[i] = at(opened, e.Lane+"/"+cg)
			client, ok := c.client[i]
			if !ok {
				unanswered[e.Lane] = append(unanswered[e.Lane], i)
				continue
			}
			c.arrive(i, take(mail{e.Lane, client, kind}))
		}
	}
	for agent, requests := range unanswered {
		c.leftOver(agent, requests, waiting)
	}
	c.openings()
}

// oldest takes the message that has waited longest of those a client sent.
func (c *chains) oldest(waiting map[mail][]int, agent, client string, take func(mail) int) int {
	best, first := mail{}, none
	for k, q := range waiting {
		if k.agent == agent && k.client == client && len(q) > 0 && (first == none || q[0] < first) {
			best, first = k, q[0]
		}
	}
	if first == none {
		return none
	}
	return take(best)
}

// arrive links a request to its message, and to the opening of its group if
// it had to wait for that.
func (c *chains) arrive(i, message int) {
	c.follow(i, message)
	if message != none && c.opened[i] > message {
		c.follow(i, c.opened[i])
	}
}

// leftOver links requests that an agent did not live to answer, if only one
// thing can have brought them.
func (c *chains) leftOver(agent string, requests []int, waiting map[mail][]int) {
	for _, i := range requests {
		var from mail
		var found []int
		for k, q := range waiting {
			if k.agent != agent || k.kind != brings(c.events[i].Str("body")) {
				continue
			}
			for _, r := range q {
				if r < i {
					from, found = k, append(found, r)
				}
			}
		}
		policy := at(c.policy, i)
		switch {
		case len(found) == 0:
			c.follow(i, policy)
		case len(found) == 1 && (policy == none || found[0] == i-1):
			c.arrive(i, found[0])
			waiting[from] = slices.DeleteFunc(waiting[from], func(r int) bool { return r == found[0] })
		}
	}
}

// openings links the start of a group's machines to the first message for
// the group, if that came before.
func (c *chains) openings() {
	type key struct{ agent, cg string }
	starts := map[key][]int{}
	for i := range c.events {
		e := &c.events[i]
		if e.Ev != "handle" {
			continue
		}
		kind, cg, _ := strings.Cut(e.Str("machine"), "/")
		if kind != "writer" && kind != "reader" {
			continue
		}
		k := key{e.Lane, cg}
		if e.Str("ev") == "start" {
			if len(c.from[i]) == 0 {
				starts[k] = append(starts[k], i)
			}
			continue
		}
		if brings(e.Str("body")) == "" || len(c.from[i]) == 0 || c.events[c.from[i][0]].Ev != "net.recv" {
			continue
		}
		for _, s := range starts[k] {
			if c.from[i][0] < s {
				c.follow(s, c.from[i][0])
			}
		}
		delete(starts, k)
	}
}

// violation links a violation to what broke the invariant: the line before
// it, or the delete after it, which is checked before it is carried out. A
// check at the end of a run speaks of something else than its last line.
func (c *chains) violation(i int) {
	e, detail := &c.events[i], c.events[i].Str("detail")
	if next := i + 1; next < len(c.events) && c.events[next].NS == e.NS && c.events[next].Ev == "apply" && c.events[next].Str("op") == "delete" {
		c.follow(i, next)
		return
	}
	for j := i - 1; j >= 0; j-- {
		b := &c.events[j]
		switch {
		case e.Str("inv") == "ALERT":
			if b.Str("eff") == "alert" && strings.HasPrefix(detail, b.Lane+" "+b.Str("machine")+" raised "+b.Str("code")) {
				c.follow(i, j)
				return
			}
		case b.NS != e.NS:
			return
		case b.Ev != "violation":
			key := b.Str("key")
			group, _, _ := strings.Cut(strings.TrimPrefix(key, "groups/"), "/")
			for _, name := range []string{b.Lane, b.Str("agent"), b.Str("cg"), key, group} {
				if name != "" && strings.Contains(detail, name) {
					c.follow(i, j)
					break
				}
			}
			return
		}
	}
}
