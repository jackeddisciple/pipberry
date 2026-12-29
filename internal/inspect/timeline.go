// Package inspect turns a run's trace into a timeline a person can read:
// one lane per node, client and the store, each request folded into the
// moments that matter, and the point where the run broke an invariant.
package inspect

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/trace"
)

// Class is what an entry is about, for marks, colors and filters.
type Class string

const (
	Violation Class = "violation"
	Epoch     Class = "epoch"
	Commit    Class = "commit"
	Write     Class = "write"
	Lookup    Class = "lookup"
	Ack       Class = "ack"
	Fetch     Class = "read"
	Fault     Class = "fault"
	Node      Class = "node"
	Message   Class = "message"
	Step      Class = "step"
)

// Entry is one thing that happened on one lane.
type Entry struct {
	At    time.Duration
	Lane  string
	Class Class
	Text  string
	// Detail entries are routine, and hidden unless asked for.
	Detail bool
	// Line is the entry's line in the trace, from 1.
	Line int
	// From holds the lines of the entries that led to this one.
	From []int
	// covers is how many lines of the trace it stands for.
	covers int
}

var uniquePart = regexp.MustCompile(`…[0-9A-Z]+`)

// Key identifies an entry across runs: no time, and no random IDs.
func (e *Entry) Key() string { return e.Lane + "|" + uniquePart.ReplaceAllString(e.Text, "") }

// Fact is a line of the summary above a timeline.
type Fact struct{ Name, Text string }

type Timeline struct {
	Title   string
	Facts   []Fact
	Lanes   []string
	Entries []Entry
	// Lines is how long the trace is.
	Lines  int
	events []trace.Event
}

// OfBundle is the timeline of the run a bundle holds.
func OfBundle(b *bundle.Bundle) (*Timeline, error) {
	events, err := trace.Parse(b.Trace)
	if err != nil {
		return nil, fmt.Errorf("bundle %s: %w", b.Manifest.ID, err)
	}
	t := OfTrace(events)
	m := b.Manifest
	t.Title = fmt.Sprintf("%s %s seed %s", m.Scenario.ID, m.Scenario.Name, m.Seed)
	run := t.Title
	if m.Plant != "" {
		run += ", plant " + m.Plant
	}
	t.Facts = append(t.Facts, Fact{"bundle", m.ID}, Fact{"run", run})
	if v := m.Violation; v != nil {
		t.Facts = append(t.Facts, Fact{"violation", fmt.Sprintf("%s at event %d, %v: %s", v.Invariant, v.AtEvent, time.Duration(v.VirtualMs)*time.Millisecond, v.Detail)})
		t.mark(v)
	}
	size := fmt.Sprintf("%d events over %v", m.Events, time.Duration(m.VirtualMs)*time.Millisecond)
	if s := m.Minimized; s != nil {
		size += fmt.Sprintf(", %s, minimized from %d events", count(int64(s.Faults), "fault"), s.FromEvents)
	}
	t.Facts = append(t.Facts, Fact{"size", size})
	if m.Note != "" {
		t.Facts = append(t.Facts, Fact{"note", m.Note})
	}
	return t, nil
}

// mark puts the bundle's violation on the timeline if the trace does not
// hold it: those a run's history shows are found once the run is over.
func (t *Timeline) mark(v *bundle.Violation) {
	for i := range t.Entries {
		if e := &t.Entries[i]; e.Class == Violation && strings.HasPrefix(e.Text, v.Invariant+" ") {
			return
		}
	}
	at := time.Duration(v.VirtualMs) * time.Millisecond
	i := len(t.Entries)
	for i > 0 && t.Entries[i-1].At.Truncate(time.Millisecond) > at {
		i--
	}
	e := Entry{At: at, Lane: trace.LaneCheck, Class: Violation, Text: v.Invariant + " " + v.Detail}
	if i > 0 {
		last := &t.Entries[i-1]
		e.At, e.Line = max(at, last.At), last.Line
		e.From = told(t.Entries[:i], v.Detail)
	}
	t.Entries = slices.Insert(t.Entries, i, e)
	t.Lanes = lanes(t.Entries)
}

var (
	partOf  = regexp.MustCompile(` ([^ ]+/\d+)\b`)
	earlier = regexp.MustCompile(`, after (\S+) was (?:given offsets (\d+\.\.\d+)|told it ends at (\d+))$`)
)

// told finds the answers that a finding of the history is about: the last of
// the client it names first, and an earlier one that it cannot be true after.
func told(entries []Entry, detail string) []int {
	part := partOf.FindStringSubmatch(detail)
	if part == nil {
		return nil
	}
	var from []int
	find := func(client string, says ...string) {
		for i := range slices.Backward(entries) {
			e := &entries[i]
			if e.Lane == client && (e.Class == Ack || e.Class == Fetch) && !slices.ContainsFunc(says, func(s string) bool { return !strings.Contains(e.Text, s) }) {
				from = append(from, e.Line)
				return
			}
		}
	}
	client, _, _ := strings.Cut(detail, " ")
	find(strings.TrimSuffix(client, ","), " "+part[1]+" ")
	switch m := earlier.FindStringSubmatch(detail); {
	case m == nil:
	case m[2] != "":
		find(m[1], " "+part[1]+" offsets "+m[2]+",")
	default:
		find(m[1], " "+part[1]+" ", ", end "+m[3]+",")
	}
	return from
}

// asked is one store request, gathered from all its lines.
type asked struct {
	lane, op, key string
	applied       string
	told          string
	appliedAt     int
	gaveUpAt      int
}

func (a *asked) what() string { return a.op + " " + name(a.key) }

// OfTrace is the timeline of a trace.
func OfTrace(events []trace.Event) *Timeline {
	reqs, msgs := map[int64]*asked{}, map[int64]string{}
	splits := map[int64]bool{}
	for i := range events {
		e := &events[i]
		n := e.Int("n")
		switch e.Ev {
		case "store.send":
			reqs[n] = &asked{lane: e.Lane, op: e.Str("op"), key: e.Str("key")}
		case "apply":
			if r := reqs[n]; r != nil {
				r.applied, r.appliedAt = e.Str("outcome"), i+1
			}
		case "store.reply":
			if r := reqs[n]; r != nil {
				r.told = e.Str("outcome")
			}
		case "store.timeout":
			if r := reqs[n]; r != nil {
				r.gaveUpAt = i + 1
			}
		case "net.send":
			msgs[e.Int("m")] = e.Str("kind")
		case "split":
			splits[e.NS] = true
		}
	}
	t := &Timeline{Lines: len(events), events: events}
	from := causes(events)
	line := make([]int, len(events))
	for i := 0; i < len(events); i++ {
		e := &events[i]
		line[i] = i + 1
		out := Entry{At: e.At(), Lane: e.Lane, Line: i + 1, Class: Step, covers: 1}
		switch e.Ev {
		case "apply":
			r := reqs[e.Int("n")]
			if r == nil {
				r = &asked{lane: "someone", op: e.Str("op"), key: e.Str("key"), applied: e.Str("outcome"), appliedAt: i + 1}
			}
			out.Class = Write
			if r.op == "get" || r.op == "list" {
				out.Class, out.Detail = Lookup, true
			}
			out.Text = fmt.Sprintf("%s %s: %s", r.lane, r.what(), r.applied)
			if i+1 < len(events) && events[i+1].Ev == "record" {
				i++
				line[i], out.covers = i, 2
				out.Class, out.Text = Commit, out.Text+", "+landed(&events[i])
				if events[i].Str("kind") == string(format.KindEpochChange) {
					out.Class = Epoch
				}
			}
			switch {
			case r.gaveUpAt > 0 && r.gaveUpAt < r.appliedAt:
				out.Text += ", after its sender gave up"
			case r.gaveUpAt > 0:
				out.Text += ", and the answer is lost"
			case r.told != "" && r.told != r.applied:
				out.Text += ", but its sender hears " + r.told
			}
		case "store.timeout":
			out.Class, out.Text = Fault, "gives up waiting"
			if r := reqs[e.Int("n")]; r != nil {
				out.Text += " on its " + r.what()
			}
		case "store.send":
			out.Detail, out.Text = true, "sends "+reqs[e.Int("n")].what()
		case "store.reply":
			out.Detail, out.Text = true, "hears "+e.Str("outcome")
			if r := reqs[e.Int("n")]; r != nil {
				out.Text += " for its " + r.what()
			}
		case "fault":
			out.Class, out.Text = Fault, e.Str("kind")
			if r := reqs[e.Int("n")]; r != nil {
				out.Text += fmt.Sprintf(" hits %s's %s", r.lane, r.what())
			}
		case "net.drop":
			out.Class, out.Text = Fault, fmt.Sprintf("its %s to %s is lost (%s)", msgs[e.Int("m")], e.Str("to"), e.Str("reason"))
		case "net.dup":
			out.Class, out.Text = Fault, fmt.Sprintf("its %s to %s goes out twice", msgs[e.Int("m")], e.Str("to"))
		case "net.send":
			out.Class, out.Detail, out.Text = Message, true, fmt.Sprintf("sends %s to %s", e.Str("kind"), e.Str("to"))
		case "net.recv":
			out.Class, out.Detail, out.Text = Message, true, fmt.Sprintf("gets %s from %s", msgs[e.Int("m")], e.Str("from"))
		case "partition":
			out.Class, out.Detail = Fault, splits[e.NS]
			out.Text = fmt.Sprintf("cuts %s off from %s", e.Str("from"), e.Str("to"))
			if e.Str("one_way") == "true" {
				out.Text += ", one way"
			}
		default:
			out.Class, out.Text, out.Detail = plain(e)
		}
		t.Entries = append(t.Entries, out)
	}
	for k := range t.Entries {
		e := &t.Entries[k]
		for _, i := range from[e.Line-1] {
			e.From = append(e.From, line[i])
		}
	}
	t.Lanes = lanes(t.Entries)
	return t
}

func count(n int64, what string) string {
	if n == 1 {
		return "1 " + what
	}
	if what == "batch" {
		what = "batche"
	}
	return fmt.Sprintf("%d %ss", n, what)
}

// landed says what a chain record holds.
func landed(e *trace.Event) string {
	switch kind := e.Str("kind"); format.Kind(kind) {
	case format.KindAppend:
		return fmt.Sprintf("%s at epoch %d", count(e.Int("records"), "record"), e.Int("epoch"))
	case format.KindEpochChange:
		return fmt.Sprintf("epoch %d begins, %s owns it", e.Int("epoch"), e.Str("agent"))
	default:
		return fmt.Sprintf("%s at epoch %d", kind, e.Int("epoch"))
	}
}

// plain words an event that stands on its own. An event it does not know,
// from a newer trace, reads as its trace line.
func plain(e *trace.Event) (Class, string, bool) {
	f := func(class Class, format string, args ...any) (Class, string, bool) {
		return class, fmt.Sprintf(format, args...), false
	}
	detail := func(class Class, format string, args ...any) (Class, string, bool) {
		return class, fmt.Sprintf(format, args...), true
	}
	span := func(key string) time.Duration { return time.Duration(e.Int(key)) }
	switch e.Ev {
	case "ack":
		return f(Ack, "batch %d is committed: %s offsets %d..%d, says %s", e.Int("seq"), e.Str("part"), e.Int("first"), e.Int("last"), e.Str("agent"))
	case "read":
		text := fmt.Sprintf("%s read of %s at %d: %s, end %d, says %s", e.Str("mode"), e.Str("part"), e.Int("first"), count(e.Int("records"), "record"), e.Int("end"), e.Str("agent"))
		return Fetch, text, e.Int("records") == 0 && e.Str("mode") == "cached"
	case "violation":
		return f(Violation, "%s %s", e.Str("inv"), e.Str("detail"))
	case "record":
		return f(Commit, "%s record %d lands, %s", e.Str("cg"), e.Int("gen"), landed(e))
	case "group.open":
		text := fmt.Sprintf("opens %s: %s at record %d, epoch %d", e.Str("cg"), e.Str("phase"), e.Int("head"), e.Int("epoch"))
		if o := e.Str("owner"); o != "" && o != e.Lane {
			text += ", owned by " + o
		}
		return f(Node, "%s", text)
	case "crash":
		return f(Node, "crashes")
	case "death":
		return f(Node, "dies for good")
	case "order":
		text := fmt.Sprintf("liveness orders %s of %s", e.Str("action"), e.Str("cg"))
		if e.Has("to") {
			text += " to " + e.Str("to")
		}
		return f(Node, "%s", text)
	case "restart":
		return f(Node, "restarts")
	case "pause":
		return f(Node, "pauses")
	case "resume":
		return f(Node, "runs again")
	case "slow":
		if e.Int("factor") <= 1 {
			return detail(Node, "runs at full speed")
		}
		return f(Node, "runs %d times slower", e.Int("factor"))
	case "drift":
		return f(Node, "clock drifts by %s ppm", e.Str("ppm"))
	case "jump":
		return f(Node, "clock jumps by %v", span("by"))
	case "buggify":
		return f(Fault, "rare path %s", e.Str("site"))
	case "effect":
		if e.Str("eff") == "alert" {
			return f(Fault, "%s alerts %s: %s", e.Str("machine"), e.Str("code"), e.Str("reason"))
		}
		text := e.Str("machine") + " asks for " + e.Str("eff")
		switch {
		case e.Str("eff") == "ask":
			text = e.Str("machine") + " passes on " + e.Str("body")
		case e.Has("key"):
			text += " " + name(e.Str("key"))
		case e.Has("prefix"):
			text += " " + e.Str("prefix")
		case e.Has("after"):
			text += fmt.Sprintf(" in %v", span("after"))
		case e.Has("body"):
			text += " " + e.Str("body")
		}
		return detail(Step, "%s", text)
	case "handle":
		text := e.Str("machine") + " handles " + e.Str("ev")
		for _, k := range []string{"outcome", "body"} {
			if e.Has(k) {
				text += " " + e.Str(k)
			}
		}
		return detail(Step, "%s", text)
	case "store.refused":
		return f(Fault, "its request budget refuses a request: %s", e.Str("outcome"))
	case "store.unsupported":
		return f(Node, "refuses to start: %s", e.Str("why"))
	case "quorum":
		if e.Str("state") == "lost" {
			return f(Fault, "loses its quorum")
		}
		return f(Fault, "has its quorum back")
	case "half_open":
		return f(Fault, "loses everything %s sends %s", e.Str("from"), e.Str("to"))
	case "split":
		return f(Fault, "splits %s from %s", e.Str("a"), e.Str("b"))
	case "heal":
		return f(Node, "heals")
	case "quiet":
		return f(Node, "faults stop, and whatever is down restarts")
	case "producer.done":
		if e.Str("why") == "done" {
			return f(Step, "is done, %s acknowledged", count(e.Int("acked"), "batch"))
		}
		return f(Step, "stops, %s, %s acknowledged", e.Str("why"), count(e.Int("acked"), "batch"))
	case "producer.rate":
		return detail(Step, "sends at a %s rate", e.Str("mode"))
	case "consumer.done":
		return f(Step, "is done at offset %d", e.Int("next"))
	case "member.crash":
		return f(Node, "crashes at offset %d", e.Int("next"))
	case "member.done":
		return f(Step, "is done at offset %d, %d committed", e.Int("next"), e.Int("committed"))
	case "offsets.loaded":
		return detail(Step, "loads offset %d, generation %d", e.Int("offset"), e.Int("gen"))
	case "offsets.commit":
		return f(Ack, "commits offset %d as generation %d", e.Int("offset"), e.Int("gen"))
	case "offsets.raced":
		return f(Step, "finds generation %d taken", e.Int("gen"))
	case "ownership":
		text := fmt.Sprintf("%s answers %s", e.Str("agent"), e.Str("code"))
		if e.Str("owner") != "" {
			text += fmt.Sprintf(": %s owns epoch %d", e.Str("owner"), e.Int("epoch"))
		}
		return f(Step, "%s", text)
	case "trim":
		if e.Str("code") != "OK" {
			return f(Step, "%s answers %s to a trim of %s", e.Str("agent"), e.Str("code"), e.Str("part"))
		}
		return f(Step, "%s starts %s at offset %d", e.Str("agent"), e.Str("part"), e.Int("start"))
	case "retention":
		return f(Step, "retention trims %s below %d: %s", e.Str("part"), e.Int("before"), e.Str("code"))
	case "client.skip":
		return f(Step, "skips from offset %d to the log start, %d", e.Int("from"), e.Int("to"))
	case "join":
		return f(Step, "keeps %s down until %v", e.Str("agent"), span("at"))
	case "leave":
		return f(Step, "retires %s", e.Str("agent"))
	case "roll":
		return f(Step, "restarts %s", e.Str("agent"))
	case "gc.pass":
		return detail(Step, "looks for segments to delete older than %v", span("grace"))
	case "gc.delete":
		return f(Write, "deletes %s", name(e.Str("key")))
	case "gc.prune":
		if why := e.Str("kept"); why != "" {
			return detail(Step, "leaves the log of %s whole: %s", e.Str("cg"), why)
		}
		return f(Write, "prunes %s before record %d: %s and %s", e.Str("cg"), e.Int("below"), count(e.Int("records"), "record"), count(e.Int("checkpoints"), "checkpoint"))
	case "late":
		return f(Step, "a create lands too late in %s, where record %d was pruned", e.Str("cg"), e.Int("gen"))
	case "admin.send":
		return f(Step, "asks %s for %s of %s", e.Str("agent"), e.Str("op"), e.Str("topic"))
	case "admin.reply":
		return f(Step, "%s answers %s for %s", e.Str("agent"), e.Str("outcome"), e.Str("topic"))
	}
	_, line, _ := strings.Cut(e.String(), " "+e.Lane+" ")
	return detail(Step, "%s", line)
}

// name shortens a key to what it holds. The random end of a segment's name
// is cut to its last letters, after an ellipsis.
func name(key string) string {
	if cg, gen, err := format.ParseLogKey(key); err == nil {
		return fmt.Sprintf("%s record %d", cg, gen)
	}
	if cg, gen, err := format.ParseCheckpointKey(key); err == nil {
		return fmt.Sprintf("%s checkpoint %d", cg, gen)
	}
	if rest, ok := strings.CutPrefix(key, "cg/"); ok {
		if cg, ok := strings.CutSuffix(rest, "/hint.json"); ok {
			return cg + " hint"
		}
	}
	if strings.HasPrefix(key, "seg/") {
		file := strings.TrimSuffix(key[strings.LastIndexByte(key, '/')+1:], ".seg")
		if i := strings.LastIndexByte(file, '-'); i > 0 && len(file)-i > 7 {
			return "segment " + file[:i] + "…" + file[len(file)-6:]
		}
	}
	if rest, ok := strings.CutPrefix(key, "groups/"); ok {
		if group, slot, ok := strings.Cut(rest, "/log/"); ok {
			gen := strings.TrimLeft(strings.TrimSuffix(slot, ".json"), "0")
			return "offsets " + group + " generation " + gen
		}
	}
	return key
}

// lanes orders the lanes entries use: agents, then clients, then the store
// and the rest of the world.
func lanes(entries []Entry) []string {
	world := []string{trace.LaneStore, trace.LaneNet, trace.LaneOperator, trace.LaneAdmin, trace.LaneGC, trace.LaneWorld, trace.LaneCheck}
	rank := func(lane string) int {
		if i := slices.Index(world, lane); i >= 0 {
			return 2 + i
		}
		if strings.HasPrefix(lane, "agent-") {
			return 0
		}
		return 1
	}
	seen := map[string]bool{}
	var out []string
	for i := range entries {
		if l := entries[i].Lane; !seen[l] {
			seen[l] = true
			out = append(out, l)
		}
	}
	slices.SortFunc(out, func(a, b string) int {
		if d := rank(a) - rank(b); d != 0 {
			return d
		}
		return strings.Compare(a, b)
	})
	return out
}

// Filter picks what to show. Zero shows every lane, routine entries aside.
type Filter struct {
	All   bool
	Lanes []string
	// From and Until bound the time shown; zero Until is the end.
	From, Until time.Duration
}

// View is the timeline with only what f picks. The violation always shows.
// What followed from an entry that is left out follows from its causes.
func (t *Timeline) View(f Filter) *Timeline {
	v := *t
	v.Entries = nil
	out := map[int]*Entry{}
	for i := range t.Entries {
		e := &t.Entries[i]
		switch {
		case e.Class == Violation:
		case e.Detail && !f.All, len(f.Lanes) > 0 && !slices.Contains(f.Lanes, e.Lane), e.At < f.From, f.Until > 0 && e.At > f.Until:
			out[e.Line] = e
			continue
		}
		v.Entries = append(v.Entries, *e)
	}
	left := map[int][]int{}
	var bridge func(from []int) []int
	bridge = func(from []int) []int {
		var near []int
		for _, l := range from {
			e, gone := out[l]
			if !gone {
				near = append(near, l)
				continue
			}
			if _, done := left[l]; !done {
				left[l] = bridge(e.From)
			}
			near = append(near, left[l]...)
		}
		slices.Sort(near)
		return slices.Compact(near)
	}
	for i := range v.Entries {
		v.Entries[i].From = bridge(v.Entries[i].From)
	}
	v.Lanes = lanes(v.Entries)
	return &v
}
