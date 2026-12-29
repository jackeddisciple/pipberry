package inspect

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"pgregory.net/rapid"

	"github.com/jackeddisciple/pipberry/internal/bundle"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/trace"
)

func traceOf(t *testing.T, scenario string, seed uint64) []trace.Event {
	t.Helper()
	sc, ok := sim.Lookup(scenario)
	if !ok {
		t.Fatalf("no scenario %s", scenario)
	}
	cfg := sc.Build(seed)
	cfg.Keep = true
	w := sim.NewWorld(cfg)
	w.Run()
	events, err := trace.Parse(w.Trace().JSONL())
	if err != nil {
		t.Fatal(err)
	}
	return events
}

// before is everything that led to event i.
func before(from [][]int, i int) map[int]bool {
	seen := map[int]bool{}
	todo := slices.Clone(from[i])
	for len(todo) > 0 {
		j := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		if !seen[j] {
			seen[j] = true
			todo = append(todo, from[j]...)
		}
	}
	return seen
}

// The smallest counterexamples read as stories: what each entry follows from.
func TestGoldenCauses(t *testing.T) {
	for _, name := range []string{"ack-on-timeout", "gc-skips-slot-check"} {
		b, err := bundle.Read(filepath.Join("..", "..", "testdata", "zoo", name))
		if err != nil {
			t.Fatal(err)
		}
		tl, err := OfBundle(b)
		if err != nil {
			t.Fatal(err)
		}
		var out strings.Builder
		for _, e := range tl.Entries {
			fmt.Fprintf(&out, "%3d %s %s: %s", e.Line, seconds(e.At), e.Lane, e.Text)
			if len(e.From) > 0 {
				fmt.Fprintf(&out, "   <- %s", strings.Trim(fmt.Sprint(e.From), "[]"))
			}
			out.WriteByte('\n')
		}
		golden(t, "causes_"+name+".txt", []byte(out.String()))
	}
}

// What each kept bug broke, and what that follows from.
func TestGoldenViolations(t *testing.T) {
	var out strings.Builder
	for _, set := range []string{"zoo", "corpus"} {
		dirs, err := bundle.Corpus(filepath.Join("..", "..", "testdata", set))
		if err != nil || len(dirs) == 0 {
			t.Fatalf("%d bundles, %v", len(dirs), err)
		}
		for _, dir := range dirs {
			b, err := bundle.Read(dir)
			if err != nil {
				t.Fatal(err)
			}
			tl, err := OfBundle(b)
			if err != nil {
				t.Fatal(err)
			}
			fmt.Fprintln(&out, filepath.Base(dir))
			for _, e := range tl.Entries {
				if e.Class != Violation {
					continue
				}
				fmt.Fprintf(&out, "  %s\n", e.Text)
				for _, l := range e.From {
					at := slices.IndexFunc(tl.Entries, func(o Entry) bool { return o.Line == l })
					fmt.Fprintf(&out, "    <- %s: %s\n", tl.Entries[at].Lane, tl.Entries[at].Text)
				}
			}
		}
	}
	golden(t, "violations.txt", []byte(out.String()))
}

// answers says for the lines a client writes when it is answered which kinds
// of request they answer.
var answers = map[string][]string{
	"ack": {"produce"}, "read": {"fetch"}, "client.skip": {"fetch"}, "admin.reply": {"admin"},
	"offsets.loaded": {"fetch_offset"}, "offsets.commit": {"commit_offset"}, "offsets.raced": {"commit_offset"},
}

// A simulated client has one request of a kind out at a time and ignores
// answers to earlier ones, so what it hears follows from the last it sent.
func TestAnAnswerLeadsBackToItsRequest(t *testing.T) {
	for _, sc := range sim.Scenarios() {
		t.Run(sc.ID, func(t *testing.T) {
			t.Parallel()
			n := 0
			for seed := range uint64(4) {
				events := traceOf(t, sc.ID, seed)
				from := causes(events)
				sent := map[[2]string]int{}
				for i := range events {
					e := &events[i]
					if e.Ev == "net.send" {
						sent[[2]string{e.Lane, e.Str("kind")}] = i
					}
					kinds, ok := answers[e.Ev]
					if !ok {
						continue
					}
					n++
					led := before(from, i)
					if want := sent[[2]string{e.Lane, kinds[0]}]; !led[want] {
						t.Fatalf("seed %d line %d: %s does not lead back to line %d: %s", seed, i+1, e.String(), want+1, events[want].String())
					}
				}
			}
			if n == 0 {
				t.Error("nobody was answered")
			}
		})
	}
}

// Without faults every acknowledged batch leads back to the record of the
// chain that holds it, written after the batch was sent.
func TestAnAckLeadsBackToItsCommit(t *testing.T) {
	for seed := range uint64(5) {
		events := traceOf(t, "SC-01", seed)
		from := causes(events)
		sent := map[string]int{}
		for i := range events {
			e := &events[i]
			switch e.Ev {
			case "net.send":
				sent[e.Lane] = i
			case "ack":
				found := false
				for j := range before(from, i) {
					r := &events[j+1]
					found = found || r.Ev == "record" && j > sent[e.Lane] && r.Str("agent") == e.Str("agent") && r.Int("records") > 0
				}
				if !found {
					t.Fatalf("seed %d line %d: %s leads back to no commit", seed, i+1, e.String())
				}
			}
		}
	}
}

// Clients, clocks and chaos start things out of nowhere. All else has a
// cause, and what happens once leads to one thing of a kind: a link to a
// neighbor's step would show as a second.
func TestEveryStepHasACauseOfItsOwn(t *testing.T) {
	kind := func(e *trace.Event) string {
		switch e.Ev {
		case "handle":
			return "handle " + e.Str("ev")
		case "effect":
			return "effect " + e.Str("eff")
		case "net.send":
			return "net.send " + e.Str("kind")
		}
		return e.Ev
	}
	// The policy of a topic may order several trims at once.
	many := func(e *trace.Event) bool { return e.Str("body") == "writer.Trim" }
	must := map[string]bool{
		"reader.Acked": true, "reader.Retain": true, "liveness.Locate": true, "liveness.Done": true, "liveness.Leave": true, "offsets.Commit": true,
		"writer.Trim": true, "topics.Create": true, "topics.Alter": true, "packer.Offer": true,
	}
	single := map[string]string{
		"store.reply": "handle store", "store.timeout": "handle store", "store.refused": "handle store",
		"net.recv": "handle request", "effect ask": "handle request", "effect timer": "handle timer", "net.dup": "net.recv",
		"effect put": "store.send", "effect get": "store.send", "effect list": "store.send", "gc.delete": "store.send", "apply": "record", "order": "handle start",
	}
	var mu sync.Mutex
	passed := map[string]int{}
	t.Cleanup(func() {
		for _, step := range []string{
			"writer.Produce reader.Acked", "writer.Produce liveness.Locate", "liveness.Locate writer.TakeOver", "writer.TakeOver writer.Produce",
			"writer.TakeOver liveness.Done", "writer.HandOff liveness.Done", "reader.Reach offsets.Commit", "writer.Describe reader.Retain", "reader.Retain writer.Trim",
		} {
			if passed[step] == 0 {
				t.Errorf("no run went from %s", strings.Replace(step, " ", " to ", 1))
			}
		}
	})
	for _, sc := range sim.Scenarios() {
		t.Run(sc.ID, func(t *testing.T) {
			t.Parallel()
			seeds := []uint64{0, 1, 2, 3, 4, 5}
			if sc.ID == "SC-14" {
				seeds = append(seeds, 11) // An agent seldom takes a group over to append to it.
			}
			for _, seed := range seeds {
				events := traceOf(t, sc.ID, seed)
				from := causes(events)
				once := map[string]int{}
				group := func(i int) string {
					_, cg, _ := strings.Cut(events[i].Str("machine"), "/")
					return cg
				}
				own := func(cause, i int, what string) {
					k := fmt.Sprint(cause, what)
					if other, ok := once[k]; ok {
						t.Fatalf("seed %d: line %d, %s, led to line %d and to line %d, %s", seed, cause+1, events[cause].String(), other+1, i+1, events[i].String())
					}
					once[k] = i
				}
				for i := range events {
					e := &events[i]
					k := kind(e)
					switch k {
					case "handle store", "handle timer", "handle answer", "store.send", "store.refused", "store.reply", "store.timeout", "fault", "apply", "record", "late",
						"net.recv", "net.drop", "net.dup", "net.send reply", "group.open", "retention", "effect put", "effect get", "effect list", "effect reply", "effect ask",
						"ack", "read", "client.skip", "ownership", "trim", "admin.reply", "offsets.loaded", "offsets.commit", "offsets.raced", "order", "restart", "resume":
						if len(from[i]) == 0 {
							t.Fatalf("seed %d line %d: nothing led to %s", seed, i+1, e.String())
						}
					case "handle request":
						if must[e.Str("body")] && len(from[i]) == 0 {
							t.Fatalf("seed %d line %d: nothing led to %s", seed, i+1, e.String())
						}
					}
					arrived := none
					for _, j := range from[i] {
						cause := kind(&events[j])
						switch {
						case single[cause] == k && cause == "order":
							own(j, i, k+e.Str("machine"))
						case single[cause] == k, cause == "order" && k == "handle request":
							own(j, i, k)
						case cause == "effect reply" && k == "handle request":
							if !many(e) {
								own(j, i, "passed on")
							}
							if a, b := group(j), group(i); a != "" && b != "" && a != b {
								t.Fatalf("seed %d line %d: %s follows from another group's %s", seed, i+1, e.String(), events[j].String())
							}
							for _, q := range from[j] {
								if to := events[q].Str("body"); to != "" {
									mu.Lock()
									passed[to+" "+e.Str("body")]++
									mu.Unlock()
								}
							}
						case cause == "effect reply" && k == "net.send reply":
							own(j, i, "passed on")
						case strings.HasPrefix(cause, "net.send") && k == "net.recv":
							own(j, i, k)
						}
						if cause == "net.recv" {
							arrived = j
						}
						if cause == "group.open" && k == "handle request" && arrived > j {
							t.Fatalf("seed %d line %d: %s did not wait for line %d", seed, i+1, e.String(), j+1)
						}
					}
				}
			}
		})
	}
}

// What runs seldom show, line by line, with the lines each follows from.
func TestRareStories(t *testing.T) {
	for name, story := range map[string]string{
		"an order is carried out once": `
			1 agent-a order action=take cg=t.g0
			2 agent-a handle machine=writer/t.g0 ev=request from=1 body=writer.TakeOver <- 1
			3 operator net.send to=agent-a kind=ownership m=1
			4 agent-a net.recv from=operator m=1 <- 3
			5 agent-a handle machine=writer/t.g0 ev=request from=2 body=writer.TakeOver <- 4`,
		"a restart opens the first groups only": `
			1 agent-a crash
			2 agent-a restart <- 1
			2 agent-a handle machine=writer/t.g0 ev=start <- 2
			2 agent-a handle machine=writer/t.g0 ev=request from=1 body=writer.Describe <- 3
			3 client net.send to=agent-a kind=produce m=1
			4 agent-a net.recv from=client m=1 <- 5
			5 agent-a handle machine=liveness ev=request from=0 body=ownership.Holding
			6 agent-a handle machine=writer/t.g1 ev=start <- 6
			6 agent-a handle machine=writer/t.g1 ev=request from=1 body=writer.Produce <- 6`,
		"an order opens a group once": `
			1 agent-a order action=open cg=t.g0
			2 agent-a handle machine=writer/t.g0 ev=start <- 1
			3 agent-a handle machine=liveness ev=request from=0 body=ownership.Holding
			4 agent-a handle machine=writer/t.g0 ev=start`,
		"a trim by the policy leaves the operator's alone": `
			1 agent-a handle machine=reader/t.g0 ev=request from=1 body=reader.Retain
			1 agent-a effect machine=reader/t.g0 eff=reply to=1 body=reader.Result <- 1
			2 operator net.send to=agent-a kind=trim m=1
			3 agent-a net.recv from=operator m=1 <- 3
			4 agent-a handle machine=writer/t.g0 ev=request from=1 body=writer.Trim <- 2
			5 agent-a effect machine=writer/t.g0 eff=reply to=1 body=writer.TrimResult <- 5
			5 agent-a retention part=t/0 <- 6
			6 agent-a handle machine=writer/t.g0 ev=request from=2 body=writer.Trim`,
		"requests that no answer tells apart are left alone": `
			1 a net.send to=agent-a kind=produce m=1
			1 b net.send to=agent-a kind=produce m=2
			2 agent-a net.recv from=a m=1 <- 1
			3 agent-a net.recv from=b m=2 <- 2
			4 agent-a handle machine=writer/t.g0 ev=request from=1 body=writer.Produce
			5 agent-a crash`,
	} {
		t.Run(name, func(t *testing.T) {
			var events []trace.Event
			var want []string
			for _, l := range strings.Split(strings.TrimSpace(story), "\n") {
				line, from, _ := strings.Cut(strings.TrimSpace(l), " <- ")
				want = append(want, "["+from+"]")
				words := strings.Fields(line)
				ns, err := strconv.ParseInt(words[0], 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				e := trace.Event{NS: ns, Lane: words[1], Ev: words[2]}
				for _, w := range words[3:] {
					k, v, _ := strings.Cut(w, "=")
					n, err := strconv.ParseInt(v, 10, 64)
					e.F = append(e.F, trace.Field{Key: k, Str: v, Int: n, IsInt: err == nil})
				}
				events = append(events, e)
			}
			for i, from := range causes(events) {
				for k := range from {
					from[k]++
				}
				if got := fmt.Sprint(from); got != want[i] {
					t.Errorf("line %d, %s, follows from %s, want %s", i+1, events[i].String(), got, want[i])
				}
			}
		})
	}
}

// Agents hear of each other through the store: what a request finds there
// follows from the last write of its key.
func TestWhatTheStoreHoldsLeadsBackToItsWriter(t *testing.T) {
	between := 0
	for seed := range uint64(12) {
		id := []string{"SC-04", "SC-05", "SC-11"}[seed%3]
		events := traceOf(t, id, seed)
		from := causes(events)
		wrote, asked := map[string]int{}, map[int64]string{}
		for i := range events {
			e := &events[i]
			if e.Ev == "store.send" {
				asked[e.Int("n")] = e.Lane
			}
			if e.Ev != "apply" {
				continue
			}
			key, op, outcome := e.Str("key"), e.Str("op"), e.Str("outcome")
			by, known := wrote[key]
			if known && (outcome == "precondition_failed" || op != "put" && outcome == "ok") {
				if !slices.Contains(from[i], by) {
					t.Fatalf("%s line %d: %s does not follow from line %d: %s", id, i+1, e.String(), by+1, events[by].String())
				}
				if asked[events[by].Int("n")] != asked[e.Int("n")] {
					between++
				}
			}
			if (op == "put" || op == "delete") && outcome == "ok" {
				wrote[key] = i
			}
		}
	}
	if between == 0 {
		t.Error("no agent ever heard of another")
	}

	var events []trace.Event
	for n, s := range []string{"put ok", "get ok", "delete ok", "get not_found", "put ok", "put precondition_failed", "put throttled", "list ok"} {
		op, outcome, _ := strings.Cut(s, " ")
		events = append(events, trace.Event{Lane: trace.LaneStore, Ev: "apply", F: []trace.Field{{Key: "op", Str: op}, {Key: "key", Str: "k"}, {Key: "n", Int: int64(n), IsInt: true}, {Key: "outcome", Str: outcome}}})
	}
	if got, want := fmt.Sprint(causes(events)), "[[] [0] [0] [2] [] [4] [] [4]]"; got != want {
		t.Errorf("%s, want %s", got, want)
	}
}

// Work an agent was not asked for by a client leads back to where it began:
// a trim to the policy that ordered it, the open groups of a new topic to
// the admin who wanted it, and a farewell to the operator.
func TestOtherWorkLeadsBackToo(t *testing.T) {
	last := func(events []trace.Event, i int, is func(e *trace.Event) bool) int {
		for i--; i >= 0 && !is(&events[i]); i-- {
		}
		return i
	}
	asked := func(body, machine string) func(e *trace.Event) bool {
		return func(e *trace.Event) bool {
			return e.Ev == "handle" && e.Str("body") == body && strings.HasPrefix(e.Str("machine"), machine)
		}
	}
	saw := map[string]int{}
	for _, id := range []string{"SC-05", "SC-11", "SC-12", "SC-14"} {
		for _, seed := range []uint64{0, 2, 4, 5} {
			events := traceOf(t, id, seed)
			from := causes(events)
			brought := map[int]int{}
			for i := range events {
				e := &events[i]
				want, what := none, ""
				switch {
				case e.Ev == "retention":
					topic, _, _ := strings.Cut(e.Str("part"), "/")
					what = "reader.Retain"
					want = last(events, i, func(p *trace.Event) bool { return p.Lane == e.Lane && asked(what, "reader/"+topic+".g")(p) })
					for j := range before(from, i) {
						if j < want && asked(what, "reader/"+topic+".g")(&events[j]) {
							want = j // Another group of the topic was asked since.
						}
					}
				case e.Ev == "handle" && (e.Str("body") == "topics.Create" || e.Str("body") == "topics.Alter"):
					what = "admin.send"
					want = last(events, i, func(p *trace.Event) bool { return p.Ev == "admin.send" && p.Str("agent") == e.Lane })
				case e.Ev == "handle" && e.Str("body") == "liveness.Leave":
					what = "leave"
					want = last(events, i, func(p *trace.Event) bool { return p.Lane == "operator" && p.Str("agent") == e.Lane })
				}
				if what != "" {
					saw[what]++
					if !before(from, i)[want] {
						t.Fatalf("%s seed %d line %d: %s does not lead back to its %s, line %d", id, seed, i+1, e.String(), what, want+1)
					}
				}
				if e.Ev != "handle" {
					continue
				}
				for _, j := range from[i] {
					if events[j].Ev != "net.recv" || e.Str("ev") != "request" {
						continue
					}
					if other, ok := brought[j]; ok {
						t.Fatalf("%s seed %d: line %d brought both line %d and line %d", id, seed, j+1, other+1, i+1)
					}
					brought[j] = i
				}
			}
		}
	}
	if saw["reader.Retain"] == 0 || saw["admin.send"] == 0 || saw["leave"] == 0 {
		t.Errorf("saw only %v", saw)
	}
}

// A cause comes first. Only a violation may name the line right after it:
// a delete is checked before it is carried out.
func TestCausesComeFirst(t *testing.T) {
	for _, dir := range zoo(t) {
		raw, err := bundle.ReadTrace(dir)
		if err != nil {
			t.Fatal(err)
		}
		events, err := trace.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		for i, from := range causes(events) {
			for _, j := range from {
				if j < i || events[i].Ev == "violation" && j == i+1 && events[j].NS == events[i].NS {
					continue
				}
				t.Fatalf("%s: line %d follows from line %d", dir, i+1, j+1)
			}
			// INV-15 is about something that did not happen.
			if events[i].Ev == "violation" && events[i].Str("inv") != "INV-15" && len(from) == 0 {
				t.Errorf("%s: nothing led to %s", dir, events[i].String())
			}
		}
	}
}

// A trace may be cut short or edited: what is left still reads.
func TestATornTraceIsReadAnyway(t *testing.T) {
	var whole [][]trace.Event
	for _, id := range []string{"SC-04", "SC-11", "SC-13", "SC-14"} {
		whole = append(whole, traceOf(t, id, 5))
	}
	rapid.Check(t, func(t *rapid.T) {
		events := rapid.SampledFrom(whole).Draw(t, "trace")
		rnd := rand.New(rand.NewPCG(rapid.Uint64().Draw(t, "seed"), 0))
		keep := rapid.Float64Range(0.3, 0.99).Draw(t, "keep")
		var torn []trace.Event
		for i := range events {
			if rnd.Float64() < keep {
				torn = append(torn, events[i])
			}
		}
		for i, from := range causes(torn) {
			for _, j := range from {
				if j < 0 || j >= i && torn[i].Ev != "violation" {
					t.Fatalf("line %d, %s, follows from line %d, %s", i+1, torn[i].String(), j+1, torn[max(j, 0)].String())
				}
			}
		}
	})
}

func zoo(t *testing.T) []string {
	t.Helper()
	dirs, err := filepath.Glob(filepath.Join("..", "..", "testdata", "zoo", "*", "bundle.json"))
	if err != nil || len(dirs) < 28 {
		t.Fatalf("%d bundles, %v", len(dirs), err)
	}
	for i := range dirs {
		dirs[i] = filepath.Dir(dirs[i])
	}
	return dirs
}

// Leaving entries out does not cut a chain: what is left is connected exactly
// where it was.
func TestAViewKeepsChainsWhole(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 30).Draw(t, "entries")
		full := &Timeline{}
		for i := range n {
			e := Entry{Line: i + 1, Lane: rapid.SampledFrom([]string{"agent-a", "store"}).Draw(t, "lane")}
			if i > 0 {
				e.From = rapid.SliceOfNDistinct(rapid.IntRange(1, i), 0, 2, rapid.ID[int]).Draw(t, "from")
			}
			full.Entries = append(full.Entries, e)
		}
		v := full.View(Filter{Lanes: []string{"store"}})
		reach := func(tl *Timeline) map[[2]int]bool {
			out := map[[2]int]bool{}
			for _, e := range tl.Entries {
				for _, f := range e.From {
					out[[2]int{f, e.Line}] = true
					for _, g := range tl.Entries {
						if out[[2]int{g.Line, f}] {
							out[[2]int{g.Line, e.Line}] = true
						}
					}
				}
			}
			return out
		}
		whole, part := reach(full), reach(v)
		for _, a := range v.Entries {
			for _, b := range v.Entries {
				if k := [2]int{a.Line, b.Line}; whole[k] != part[k] {
					t.Fatalf("%d leads to %d: %v, but %v in the view", a.Line, b.Line, whole[k], part[k])
				}
			}
		}
	})
}
