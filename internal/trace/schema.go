package trace

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
)

// SchemaVersion changes when an event or field is renamed, removed or
// changes type. New events and new optional fields do not change it, so
// readers skip what they do not know.
const SchemaVersion = 1

// Type is what a field holds.
type Type uint8

const (
	Str Type = iota
	Int
	// Nanos is a duration in nanoseconds of virtual time.
	Nanos
)

type FieldSpec struct {
	Name     string
	Type     Type
	Optional bool
	About    string
}

// Kind is an event and the fields it carries. An event name has one shape.
type Kind struct {
	Ev, Lane, About string
	Fields          []FieldSpec
}

// Lanes events are written on: an agent, a client, or a part of the world.
const (
	LaneAgent    = "agent"
	LaneClient   = "client"
	LaneAny      = "agent or client"
	LaneStore    = "store"
	LaneNet      = "net"
	LaneOperator = "operator"
	LaneAdmin    = "admin"
	LaneGC       = "gc"
	LaneCheck    = "check"
	LaneWorld    = "world"
)

func str(name, about string) FieldSpec   { return FieldSpec{Name: name, About: about} }
func num(name, about string) FieldSpec   { return FieldSpec{Name: name, Type: Int, About: about} }
func nanos(name, about string) FieldSpec { return FieldSpec{Name: name, Type: Nanos, About: about} }

func opt(f FieldSpec) FieldSpec { f.Optional = true; return f }

var (
	message = num("m", "message number, shared by its send, copies, drop and receipt")
	request = num("n", "request number, shared by its send, apply, fault, timeout and reply")
	outcome = str("outcome", "ok, not_found, precondition_failed, conflict, throttled, transient, ambiguous, fatal or budget_exhausted")
)

// Kinds is every event the simulator writes, sorted by name.
var Kinds = []Kind{
	{"ack", LaneClient, "a producer was told its batch is committed", []FieldSpec{str("agent", "who answered"), str("part", "topic/partition"), num("seq", "the batch's sequence"), num("first", "first offset"), num("last", "last offset")}},
	{"admin.reply", LaneAdmin, "a topic request was answered", []FieldSpec{str("agent", "who answered"), str("outcome", "the catalog's answer"), str("topic", "the topic")}},
	{"admin.send", LaneAdmin, "a topic request was sent", []FieldSpec{str("op", "the request"), str("topic", "the topic"), str("agent", "who it went to")}},
	{"apply", LaneStore, "the store carried a request out", []FieldSpec{str("op", "put, get, list or delete"), str("key", "the key, or a list's prefix"), request, outcome}},
	{"buggify", LaneAny, "a rare path was forced", []FieldSpec{str("site", "where")}},
	{"client.skip", LaneClient, "a reader went on at the log start", []FieldSpec{str("agent", "who sent it there"), str("part", "topic/partition"), num("from", "the trimmed offset it asked for"), num("to", "the log start")}},
	{"consumer.done", LaneClient, "a consumer read to the end", []FieldSpec{num("next", "the offset after the last it read")}},
	{"crash", LaneAgent, "the process died and lost its memory", []FieldSpec{num("inc", "the incarnation that died")}},
	{"death", LaneAgent, "the process will never come back", nil},
	{"drift", LaneAgent, "the clock's rate changed", []FieldSpec{str("ppm", "parts per million, signed")}},
	{"effect", LaneAgent, "a machine returned an effect", []FieldSpec{
		str("machine", "writer/<group>, reader/<group>, catalog, liveness, packer, pass-<n> or prune-<n>"), str("eff", "put, get, list, timer, reply, alert or ask"),
		opt(num("id", "of a request, timer or question")), opt(str("key", "of a put or get")), opt(str("prefix", "of a list")), opt(nanos("after", "of a timer")),
		opt(num("to", "the client a reply goes to")), opt(str("body", "the reply's or question's type")), opt(str("code", "of an alert")), opt(str("reason", "of an alert")),
	}},
	{"fault", LaneStore, "a fault hit a request", []FieldSpec{str("kind", "the fault"), request}},
	{"gc.delete", LaneGC, "the GC deletes a segment", []FieldSpec{str("key", "the segment")}},
	{"gc.pass", LaneGC, "a GC pass began", []FieldSpec{nanos("grace", "how old a segment must be")}},
	{"gc.prune", LaneGC, "the GC pruned a log, or left it whole", []FieldSpec{str("cg", "the commit group"), num("below", "everything from this record on stays"), num("records", "records deleted"), num("checkpoints", "checkpoints deleted"), str("kept", "why the log was left whole")}},
	{"group.open", LaneAgent, "a writer recovered its group", []FieldSpec{str("cg", "the commit group"), str("phase", "the writer's phase"), num("head", "the newest generation"), num("epoch", "the epoch in effect"), str("owner", "its owner")}},
	{"half_open", LaneNet, "messages one way began to vanish", []FieldSpec{str("from", "sender"), str("to", "receiver")}},
	{"handle", LaneAgent, "a machine was handed an event", []FieldSpec{
		str("machine", "writer/<group>, reader/<group>, catalog, liveness, packer, pass-<n> or prune-<n>"), str("ev", "start, request, store, timer or answer"),
		opt(num("id", "of a store result, timer or answer")), opt(outcome), opt(num("from", "the client asking")), opt(str("body", "the request's or answer's type")),
	}},
	{"heal", LaneNet, "every partition healed", nil},
	{"join", LaneOperator, "an agent will join late", []FieldSpec{str("agent", "who"), nanos("at", "when")}},
	{"jump", LaneAgent, "the clock jumped", []FieldSpec{nanos("by", "how far, signed")}},
	{"late", LaneStore, "a create landed in a slot that was pruned", []FieldSpec{str("cg", "the commit group"), num("gen", "the generation")}},
	{"leave", LaneOperator, "an agent hands off and leaves for good", []FieldSpec{str("agent", "who")}},
	{"member.crash", LaneClient, "a group member died and lost its position", []FieldSpec{num("inc", "the incarnation that died"), num("next", "the offset it was at")}},
	{"member.done", LaneClient, "a group member finished", []FieldSpec{num("next", "the offset it reached"), num("committed", "the offset its group committed")}},
	{"net.drop", LaneAny, "a message was lost", []FieldSpec{str("to", "receiver"), message, str("reason", "drop, half_open or partition")}},
	{"net.dup", LaneAny, "a message will arrive twice", []FieldSpec{str("to", "receiver"), message}},
	{"net.recv", LaneAny, "a message arrived", []FieldSpec{str("from", "sender"), message}},
	{"net.send", LaneAny, "a message was sent", []FieldSpec{str("to", "receiver"), str("kind", "produce, fetch, commit_offset, fetch_offset, ownership, trim, admin or reply"), message}},
	{"offsets.commit", LaneClient, "a member's offset commit landed", []FieldSpec{num("gen", "the generation"), num("offset", "the offset")}},
	{"offsets.loaded", LaneClient, "a member read its group's offset", []FieldSpec{num("gen", "the generation"), num("offset", "the offset")}},
	{"offsets.raced", LaneClient, "another member took the generation", []FieldSpec{num("gen", "the generation")}},
	{"order", LaneAgent, "liveness decided what to do about a group", []FieldSpec{str("action", "open, take, hand or check"), str("cg", "the commit group"), opt(str("to", "who it is handed to"))}},
	{"ownership", LaneOperator, "a takeover or handoff was answered", []FieldSpec{str("agent", "who answered"), str("code", "the answer"), str("owner", "the owner now"), num("epoch", "the epoch now")}},
	{"partition", LaneNet, "messages between two nodes began to fail", []FieldSpec{str("from", "one side"), str("to", "the other"), str("one_way", "true or false")}},
	{"pause", LaneAgent, "the process stopped running", nil},
	{"producer.done", LaneClient, "a producer finished", []FieldSpec{str("why", "done, refused, rejected or retry_timeout"), num("acked", "batches acknowledged")}},
	{"producer.rate", LaneClient, "a producer changed pace", []FieldSpec{str("mode", "steady, burst or slow")}},
	{"quiet", LaneWorld, "the faults stopped", nil},
	{"quorum", LaneStore, "the store lost its quorum, or got it back", []FieldSpec{str("state", "lost or back")}},
	{"read", LaneClient, "a fetch was answered", []FieldSpec{str("agent", "who answered"), str("part", "topic/partition"), str("mode", "cached or fresh"), num("first", "the offset asked for"), num("records", "records returned"), num("end", "the high watermark")}},
	{"record", LaneStore, "a chain record landed", []FieldSpec{str("cg", "the commit group"), num("gen", "the generation"), str("kind", "genesis, append, epoch_change, seal or trim"), num("epoch", "the epoch"), str("agent", "its writer"), num("records", "records appended")}},
	{"restart", LaneAgent, "the process came back", []FieldSpec{num("inc", "the new incarnation")}},
	{"resume", LaneAgent, "a paused process runs again", nil},
	{"retention", LaneAgent, "an owner trimmed what its topic's retention lets go of", []FieldSpec{str("part", "topic/partition"), str("code", "the writer's answer"), num("before", "the offset asked for"), num("start", "the log start now")}},
	{"roll", LaneOperator, "an agent hands off and restarts", []FieldSpec{str("agent", "who")}},
	{"slow", LaneAgent, "the process changed speed", []FieldSpec{num("factor", "times slower than full speed")}},
	{"split", LaneNet, "the network split in two", []FieldSpec{str("a", "one side, comma separated"), str("b", "the other")}},
	{"store.refused", LaneAgent, "the request budget refused a request", []FieldSpec{num("id", "the effect's id"), outcome}},
	{"store.reply", LaneAny, "a store answer arrived", []FieldSpec{request, outcome}},
	{"store.send", LaneAny, "a store request was sent", []FieldSpec{str("op", "put, get, list or delete"), str("key", "the key, or a list's prefix"), request}},
	{"store.timeout", LaneAny, "a store request timed out: it may have been carried out", []FieldSpec{request}},
	{"store.unsupported", LaneAgent, "the agent refused to start on this store", []FieldSpec{str("why", "the reason")}},
	{"trim", LaneOperator, "a trim was answered", []FieldSpec{str("agent", "who answered"), str("part", "topic/partition"), str("code", "the answer"), num("before", "the offset asked for"), num("start", "the log start now")}},
	{"violation", LaneCheck, "a run broke an invariant", []FieldSpec{str("inv", "the invariant"), str("detail", "how")}},
}

func kindOf(ev string) *Kind {
	i, ok := slices.BinarySearchFunc(Kinds, ev, func(k Kind, ev string) int { return bytes.Compare([]byte(k.Ev), []byte(ev)) })
	if !ok {
		return nil
	}
	return &Kinds[i]
}

// Check says how an event breaks the schema, or returns nil.
func Check(e *Event) error {
	k := kindOf(e.Ev)
	if k == nil {
		return fmt.Errorf("no event %q", e.Ev)
	}
	switch k.Lane {
	case LaneAgent, LaneClient, LaneAny:
	default:
		if e.Lane != k.Lane {
			return fmt.Errorf("%s on lane %s, want %s", e.Ev, e.Lane, k.Lane)
		}
	}
	for _, f := range e.F {
		i := slices.IndexFunc(k.Fields, func(s FieldSpec) bool { return s.Name == f.Key })
		if i < 0 {
			return fmt.Errorf("%s has no field %q", e.Ev, f.Key)
		}
		if f.IsInt != (k.Fields[i].Type != Str) {
			return fmt.Errorf("%s field %s has the wrong type", e.Ev, f.Key)
		}
	}
	for _, s := range k.Fields {
		if !s.Optional && !e.Has(s.Name) {
			return fmt.Errorf("%s needs %s", e.Ev, s.Name)
		}
	}
	return nil
}

// Schema is the JSON Schema of one trace line, generated from Kinds: a
// union on ev, so a typed viewer can derive its types from it.
func Schema() []byte {
	type object = map[string]any
	shapes := make([]object, 0, len(Kinds))
	for _, k := range Kinds {
		props, required := object{}, []string{}
		for _, f := range k.Fields {
			p := object{"type": "string", "description": f.About}
			if f.Type != Str {
				p["type"] = "integer"
			}
			if f.Type == Nanos {
				p["description"] = f.About + ", in nanoseconds"
			}
			props[f.Name] = p
			if !f.Optional {
				required = append(required, f.Name)
			}
		}
		lane := object{"type": "string", "description": "an " + k.Lane}
		switch k.Lane {
		case LaneAgent, LaneAny:
		case LaneClient:
			lane["description"] = "a client"
		default:
			lane = object{"const": k.Lane}
		}
		shapes = append(shapes, object{
			"title": k.Ev, "description": k.About, "type": "object",
			"required": []string{"ns", "lane", "ev", "f"},
			"properties": object{
				"ns": object{"type": "integer", "minimum": 0, "description": "virtual time in nanoseconds"}, "lane": lane, "ev": object{"const": k.Ev},
				"f": object{"type": "object", "required": required, "properties": props},
			},
		})
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(object{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"title":   fmt.Sprintf("One line of a Pipberry simulation trace, version %d", SchemaVersion),
		"oneOf":   shapes,
	}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}
