package memory

import (
	"bytes"
	"math/bits"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

func TestLostResponseAfterApplyIsSettledByRetryAndReadBack(t *testing.T) {
	s, _ := newWith(S3Strong, 1)
	s.Inject(Rule{Op: store.OpPut, Key: "log/1", Times: 1, Fault: Fault{Mask: store.Ambiguous}})
	r := put(s, "log/1", "ours", store.IfAbsent())
	if r.Outcome != store.Ambiguous || r.Status != 0 || r.ETag != "" {
		t.Fatalf("lost response: %v", r)
	}
	if string(s.Snapshot()["log/1"]) != "ours" {
		t.Fatal("masked write was not applied")
	}
	expect(t, put(s, "log/1", "ours", store.IfAbsent()), store.PreconditionFailed, 412, "PreconditionFailed")
	if g := s.Get(ctx, store.GetRequest{Key: "log/1"}); string(g.Body) != "ours" {
		t.Fatalf("read back %q", g.Body)
	}
}

func TestErrorsBeforeAndAfterApply(t *testing.T) {
	cases := []struct {
		fault   Fault
		outcome store.Outcome
		status  int
		code    string
		applied bool
	}{
		{Fault{Reject: store.Transient}, store.Transient, 500, "InternalError", false},
		{Fault{Mask: store.Transient}, store.Transient, 500, "InternalError", true},
		{Fault{Reject: store.Conflict}, store.Conflict, 409, "ConditionalRequestConflict", false},
		{Fault{Reject: store.Throttled}, store.Throttled, 503, "SlowDown", false},
		{Fault{Reject: store.Fatal}, store.Fatal, 403, "AccessDenied", false},
		{Fault{Reject: store.Ambiguous}, store.Ambiguous, 0, "", false},
		{Fault{Mask: store.Throttled}, store.Throttled, 503, "SlowDown", true},
	}
	for _, c := range cases {
		s, _ := newWith(S3Strong, 1)
		s.Inject(Rule{Fault: c.fault, Times: 1})
		r := put(s, "k", "v", store.IfAbsent())
		if r.Outcome != c.outcome || r.Status != c.status || r.Code != c.code || r.Err == nil {
			t.Errorf("%+v: got %v", c.fault, r)
		}
		if _, ok := s.Snapshot()["k"]; ok != c.applied {
			t.Errorf("%+v: applied=%v", c.fault, ok)
		}
		if r := put(s, "k2", "v", store.IfAbsent()); r.Outcome != store.OK {
			t.Errorf("%+v: fault outlived Times: %v", c.fault, r)
		}
	}
}

func TestDelayedWriteLandsLaterAndChecksItsPreconditionThen(t *testing.T) {
	s, clock := newWith(S3Strong, 1)
	s.Inject(Rule{Op: store.OpPut, Prefix: "log/", Fault: Fault{Delay: 30 * time.Second}})
	expect(t, put(s, "log/1", "late", store.IfAbsent()), store.Ambiguous, 0, "")
	expect(t, put(s, "log/2", "late", store.IfAbsent()), store.Ambiguous, 0, "")
	s.ClearFaults()
	if s.Pending() != 2 {
		t.Fatalf("pending %d", s.Pending())
	}
	if g := s.Get(ctx, store.GetRequest{Key: "log/1"}); g.Outcome != store.NotFound {
		t.Fatalf("delayed write visible early: %v", g)
	}
	put(s, "log/1", "other writer", store.IfAbsent())
	clock.Advance(29 * time.Second)
	if s.Pending() != 2 {
		t.Fatal("landed before its time")
	}
	clock.Advance(time.Second)
	snap := s.Snapshot()
	if string(snap["log/1"]) != "other writer" || string(snap["log/2"]) != "late" || s.Pending() != 0 {
		t.Fatalf("after landing: %q %q pending %d", snap["log/1"], snap["log/2"], s.Pending())
	}
}

func TestDelayedDeleteAndFlushOrder(t *testing.T) {
	s, _ := newWith(S3Strong, 1)
	put(s, "gone", "v", store.IfAbsent())
	s.Inject(Rule{Op: store.OpDelete, Times: 1, Fault: Fault{Delay: time.Minute}})
	expect(t, s.Delete(ctx, "gone"), store.Ambiguous, 0, "")
	s.Inject(Rule{Op: store.OpPut, Key: "k", Times: 1, Fault: Fault{Delay: 20 * time.Second}})
	s.Inject(Rule{Op: store.OpPut, Key: "k", Times: 1, Fault: Fault{Delay: 10 * time.Second}})
	put(s, "k", "due later", store.Unconditional())
	put(s, "k", "due sooner", store.Unconditional())
	if got := s.Flush(); got != 3 {
		t.Fatalf("flushed %d", got)
	}
	snap := s.Snapshot()
	if _, ok := snap["gone"]; ok || string(snap["k"]) != "due later" {
		t.Fatalf("flush order: %v", snap)
	}
	if s.Flush() != 0 {
		t.Fatal("flush twice")
	}
}

func TestRuleAfterTimesAndUntil(t *testing.T) {
	s, clock := newWith(S3Strong, 1)
	s.Inject(Rule{Op: store.OpGet, After: 2, Times: 1, Fault: Fault{Reject: store.Transient}})
	put(s, "k", "v", store.IfAbsent())
	var got []store.Outcome
	for range 5 {
		got = append(got, s.Get(ctx, store.GetRequest{Key: "k"}).Outcome)
	}
	want := []store.Outcome{store.OK, store.OK, store.Transient, store.OK, store.OK}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("outcomes %v, want %v", got, want)
		}
	}
	s.ClearFaults()
	s.Inject(Rule{Until: 5 * time.Second, Fault: Fault{Reject: store.Ambiguous}})
	if r := s.Head(ctx, "k"); r.Outcome != store.Ambiguous {
		t.Fatalf("outage: %v", r)
	}
	if r := s.List(ctx, store.ListRequest{}); r.Outcome != store.Ambiguous {
		t.Fatalf("outage list: %v", r)
	}
	clock.Advance(5 * time.Second)
	if r := s.Head(ctx, "k"); r.Outcome != store.OK {
		t.Fatalf("after outage: %v", r)
	}
}

func TestHookSeesEveryCallAndRunsFirst(t *testing.T) {
	s, clock := newWith(S3Strong, 1)
	var calls []Call
	s.SetHook(func(c Call) Fault {
		calls = append(calls, c)
		if c.Op == store.OpHead {
			return Fault{Reject: store.Throttled}
		}
		return Fault{}
	})
	s.Inject(Rule{Op: store.OpHead, Fault: Fault{Reject: store.Fatal}})
	put(s, "a", "v", store.IfMatch(`"e"`))
	clock.Advance(time.Second)
	if r := s.Head(ctx, "a"); r.Outcome != store.Throttled {
		t.Fatalf("hook should win over rules: %v", r)
	}
	s.List(ctx, store.ListRequest{Prefix: "p/"})
	if len(calls) != 3 {
		t.Fatalf("calls %+v", calls)
	}
	if c := calls[0]; c.Seq != 1 || c.Op != store.OpPut || c.Key != "a" || c.Cond != store.IfMatch(`"e"`) || c.At != 0 {
		t.Fatalf("put call %+v", c)
	}
	if c := calls[1]; c.Seq != 2 || c.Op != store.OpHead || c.At != time.Second {
		t.Fatalf("head call %+v", c)
	}
	if c := calls[2]; c.Op != store.OpList || c.Key != "p/" {
		t.Fatalf("list call %+v", c)
	}
	s.SetHook(nil)
	if r := s.Head(ctx, "a"); r.Outcome != store.Fatal {
		t.Fatalf("rule after hook removed: %v", r)
	}
}

func TestReadFaults(t *testing.T) {
	s, _ := newWith(S3Strong, 4)
	body := bytes.Repeat([]byte{0x5a}, 64)
	s.Put(ctx, store.PutRequest{Key: "k", Body: body})
	s.Inject(Rule{Op: store.OpGet, Times: 1, Fault: Fault{Corrupt: true}})
	got := s.Get(ctx, store.GetRequest{Key: "k"})
	flipped := 0
	for i := range body {
		flipped += bits.OnesCount8(got.Body[i] ^ body[i])
	}
	if got.Outcome != store.OK || flipped != 1 {
		t.Fatalf("corruption flipped %d bits: %v", flipped, got)
	}
	if !bytes.Equal(s.Snapshot()["k"], body) {
		t.Fatal("corruption reached the stored object")
	}
	s.Inject(Rule{Op: store.OpGet, Times: 1, Fault: Fault{Mask: store.Ambiguous}})
	if r := s.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.Ambiguous || r.Body != nil {
		t.Fatalf("lost read: %v", r)
	}
	s.Inject(Rule{Op: store.OpGet, Times: 1, Fault: Fault{Delay: time.Second}})
	if r := s.Get(ctx, store.GetRequest{Key: "k"}); r.Outcome != store.Ambiguous || s.Pending() != 0 {
		t.Fatalf("timed out read: %v pending %d", r, s.Pending())
	}
}

func TestFaultedCallsAreStillCountedAndDeterministic(t *testing.T) {
	run := func() ([]store.Result, store.Usage) {
		s, clock := newWith(S3Strong, 21)
		s.Inject(
			Rule{Op: store.OpPut, After: 1, Times: 2, Fault: Fault{Mask: store.Ambiguous}},
			Rule{Op: store.OpGet, Times: 3, Fault: Fault{Corrupt: true}},
			Rule{Op: store.OpPut, Prefix: "d/", Fault: Fault{Delay: 3 * time.Second}},
		)
		var out []store.Result
		for i := range 6 {
			out = append(out, put(s, "k", string(rune('a'+i)), store.Unconditional()))
			out = append(out, put(s, "d/k", "x", store.IfAbsent()))
			out = append(out, s.Get(ctx, store.GetRequest{Key: "k"}))
			clock.Advance(time.Second)
		}
		return out, s.Usage()
	}
	a, ua := run()
	b, ub := run()
	if ua != ub || ua.Put != 12 || ua.Get != 6 {
		t.Fatalf("usage %v vs %v", ua, ub)
	}
	for i := range a {
		if a[i].Outcome != b[i].Outcome || !bytes.Equal(a[i].Body, b[i].Body) || a[i].ETag != b[i].ETag {
			t.Fatalf("call %d differs: %v vs %v", i, a[i], b[i])
		}
	}
}

func TestInvalidFaultsPanic(t *testing.T) {
	bad := []Fault{
		{Reject: store.OK},
		{Mask: store.OK},
		{Reject: 99},
		{Reject: store.Transient, Mask: store.Ambiguous},
		{Reject: store.Transient, Delay: time.Second},
		{Mask: store.Ambiguous, Corrupt: true},
		{Delay: -time.Second},
	}
	for _, f := range bad {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%+v accepted", f)
				}
			}()
			s, _ := newWith(S3Strong, 1)
			s.Inject(Rule{Fault: f})
		}()
	}
}
