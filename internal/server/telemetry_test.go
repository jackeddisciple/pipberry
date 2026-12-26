package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func appendSeconds(suffix, stage string) string {
	return fmt.Sprintf(`pipberry_append_latency_seconds_%s{stage=%q}`, suffix, stage)
}

func outcomeCount(o writer.Outcome) string {
	return fmt.Sprintf(`pipberry_commit_outcomes_total{outcome=%q}`, o)
}

// shows waits until a scrape has the samples and nothing of what is gone: a
// writer answers first and says where it stands right after.
func shows(t *testing.T, who string, look func() map[string]float64, samples map[string]float64, gone ...string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		got, off := look(), ""
		for name, want := range samples {
			if v, ok := got[name]; !ok || v != want {
				off += fmt.Sprintf("\n%s is %v (there: %t), want %v", name, v, ok, want)
			}
		}
		for _, name := range gone {
			if v, ok := got[name]; ok {
				off += fmt.Sprintf("\n%s is still there and %v", name, v)
			}
		}
		if off == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s:%s", who, off)
		}
	}
}

// Every append passes the same stages once, so on average they add up to what
// the client waited for.
func TestAppendsAreTimedByStage(t *testing.T) {
	bucket := memory.New(memory.Config{})
	s := serve(t, bucket, HTTPConfig{})
	mustCreate(t, s.agent, "orders", 1)
	seq := uint64(0)
	for range 5 {
		mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("r", 1)}, core.Committed)
		seq++
	}
	mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: 0, Records: recs("r", 1)}, core.Duplicate)
	got := scrape(t, s.url, "")
	for stage, want := range map[string]float64{"wait": 5, "segment": 5, "commit": 5, "readback": 0, "all": 5} {
		if n, ok := got[appendSeconds("count", stage)]; !ok || n != want {
			t.Errorf("%v appends were timed for %s, want %v", n, stage, want)
		}
	}
	sum := got[appendSeconds("sum", "wait")] + got[appendSeconds("sum", "segment")] + got[appendSeconds("sum", "commit")]
	if all := got[appendSeconds("sum", "all")]; sum <= 0 || sum > all {
		t.Errorf("the stages took %v of %v seconds", sum, all)
	}

	bucket.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/log/", Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}})
	mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("r", 1)}, core.Committed)
	got = scrape(t, s.url, "")
	if got[appendSeconds("count", "readback")] != 1 || got[appendSeconds("count", "all")] != 6 {
		t.Errorf("a lost answer: %v read-backs in %v appends", got[appendSeconds("count", "readback")], got[appendSeconds("count", "all")])
	}
}

// How many appends failed is what the errors of an agent are measured by, so
// one whose client did not wait for the answer counts too.
func TestAppendsAreCountedByResult(t *testing.T) {
	bucket := memory.New(memory.Config{})
	a := startTuned(t, bucket, func(c *AgentConfig) { c.Writer.MaxBatchDelay = 50 * time.Millisecond })
	mustCreate(t, a, "orders", 1)
	produce := func(seq uint64, want core.Code) {
		t.Helper()
		mustProduce(t, a, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("r", 1)}, want)
	}
	produce(0, core.Committed)
	produce(1, core.Committed)
	produce(0, core.Duplicate)
	produce(9, core.OutOfOrderSequence)
	mustProduce(t, a, writer.Produce{Topic: "nope", Producer: producerA, Records: recs("r", 1)}, core.TopicNotFound)
	hasty, cancel := context.WithTimeout(testCtx(t), 5*time.Millisecond)
	defer cancel()
	if _, _, err := a.route(hasty, writer.Produce{Topic: "orders", Producer: producerA, Seq: 2, Records: recs("r", 1)}); err == nil {
		t.Fatal("answered before the batch was due")
	}
	b := startAgent(t, bucket, "agent-b")
	if res, _, err := b.TakeOver(testCtx(t), "orders", 0); err != nil || res.Code != core.OK {
		t.Fatalf("%+v %v", res, err)
	}
	produce(3, core.NotOwner)
	srv := httptest.NewServer(NewHandler(a, HTTPConfig{}))
	defer srv.Close()
	got := scrape(t, srv.URL, "")
	for result, want := range map[string]float64{
		"committed": 2, "duplicate": 1, "out_of_order_sequence": 1, "topic_not_found": 1, "gave_up": 1, "not_owner": 1,
		"unavailable": 0, "unknown_result": 0, "unknown_producer": 0, "invalid_request": 0,
	} {
		if n, ok := got[fmt.Sprintf("pipberry_appends_total{result=%q}", result)]; !ok || n != want {
			t.Errorf("%v appends were %s (there: %t), want %v", n, result, ok, want)
		}
	}
}

func TestEveryCommitOutcomeIsCounted(t *testing.T) {
	bucket := memory.New(memory.Config{})
	s := serve(t, bucket, HTTPConfig{})
	b := startAgent(t, bucket, "agent-b")
	mustCreate(t, s.agent, "orders", 1)
	produce := func(seq uint64, want core.Code) writer.Result {
		return mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: seq, Records: recs("r", 1)}, want)
	}
	produce(0, core.Committed)
	bucket.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/log/", Times: 1, Fault: memory.Fault{Mask: store.Ambiguous}})
	produce(1, core.Committed)
	if res, _, err := b.TakeOver(testCtx(t), "orders", 0); err != nil || res.Code != core.OK {
		t.Fatalf("%+v %v", res, err)
	}
	fenced := produce(2, core.NotOwner)
	if fenced.Attempt == nil || fenced.Attempt.ID == "" {
		t.Errorf("a refusal without the attempt it ended: %+v", fenced)
	}
	got := scrape(t, s.url, "")
	for o, want := range map[writer.Outcome]float64{writer.Committed: 2, writer.ReadBackOurs: 1, writer.Fenced: 1, writer.Impossible: 0, writer.Uncertain: 0, writer.Refused: 0} {
		if n, ok := got[outcomeCount(o)]; !ok || n != want {
			t.Errorf("%v commits were %s, want %v", n, o, want)
		}
	}
	if g := genesisOf(t, bucket, "orders.g0"); g.Kind != format.KindGenesis {
		t.Fatal("no genesis")
	}
}

// Whoever looks at a group sees who has it, how far it is and how often it
// moved, from the agent that has it and from the one that had it.
func TestAGroupIsShownWhereItIsAndWhereItWas(t *testing.T) {
	bucket := memory.New(memory.Config{})
	s := serve(t, bucket, HTTPConfig{})
	b := startAgent(t, bucket, "agent-b")
	mustCreate(t, s.agent, "orders", 1)
	mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: 0, Records: recs("r", 1)}, core.Committed)
	at := func(a *Agent) func() map[string]float64 {
		srv := httptest.NewServer(NewHandler(a, HTTPConfig{}))
		t.Cleanup(srv.Close)
		return func() map[string]float64 { return scrape(t, srv.URL, "") }
	}
	atA, atB := at(s.agent), at(b)
	const cg = `{cg="orders.g0"}`
	shows(t, "the first owner", atA, map[string]float64{
		`pipberry_group_state{cg="orders.g0",state="serving"}`: 1, "pipberry_head_generation" + cg: 2, "pipberry_epoch" + cg: 1,
		`pipberry_takeovers_total{cg="orders.g0",reason="takeover"}`: 0, `pipberry_stepdowns_total{cg="orders.g0",reason="fenced"}`: 0,
		`pipberry_buffer_bytes{scope="group",cg="orders.g0"}`: 0, `pipberry_buffer_bytes{scope="agent"}`: 0, `pipberry_buffer_limit_bytes{scope="agent"}`: 512 << 20,
	})
	if res, _, err := b.TakeOver(testCtx(t), "orders", 0); err != nil || res.Code != core.OK {
		t.Fatalf("%+v %v", res, err)
	}
	mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: 1, Records: recs("r", 1)}, core.NotOwner)
	shows(t, "who had it", atA, map[string]float64{`pipberry_group_state{cg="orders.g0",state="fenced"}`: 1, `pipberry_stepdowns_total{cg="orders.g0",reason="fenced"}`: 1},
		`pipberry_group_state{cg="orders.g0",state="serving"}`, "pipberry_head_generation"+cg, "pipberry_epoch"+cg)
	shows(t, "who has it", atB, map[string]float64{
		`pipberry_group_state{cg="orders.g0",state="serving"}`: 1, "pipberry_head_generation" + cg: 3, "pipberry_epoch" + cg: 2,
		`pipberry_takeovers_total{cg="orders.g0",reason="takeover"}`: 1, `pipberry_takeovers_total{cg="orders.g0",reason="handoff"}`: 0,
	})
	if res, _, err := b.HandOff(testCtx(t), "orders", 0, "agent-a", true); err != nil || res.Code != core.OK {
		t.Fatalf("%+v %v", res, err)
	}
	if res, _, err := s.agent.TakeOver(testCtx(t), "orders", 0); err != nil || res.Code != core.OK {
		t.Fatalf("%+v %v", res, err)
	}
	shows(t, "who gave it back", atB, map[string]float64{`pipberry_stepdowns_total{cg="orders.g0",reason="handoff"}`: 1, `pipberry_stepdowns_total{cg="orders.g0",reason="fenced"}`: 0})
	shows(t, "who got it back", atA, map[string]float64{"pipberry_epoch" + cg: 3, `pipberry_takeovers_total{cg="orders.g0",reason="handoff"}`: 1})
}

func TestAHaltedGroupIsShown(t *testing.T) {
	bucket := memory.New(memory.Config{})
	s := serve(t, bucket, HTTPConfig{})
	mustCreate(t, s.agent, "orders", 1)
	bucket.Inject(memory.Rule{Op: store.OpPut, Prefix: "cg/orders.g0/log/", Fault: memory.Fault{Reject: store.Fatal}})
	mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: 0, Records: recs("r", 1)}, core.Unavailable)
	shows(t, "a halted group", func() map[string]float64 { return scrape(t, s.url, "") }, map[string]float64{
		`pipberry_group_state{cg="orders.g0",state="halted"}`:      1,
		`pipberry_stepdowns_total{cg="orders.g0",reason="halted"}`: 1,
		`pipberry_alerts_total{code="store_refused"}`:              1,
		`pipberry_alerts_total{code="corrupt_chain"}`:              0,
		`pipberry_commit_outcomes_total{outcome="refused"}`:        1,
	})
}

// An agent that dies takes its metrics with it, so the others have to say that
// its groups have nobody.
func TestTheClusterIsCountedByEachAgent(t *testing.T) {
	bucket := memory.New(memory.Config{})
	a, b := startLive(t, bucket, "agent-a"), startLive(t, bucket, "agent-b")
	mustCreate(t, a, "orders", 4)
	waitMembers(t, b, "agent-a", "agent-b")
	eventually(t, "both have groups", func() bool { return assigned(t, bucket, "orders", 4, "agent-a", "agent-b") })
	srv := httptest.NewServer(NewHandler(b, HTTPConfig{}))
	defer srv.Close()
	eventually(t, "b counts them all as owned", func() bool {
		got := scrape(t, srv.URL, "")
		return got[`pipberry_cluster_agents{state="live"}`] == 2 && got[`pipberry_cluster_groups{owned="true"}`] == 4 && got[`pipberry_cluster_groups{owned="false"}`] == 0
	})
	a.Close()
	eventually(t, "b misses a", func() bool { return scrape(t, srv.URL, "")[`pipberry_cluster_agents{state="live"}`] == 1 })
	eventually(t, "b has them all", func() bool { return scrape(t, srv.URL, "")[`pipberry_cluster_groups{owned="true"}`] == 4 })
}

// A consumer that waits at the head for the next record waits for a producer,
// not for the agent, and a poll that brings nothing back says little.
func TestFetchesAreTimedWithoutTheWaitForRecords(t *testing.T) {
	s := serve(t, memory.New(memory.Config{}), HTTPConfig{})
	mustCreate(t, s.agent, "orders", 1)
	mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: 0, Records: recs("r", 1)}, core.Committed)
	fetch := func(f reader.Fetch, records int) {
		t.Helper()
		f.Topic = "orders"
		res, err := s.agent.Fetch(testCtx(t), f)
		if err != nil || res.Code != core.OK || len(res.Records) != records {
			t.Errorf("fetch at %d: %+v %v", f.Offset, res, err)
		}
	}
	fetch(reader.Fetch{Mode: reader.Fresh}, 1)
	fetch(reader.Fetch{Offset: 1, MaxWait: 20 * time.Millisecond}, 0)
	done := make(chan struct{})
	go func() {
		defer close(done)
		fetch(reader.Fetch{Offset: 1, MaxWait: 20 * time.Second}, 1)
	}()
	const waits = 600 * time.Millisecond
	time.Sleep(waits)
	mustProduce(t, s.agent, writer.Produce{Topic: "orders", Producer: producerA, Seq: 1, Records: recs("r", 1)}, core.Committed)
	<-done
	got := scrape(t, s.url, "")
	for mode, want := range map[string]float64{"cached": 1, "fresh": 1} {
		if n := got[fmt.Sprintf(`pipberry_fetch_latency_seconds_count{mode=%q}`, mode)]; n != want {
			t.Errorf("%v %s fetches, want %v", n, mode, want)
		}
	}
	if sum := got[`pipberry_fetch_latency_seconds_sum{mode="cached"}`]; sum >= waits.Seconds() {
		t.Errorf("%vs for a fetch that mostly waited for its record", sum)
	}
}
