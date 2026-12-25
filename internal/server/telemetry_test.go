package server

import (
	"fmt"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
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
