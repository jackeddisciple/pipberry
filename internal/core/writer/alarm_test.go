package writer

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// alarm checks the one alert in effects and returns its objects by key.
func alarm(t *testing.T, effects []core.Effect, code core.AlertCode) map[string][]byte {
	t.Helper()
	a := one[core.Alert](t, effects)
	if a.Code != code {
		t.Fatalf("alert %s (%s), want %s", a.Code, a.Reason, code)
	}
	objs := map[string][]byte{}
	for _, o := range a.Objects {
		objs[o.Key] = o.Body
	}
	var dump struct {
		Agent string `json:"agent"`
		Phase string `json:"phase"`
		Head  uint64 `json:"head"`
		Epoch uint64 `json:"epoch"`
	}
	if err := json.Unmarshal(objs[stateObject], &dump); err != nil || dump.Agent != "agent-a" || dump.Phase != "halted" || dump.Epoch == 0 {
		t.Fatalf("state dump %s: %v", objs[stateObject], err)
	}
	return objs
}

func TestASameEpochForeignRecordAlertsWithBothRecords(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	theirs := foreignRecord(t, s, format.KindSeal, 1)
	objs := alarm(t, s.result(get.ID, store.OK, theirs), core.AlertImpossible)
	if !bytes.Equal(objs[put.Key], theirs) || !bytes.Equal(objs[attemptObject], put.Body) {
		t.Fatalf("the alert must carry the record found and the one we sent: %v", keys(objs))
	}
}

func TestReadAfterWriteViolationAlerts(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	objs := alarm(t, s.result(get.ID, store.NotFound, nil), core.AlertReadAfterWrite)
	if !bytes.Equal(objs[attemptObject], put.Body) {
		t.Fatalf("objects %v", keys(objs))
	}
}

func TestAnUnreadableRecordInOurSlotAlertsAsCorrupt(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	objs := alarm(t, s.result(get.ID, store.OK, []byte("{not a record")), core.AlertCorruptChain)
	if string(objs[put.Key]) != "{not a record" {
		t.Fatalf("objects %v", keys(objs))
	}
}

func TestStoreRefusalsAlert(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	alarm(t, s.result(put.ID, store.Fatal, nil), core.AlertStoreRefused)

	s = newStepper(t, testConfig())
	s.started()
	seg := one[core.StorePut](t, s.retryAfter(s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})))
	alarm(t, s.result(seg.ID, store.Fatal, nil), core.AlertStoreRefused)

	s = newStepper(t, testConfig())
	put = s.toCommit(produce(prodA, 0, 1))
	get := one[core.StoreGet](t, s.result(put.ID, store.PreconditionFailed, nil))
	alarm(t, s.result(get.ID, store.Fatal, nil), core.AlertStoreRefused)
}

func TestASegmentWhoseIntentsOmitTheSlotIsNeverReferenced(t *testing.T) {
	for name, intents := range map[string][]format.Intent{
		"other slot":  {{CG: "orders.g0", Gen: 7}},
		"other group": {{CG: "audit.g0", Gen: 2}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStepper(t, testConfig())
			s.started()
			seg := one[core.StorePut](t, s.retryAfter(s.send(core.Request{From: 1, Body: produce(prodA, 0, 1)})))
			f := s.w.sealed
			hdr, _, err := format.DecodeSegmentHeader(f.seg.Body)
			if err != nil {
				t.Fatal(err)
			}
			hdr.Intents = intents
			seg2, _, err := format.EncodeSegment(hdr, []format.Block{{Topic: "orders", Producer: prodA, Records: records(1, "x")}})
			if err != nil {
				t.Fatal(err)
			}
			f.seg.Body = seg2
			effects := s.result(seg.ID, store.OK, nil)
			if puts := all[core.StorePut](effects); len(puts) != 0 {
				t.Fatalf("a commit referenced the segment: %s", puts[0].Key)
			}
			if r := replies(effects); r[1].Code != core.Unavailable {
				t.Fatalf("nothing was committed, so the answer is UNAVAILABLE: %+v", r)
			}
			objs := alarm(t, effects, core.AlertImpossible)
			if !bytes.Equal(objs[seg.Key], seg2) {
				t.Fatalf("objects %v", keys(objs))
			}
		})
	}
}

func TestAnUncertainWriterAlertsOnceAndKeepsTheRecord(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 1))
	one[core.SetTimer](t, s.result(put.ID, store.Ambiguous, nil))
	a := one[core.Alert](t, s.send(core.TimerFired{ID: deadlineTimer(t, s)}))
	if a.Code != core.AlertUncertain || len(a.Objects) != 2 || a.Objects[0].Key != put.Key || !bytes.Equal(a.Objects[0].Body, put.Body) || a.Objects[1].Key != stateObject {
		t.Fatalf("alert %+v", a)
	}
}

func keys(m map[string][]byte) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}
