package writer

import (
	"bytes"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/format"
)

func sized(n int) Produce {
	p := produce(prodA, 0, 1)
	p.Records[0] = format.Record{Value: bytes.Repeat([]byte{'x'}, n)}
	return p
}

// A topic revision changes the record limit of a running writer, for
// requests that arrive after it. A revision older than one applied is stale.
func TestLimitsFollowTheNewestRevision(t *testing.T) {
	s := newStepper(t, testConfig())
	s.started()
	big := 2 << 20
	if got := replies(s.send(core.Request{From: 1, Body: sized(big)}))[1]; got.Code != core.InvalidRequest {
		t.Fatalf("over the default limit: %+v", got)
	}
	if got := s.send(core.Request{From: 2, Body: Limits{Rev: 2, MaxRecordBytes: 3 << 20}}); len(got) != 1 || got[0].(core.Reply).Body != (LimitsResult{}) {
		t.Fatalf("limits answered %+v", got)
	}
	if got := s.send(core.Request{From: 3, Body: sized(big)}); len(all[core.Reply](got)) != 0 {
		t.Fatalf("a record under the raised limit was answered at once: %+v", replies(got))
	}
	s.send(core.Request{From: 4, Body: Limits{Rev: 1, MaxRecordBytes: 1 << 20}})
	p := sized(big)
	p.Seq = 1
	if got := replies(s.send(core.Request{From: 5, Body: p})); got[5].Code != 0 {
		t.Fatalf("a stale revision lowered the limit: %+v", got)
	}
	s.send(core.Request{From: 6, Body: Limits{Rev: 3, MaxRecordBytes: 1 << 10}})
	p = sized(2 << 10)
	p.Seq = 2
	if got := replies(s.send(core.Request{From: 7, Body: p}))[7]; got.Code != core.InvalidRequest {
		t.Fatalf("over the lowered limit: %+v", got)
	}
}

// A record limit above the batch size raises the batch size with it, as at
// construction, so a request holding one such record is accepted.
func TestRaisedLimitsRaiseTheBatchSize(t *testing.T) {
	cfg := testConfig()
	cfg.MaxBatchBytes = 1 << 20
	s := newStepper(t, cfg)
	s.started()
	s.send(core.Request{From: 1, Body: Limits{Rev: 2, MaxRecordBytes: 6 << 20}})
	if got := replies(s.send(core.Request{From: 2, Body: sized(5 << 20)})); got[2].Code != 0 {
		t.Fatalf("one record under the limit: %+v", got)
	}
}
