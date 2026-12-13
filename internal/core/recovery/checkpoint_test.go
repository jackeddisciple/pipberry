package recovery_test

import (
	"bytes"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/recovery"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

func corruptAlerts(t *testing.T, w *world) []core.Alert {
	t.Helper()
	var out []core.Alert
	for _, a := range w.d.Alerts() {
		if a.Code != core.AlertCorruptCheckpoint {
			t.Fatalf("unexpected alert %s: %s", a.Code, a.Reason)
		}
		out = append(out, a.Alert)
	}
	return out
}

// TestACheckpointEqualsReplayFromGenesis is INV-12 through recovery: the
// state rebuilt from the newest checkpoint plus the records after it is the
// state a full replay gives, at a fraction of the reads.
func TestACheckpointEqualsReplayFromGenesis(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(60)
	raws := writeCheckpoints(t, w.s, 20, 40)
	full := w.recover(recovery.Config{Cluster: cluster, CG: cg, NoCheckpoints: true})
	ok(t, full)
	if full.Checkpoint != nil || full.Report.Applied != 61 || full.Report.Checkpoint != "" {
		t.Fatalf("without checkpoints: %+v", full.Report)
	}
	for _, hint := range []bool{false, true} {
		if hint {
			w.hint(format.Hint{HeadAtLeast: 61})
		}
		r := w.recover(config())
		ok(t, r)
		sameState(t, w.model(), r.State)
		sameState(t, w.model(), full.State)
		key := format.CheckpointKey(cg, 40)
		want := recovery.CheckpointRef{Key: key, Gen: 40, SHA256: format.SumSHA256(raws[40])}
		if r.Checkpoint == nil || *r.Checkpoint != want {
			t.Fatalf("started from %+v, want %+v", r.Checkpoint, want)
		}
		rep := r.Report
		if rep.Checkpoint != key || rep.Applied != 21 || rep.Rejected != 0 || rep.Gets > 1+2+21 {
			t.Fatalf("hint %v: report %+v", hint, rep)
		}
		if r.Delta.From != 40 || len(r.Delta.Commits) != 21 || r.Delta.Commits[0].Gen != 41 {
			t.Fatalf("delta from %d with %d commits", r.Delta.From, len(r.Delta.Commits))
		}
	}
	if n := len(w.d.Alerts()); n != 0 {
		t.Fatalf("%d alerts", n)
	}
}

func TestColdRecoveryReadsOneCheckpointAndTheRecordsAfterIt(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(1250)
	writeCheckpoints(t, w.s, 1000)
	w.hint(format.Hint{HeadAtLeast: 1200})
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
	rep := r.Report
	// The hint plans GETs to 1200; probes find the last 51 and the end.
	if rep.Applied != 251 || rep.Gets != 1+2+200 || rep.Lists != 1 || rep.Probes != 52 {
		t.Fatalf("report %+v", rep)
	}
}

func TestADamagedCheckpointFallsBackToAnOlderOne(t *testing.T) {
	cases := map[string]func(w *world, raw []byte) []byte{
		"bit flip": func(_ *world, raw []byte) []byte {
			b := bytes.Clone(raw)
			b[len(b)/3] ^= 0x04
			return b
		},
		"truncated": func(_ *world, raw []byte) []byte { return raw[:len(raw)/2] },
		"record hash": func(w *world, raw []byte) []byte {
			return reencode(w.t, raw, func(ck *format.Checkpoint) { ck.SHA256 = format.SumSHA256([]byte("another record")) })
		},
		"other group": func(w *world, raw []byte) []byte {
			return reencode(w.t, raw, func(ck *format.Checkpoint) { ck.CG = "orders.g7" })
		},
		"epoch": func(w *world, raw []byte) []byte {
			return reencode(w.t, raw, func(ck *format.Checkpoint) { ck.Epoch++ })
		},
	}
	for name, damage := range cases {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, memory.Config{})
			w.seed(30)
			raws := writeCheckpoints(t, w.s, 10, 25)
			bad := damage(w, raws[25])
			w.put(format.CheckpointKey(cg, 25), bad)
			r := w.recover(config())
			ok(t, r)
			sameState(t, w.model(), r.State)
			if r.Checkpoint == nil || r.Checkpoint.Gen != 10 || r.Report.Rejected != 1 || r.Report.Applied != 21 {
				t.Fatalf("checkpoint %+v, report %+v", r.Checkpoint, r.Report)
			}
			al := corruptAlerts(t, w)
			if len(al) != 1 || len(al[0].Objects) != 1 || !bytes.Equal(al[0].Objects[0].Body, bad) {
				t.Fatalf("alerts %+v", al)
			}
		})
	}
}

// A checkpoint that matches its record but not the chain's state is found
// out by the record after it, and recovery replays from genesis.
func TestACheckpointTheChainDoesNotContinueIsDropped(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(30)
	raws := writeCheckpoints(t, w.s, 10, 25)
	w.put(format.CheckpointKey(cg, 25), reencode(t, raws[25], func(ck *format.Checkpoint) { ck.Partitions[0].Next++ }))
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
	if r.Checkpoint != nil || r.Report.Rejected != 1 || r.Report.Applied != 31 || r.Delta.From != 0 || len(r.Delta.Commits) != 30 {
		t.Fatalf("checkpoint %+v, report %+v", r.Checkpoint, r.Report)
	}
	if al := corruptAlerts(t, w); len(al) != 1 || al[0].Objects[0].Key != format.LogKey(cg, 26) {
		t.Fatalf("alerts %+v", al)
	}
}

func TestACheckpointForARecordThatDoesNotExistIsRejected(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(12)
	raws := writeCheckpoints(t, w.s, 5, 12)
	w.put(format.CheckpointKey(cg, 90), reencode(t, raws[12], func(ck *format.Checkpoint) { ck.Gen = 90 }))
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
	if r.Checkpoint.Gen != 12 || r.Report.Rejected != 1 || len(corruptAlerts(t, w)) != 1 {
		t.Fatalf("checkpoint %+v, report %+v", r.Checkpoint, r.Report)
	}
}

func TestTooManyBadCheckpointsReplayFromGenesis(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(20)
	gens := []uint64{4, 8, 12, 16, 20}
	for gen, raw := range writeCheckpoints(t, w.s, gens...) {
		w.put(format.CheckpointKey(cg, gen), raw[:len(raw)-3])
	}
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
	if r.Checkpoint != nil || r.Report.Rejected != recovery.MaxFallbacks+1 || r.Report.Applied != 21 || r.Delta.From != 0 {
		t.Fatalf("checkpoint %+v, report %+v", r.Checkpoint, r.Report)
	}
}

func TestCheckpointReadsRetryAndAPrunedOneIsSkipped(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(30)
	writeCheckpoints(t, w.s, 10, 20, 30)
	w.s.Inject(
		memory.Rule{Op: store.OpList, Prefix: "cg/" + cg + "/ckpt/", Times: 2, Fault: memory.Fault{Reject: store.Throttled}},
		memory.Rule{Op: store.OpGet, Key: format.CheckpointKey(cg, 30), Fault: memory.Fault{Reject: store.NotFound}},
		memory.Rule{Op: store.OpGet, Key: format.CheckpointKey(cg, 20), Times: 2, Fault: memory.Fault{Reject: store.Ambiguous}},
		memory.Rule{Op: store.OpGet, Key: format.LogKey(cg, 20), Times: 1, Fault: memory.Fault{Reject: store.Transient}},
	)
	r := w.recover(config())
	ok(t, r)
	sameState(t, w.model(), r.State)
	if r.Checkpoint == nil || r.Checkpoint.Gen != 20 || r.Report.Rejected != 0 || len(w.d.Alerts()) != 0 {
		t.Fatalf("checkpoint %+v, report %+v, alerts %v", r.Checkpoint, r.Report, w.d.Alerts())
	}
}

func TestARefusedCheckpointReadFailsTheRun(t *testing.T) {
	w := newWorld(t, memory.Config{})
	w.seed(10)
	writeCheckpoints(t, w.s, 5)
	w.s.Inject(memory.Rule{Op: store.OpGet, Key: format.CheckpointKey(cg, 5), Fault: memory.Fault{Reject: store.Fatal}})
	if r := w.recover(config()); r.Code != core.Unavailable {
		t.Fatalf("got %+v", r)
	}
	w.s.ClearFaults()
	w.s.Inject(memory.Rule{Op: store.OpList, Prefix: "cg/" + cg + "/ckpt/", Fault: memory.Fault{Reject: store.Fatal}})
	r := w.recover(config())
	ok(t, r)
	if r.Checkpoint != nil || r.Report.Applied != 11 {
		t.Fatalf("a refused listing replays from genesis: %+v", r.Report)
	}
}

func reencode(t testing.TB, raw []byte, change func(*format.Checkpoint)) []byte {
	t.Helper()
	ck, err := format.DecodeCheckpoint(raw)
	if err != nil {
		t.Fatal(err)
	}
	change(ck)
	out, err := format.EncodeCheckpoint(ck)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
