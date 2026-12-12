package writer

import (
	"testing"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/chain"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func statuses(effects []core.Effect) map[core.ClientRef]Status {
	out := map[core.ClientRef]Status{}
	for _, r := range all[core.Reply](effects) {
		if st, ok := r.Body.(Status); ok {
			out[r.To] = st
		}
	}
	return out
}

func TestDescribeWaitsForGenesis(t *testing.T) {
	s := newStepper(t, testConfig())
	put := one[core.StorePut](t, s.send(core.Start{}))
	if got := statuses(s.send(core.Request{From: 7, Body: Describe{}})); len(got) != 0 {
		t.Fatalf("answered %+v while genesis was in flight", got)
	}
	got := statuses(s.send(core.StoreResult{ID: put.ID, Outcome: store.OK}))
	st, ok := got[7]
	if !ok || st.Phase != "serving" || st.Head != 1 || st.Epoch != 1 || st.Owner != "agent-a" {
		t.Fatalf("status %+v", got)
	}
	if len(st.Partitions) != 1 || st.Partitions[0].Ref != p0 || st.Partitions[0].Next != 0 {
		t.Fatalf("partitions %+v", st.Partitions)
	}
}

func TestDescribeAnswersAFailedGenesis(t *testing.T) {
	s := newStepper(t, testConfig())
	put := one[core.StorePut](t, s.send(core.Start{}))
	s.send(core.Request{From: 7, Body: Describe{}})
	got := statuses(s.send(core.StoreResult{ID: put.ID, Outcome: store.Fatal}))
	if st := got[7]; st.Phase != "halted" || st.Reason == "" {
		t.Fatalf("status %+v", got)
	}
}

func TestDescribeShowsCommittedState(t *testing.T) {
	s := newStepper(t, testConfig())
	put := s.toCommit(produce(prodA, 0, 3))
	s.result(put.ID, store.OK, nil)
	st := statuses(s.send(core.Request{From: 9, Body: Describe{}}))[9]
	if st.Head != 2 || st.Partitions[0].Next != 3 || st.Phase != "serving" {
		t.Fatalf("status %+v", st)
	}
}

func TestDescribeNamesTheOwnerOfAFencedGroup(t *testing.T) {
	st := chain.New(testConfig().Producers)
	g := &format.Commit{Format: 1, Cluster: "c1", CG: "orders.g0", Gen: 1, Kind: format.KindGenesis, Epoch: 1,
		Writer: format.Writer{Agent: "agent-b", Attempt: format.NewULID(1, [10]byte{})}, Genesis: &format.Genesis{Owner: "agent-b", Partitions: []format.PartitionRef{p0}}}
	raw, err := format.EncodeCommit(g)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Apply(g, raw); err != nil {
		t.Fatal(err)
	}
	w, err := New(testConfig(), st)
	if err != nil {
		t.Fatal(err)
	}
	s := &stepper{t: t, w: w, env: newStepper(t, testConfig()).env}
	got := statuses(s.send(core.Request{From: 3, Body: Describe{}}))[3]
	if got.Phase != "fenced" || got.Owner != "agent-b" || got.Head != 1 {
		t.Fatalf("status %+v", got)
	}
}
