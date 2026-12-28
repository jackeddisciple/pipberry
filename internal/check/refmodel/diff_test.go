package refmodel

import (
	"reflect"
	"strings"
	"testing"

	"github.com/jackeddisciple/pipberry/internal/format"
)

func sampleState() State {
	return State{
		Cluster: "sim", CG: "orders.g0", Head: 5, HeadHash: format.Hash{0x19, 0xde, 0x47}, Epoch: 1, Owner: "agent-b",
		Partitions: []PartitionState{{Topic: "orders", NextOffset: 4}, {Topic: "orders", Partition: 1, NextOffset: 9, LogStart: 2}},
		Producers: []ProducerState{
			{Topic: "orders", ID: format.UUID{0x25}, LastWriteMs: 278, Recent: []Batch{{First: 3, Last: 3}}},
			{Topic: "orders", ID: format.UUID{0x83}, LastSeq: 1, LastWriteMs: 251, Recent: []Batch{{First: 0, Last: 0}, {Seq: 1, First: 1, Last: 2}}},
		},
	}
}

func TestDiffReads(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*State)
		want   string
	}{
		"nothing": {func(*State) {}, ""},
		"another owner": {func(s *State) { s.Epoch, s.Owner, s.HeadHash = 2, "agent-a", format.Hash{0x99} },
			`head hash 9900000000000000, not 19de470000000000; epoch 2, not 1; owner "agent-a", not "agent-b"`},
		"a shorter log":    {func(s *State) { s.Partitions[0].NextOffset = 3 }, "orders/0 next offset 3, not 4"},
		"a partition less": {func(s *State) { s.Partitions = s.Partitions[:1] }, "orders/1 is missing"},
		"one that is new":  {func(s *State) { s.Partitions[0].Topic = "events" }, "events/0 is not in the log; orders/0 is missing"},
		"no producers": {func(s *State) { s.Producers = nil },
			"producer 25000000-0000-0000-0000-000000000000 of orders/0 is missing; producer 83000000-0000-0000-0000-000000000000 of orders/0 is missing"},
		"a batch forgotten": {func(s *State) { s.Producers[1].Recent = s.Producers[1].Recent[1:] },
			"producer 83000000-0000-0000-0000-000000000000 of orders/0 recent batches [seq 1 at 1..2], not [seq 0 at 0..0 seq 1 at 1..2]"},
		"most of it": {func(s *State) {
			for i := range uint32(20) {
				s.Partitions = append(s.Partitions, PartitionState{Topic: "orders", Partition: i + 2})
			}
		}, "orders/2 is not in the log; orders/3 is not in the log; orders/4 is not in the log; orders/5 is not in the log; orders/6 is not in the log; orders/7 is not in the log; orders/8 is not in the log; orders/9 is not in the log; and 12 more"},
	} {
		got := sampleState()
		tc.change(&got)
		if s := Diff(sampleState(), got); s != tc.want {
			t.Errorf("%s reads\n%s\nwant\n%s", name, s, tc.want)
		}
	}
}

// A field that Diff does not know would make two states differ without a word.
func TestDiffKnowsEveryField(t *testing.T) {
	var visit func(v reflect.Value, path string, base State, s *State)
	seen := 0
	visit = func(v reflect.Value, path string, base State, s *State) {
		if v.Kind() == reflect.Struct {
			for i := range v.NumField() {
				visit(v.Field(i), path+"."+v.Type().Field(i).Name, base, s)
			}
			return
		}
		if v.Kind() == reflect.Slice {
			visit(v.Index(0), path+"[0]", base, s)
			return
		}
		old := reflect.ValueOf(v.Interface())
		switch v.Kind() {
		case reflect.String:
			v.SetString(v.String() + "x")
		case reflect.Bool:
			v.SetBool(!v.Bool())
		case reflect.Uint32, reflect.Uint64:
			v.SetUint(v.Uint() + 1)
		case reflect.Int64:
			v.SetInt(v.Int() + 1)
		case reflect.Array:
			v.Index(0).SetUint(v.Index(0).Uint() + 1)
		default:
			t.Fatalf("%s is a %s", path, v.Kind())
		}
		if d := Diff(base, *s); d == "" || strings.Contains(d, "%!") {
			t.Errorf("%s changed and Diff says %q", path, d)
		}
		v.Set(old)
		seen++
	}
	s := sampleState()
	visit(reflect.ValueOf(&s).Elem(), "State", sampleState(), &s)
	if !reflect.DeepEqual(s, sampleState()) || seen < 20 {
		t.Fatalf("%d fields seen, %+v", seen, s)
	}
}
