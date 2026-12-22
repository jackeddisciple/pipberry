package history

import (
	"testing"

	"github.com/jackeddisciple/pipberry/internal/format"
)

func TestHashTellsKeysFromValues(t *testing.T) {
	seen := map[uint64]string{}
	for _, kv := range [][2]string{{"", ""}, {"a", ""}, {"", "a"}, {"ab", "c"}, {"a", "bc"}, {"", "abc"}, {"abc", ""}} {
		h := Hash([]byte(kv[0]), []byte(kv[1]))
		if prev, dup := seen[h]; dup {
			t.Fatalf("%q and %q hash alike", prev, kv)
		}
		seen[h] = kv[0] + "|" + kv[1]
	}
	if h := Hash([]byte("a"), []byte("bc")); seen[h] != "a|bc" {
		t.Fatal("one record, two hashes")
	}
}

func TestSplitSortsPartitionsAndKeepsCallOrder(t *testing.T) {
	a, b := format.PartitionRef{Topic: "a", Partition: 1}, format.PartitionRef{Topic: "b"}
	a0 := format.PartitionRef{Topic: "a"}
	op := func(ref format.PartitionRef, call uint64) *Op { return &Op{Ref: ref, Call: Point{Event: call}} }
	parts := Split([]*Op{op(b, 1), op(a, 5), op(a, 2), op(b, 3), op(a0, 9)})
	if len(parts) != 3 || parts[0].Ref != a0 || parts[1].Ref != a || parts[2].Ref != b {
		t.Fatalf("%v", parts)
	}
	if ops := parts[1].Ops; ops[0].Call.Event != 2 || ops[1].Call.Event != 5 {
		t.Fatal("not in call order")
	}
	if len(Split(nil)) != 0 {
		t.Fatal("an empty history has partitions")
	}
}

func TestUntilLeavesLaterAnswersPending(t *testing.T) {
	done := &Op{Outcome: OK, Call: Point{Event: 1}, Return: Point{Event: 4}}
	open := &Op{Outcome: OK, Call: Point{Event: 2}, Return: Point{Event: 9}}
	read := &Op{Kind: Read, Outcome: OK, Call: Point{Event: 3}, Return: Point{Event: 8}, Agent: "a", Records: []uint64{1}, First: 4, End: 5}
	later := &Op{Outcome: OK, Call: Point{Event: 6}, Return: Point{Event: 7}}
	cut := Until([]*Op{done, open, read, later}, 5)
	if len(cut) != 3 || cut[0] != done || cut[1].Outcome != Pending || cut[1].Return != (Point{}) {
		t.Fatalf("%+v", cut)
	}
	if r := cut[2]; r.Outcome != Pending || r.Records != nil || r.End != 0 || r.Agent != "" || r.First != 4 {
		t.Fatalf("a read cut short kept its answer: %+v", r)
	}
	if open.Outcome != OK || read.End != 5 {
		t.Fatal("the original changed")
	}
}
