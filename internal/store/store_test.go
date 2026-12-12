package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestOpsHaveNamesAndBillingClasses(t *testing.T) {
	want := map[Op]Class{OpPut: ClassA, OpList: ClassA, OpGet: ClassB, OpHead: ClassB, OpDelete: ClassFree}
	if len(Ops()) != len(want) {
		t.Fatalf("Ops() = %v", Ops())
	}
	for _, op := range Ops() {
		if !op.Valid() || op.Class() != want[op] || strings.HasPrefix(op.String(), "invalid") {
			t.Errorf("%v: valid=%v class=%v", op, op.Valid(), op.Class())
		}
	}
	if Op(0).Valid() || Op(0).Class() != 0 || Class(0).String() != "invalid(0)" {
		t.Fatal("zero op or class looks valid")
	}
	for _, c := range []Class{ClassA, ClassB, ClassFree} {
		if strings.HasPrefix(c.String(), "invalid") {
			t.Errorf("class %d unnamed", c)
		}
	}
}

func TestCounterTotalsByOpAndClass(t *testing.T) {
	var c Counter
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 100 {
				c.Add(OpPut)
				c.Add(OpGet)
				c.Add(OpGet)
				c.Add(OpList)
				c.Add(OpHead)
				c.Add(OpDelete)
			}
		})
	}
	wg.Wait()
	u := c.Usage()
	if u.Put != 1600 || u.Get != 3200 || u.List != 1600 || u.Head != 1600 || u.Delete != 1600 {
		t.Fatalf("usage %+v", u)
	}
	if u.ByClass(ClassA) != 3200 || u.ByClass(ClassB) != 4800 || u.ByClass(ClassFree) != 1600 || u.Total() != 9600 {
		t.Fatalf("classes A=%d B=%d free=%d total=%d", u.ByClass(ClassA), u.ByClass(ClassB), u.ByClass(ClassFree), u.Total())
	}
	before := u
	c.Add(OpPut)
	if d := c.Usage().Sub(before); d != (Usage{Put: 1}) || d.Count(OpPut) != 1 || d.Count(OpGet) != 0 {
		t.Fatalf("delta %+v", d)
	}
	if got := (Usage{Put: 2, Get: 1}).String(); got != "put=2 get=1 head=0 list=0 delete=0 (A=2 B=1)" {
		t.Fatalf("String() = %q", got)
	}
	if sum := (Usage{Put: 1, Get: 2}).Add(Usage{Put: 3, List: 1, Delete: 4}); sum != (Usage{Put: 4, Get: 2, List: 1, Delete: 4}) {
		t.Fatalf("Add = %+v", sum)
	}
	js, err := json.Marshal(Usage{Put: 2, Get: 1, List: 1})
	if err != nil || string(js) != `{"put":2,"get":1,"head":0,"list":1,"delete":0,"class_a":3,"class_b":1}` {
		t.Fatalf("json %s %v", js, err)
	}
	var back Usage
	if err := json.Unmarshal(js, &back); err != nil || back != (Usage{Put: 2, Get: 1, List: 1}) {
		t.Fatalf("round trip %+v %v", back, err)
	}
	var nilCounter *Counter
	nilCounter.Add(OpPut)
	if nilCounter.Usage() != (Usage{}) {
		t.Fatal("nil counter counted")
	}
}

func TestRequestValidation(t *testing.T) {
	if err := (PutRequest{Key: "k"}).Validate(); err != nil {
		t.Fatal(err)
	}
	if (PutRequest{Key: ""}).Validate() == nil || (PutRequest{Key: "k", Cond: IfMatch("")}).Validate() == nil {
		t.Fatal("bad put accepted")
	}
	if err := (GetRequest{Key: "k", Range: &ByteRange{Off: 1, Len: 2}}).Validate(); err != nil {
		t.Fatal(err)
	}
	if (GetRequest{Key: "k", Range: &ByteRange{}}).Validate() == nil || (GetRequest{}).Validate() == nil {
		t.Fatal("bad get accepted")
	}
	if (ListRequest{Prefix: "/x"}).Validate() == nil || (ListRequest{StartAfter: "\x01"}).Validate() == nil || (ListRequest{Max: -1}).Validate() == nil {
		t.Fatal("bad list accepted")
	}
	for max, want := range map[int]int{0: MaxListKeys, 7: 7, MaxListKeys + 1: MaxListKeys} {
		if got := (ListRequest{Max: max}).Limit(); got != want {
			t.Errorf("Limit(%d) = %d", max, got)
		}
	}
	r := Invalid(errors.New("boom"))
	if r.Outcome != Fatal || r.Code != "InvalidRequest" || r.Err == nil {
		t.Fatalf("Invalid() = %+v", r)
	}
}

func TestResultStringAndKeys(t *testing.T) {
	r := Result{Outcome: OK, Objects: []ObjectInfo{{Key: "a"}, {Key: "b"}}}
	if !slices.Equal(r.Keys(), []string{"a", "b"}) {
		t.Fatalf("keys %v", r.Keys())
	}
	if s := (Result{Outcome: OK, ETag: `"e"`, Size: 3}).String(); s != `ok etag="e" size=3` {
		t.Fatalf("String() = %q", s)
	}
	f := Result{Outcome: PreconditionFailed, Status: 412, Code: "PreconditionFailed", Err: errors.New("taken")}
	if s := f.String(); s != "precondition_failed status=412 code=PreconditionFailed: taken" {
		t.Fatalf("String() = %q", s)
	}
}

// pager serves a sorted key list one page at a time, like ListObjectsV2.
type pager struct {
	Store
	keys  []string
	calls int
	fail  int
	twist func(Result) Result
}

func (p *pager) List(_ context.Context, req ListRequest) Result {
	p.calls++
	if p.calls == p.fail {
		return Result{Outcome: Throttled, Status: 503, Code: "SlowDown"}
	}
	var r Result
	r.Outcome = OK
	for _, k := range p.keys {
		if !strings.HasPrefix(k, req.Prefix) || k <= req.StartAfter {
			continue
		}
		if len(r.Objects) == req.Limit() {
			r.Truncated = true
			break
		}
		r.Objects = append(r.Objects, ObjectInfo{Key: k})
	}
	if p.twist != nil {
		r = p.twist(r)
	}
	return r
}

func TestListAllWalksEveryPage(t *testing.T) {
	var keys []string
	for i := range 23 {
		keys = append(keys, fmt.Sprintf("log/%03d", i))
	}
	keys = append(keys, "other/x")
	p := &pager{keys: keys}
	r := ListAll(context.Background(), p, ListRequest{Prefix: "log/", StartAfter: "log/004", Max: 5})
	if r.Outcome != OK || r.Truncated {
		t.Fatalf("result %v", r)
	}
	if !slices.Equal(r.Keys(), keys[5:23]) || p.calls != 4 {
		t.Fatalf("keys %v after %d calls", r.Keys(), p.calls)
	}
}

func TestListAllStopsOnFailureAndOnBrokenPages(t *testing.T) {
	keys := []string{"a", "b", "c", "d", "e"}
	if r := ListAll(context.Background(), &pager{keys: keys, fail: 2}, ListRequest{Max: 2}); r.Outcome != Throttled {
		t.Fatalf("failed page: %v", r)
	}
	stuck := &pager{keys: keys, twist: func(r Result) Result { r.Objects = nil; r.Truncated = true; return r }}
	if r := ListAll(context.Background(), stuck, ListRequest{Max: 2}); r.Outcome != Fatal || stuck.calls != 1 {
		t.Fatalf("no progress: %v after %d calls", r, stuck.calls)
	}
	unsorted := &pager{keys: keys, twist: func(r Result) Result { slices.Reverse(r.Objects); return r }}
	if r := ListAll(context.Background(), unsorted, ListRequest{Max: 2}); r.Outcome != Fatal {
		t.Fatalf("out of order page: %v", r)
	}
	if r := ListAll(context.Background(), &pager{keys: keys}, ListRequest{Prefix: "/bad"}); r.Outcome != Fatal || r.Code != "InvalidRequest" {
		t.Fatalf("invalid request: %v", r)
	}
}
