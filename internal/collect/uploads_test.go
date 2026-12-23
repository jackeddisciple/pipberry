package collect

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

type fakeUploads struct {
	all     []store.Upload
	page    int
	aborted []string
	list    store.Outcome
	abort   map[string]store.Outcome
}

func (f *fakeUploads) ListUploads(_ context.Context, after store.UploadMark) ([]store.Upload, *store.UploadMark, store.Result) {
	if f.list != 0 {
		return nil, nil, store.Result{Outcome: f.list}
	}
	i := slices.IndexFunc(f.all, func(u store.Upload) bool { return u.Key == after.Key && u.ID == after.ID }) + 1
	end := min(i+f.page, len(f.all))
	if end == len(f.all) {
		return f.all[i:], nil, store.Result{Outcome: store.OK}
	}
	return f.all[i:end], &store.UploadMark{Key: f.all[end-1].Key, ID: f.all[end-1].ID}, store.Result{Outcome: store.OK}
}

func (f *fakeUploads) AbortUpload(_ context.Context, key, id string) store.Result {
	f.aborted = append(f.aborted, key+"@"+id)
	if o, ok := f.abort[id]; ok {
		return store.Result{Outcome: o}
	}
	return store.Result{Outcome: store.OK}
}

var now = time.Date(2026, 1, 9, 12, 0, 0, 0, time.UTC)

func uploads() []store.Upload {
	old, young := now.Add(-25*time.Hour), now.Add(-23*time.Hour)
	return []store.Upload{
		{Key: "backup/2026.tar", ID: "0", Started: old},
		{Key: "cg/orders.g0/log/00000000000000000001.json", ID: "1", Started: old},
		{Key: "seg/2026/01/08/10/a.seg", ID: "2", Started: old},
		{Key: "seg/2026/01/08/10/a.seg", ID: "3", Started: young},
		{Key: "seg/2026/01/08/11/b.seg", ID: "4", Started: old},
	}
}

func TestOnlyAbandonedUploadsOfOurKeysAreAborted(t *testing.T) {
	for page := 1; page <= 6; page++ {
		f := &fakeUploads{all: uploads(), page: page}
		dry := AbortUploads(context.Background(), f, now, true, nil)
		if len(f.aborted) != 0 || dry.Abandoned != 3 || dry.Aborted != 0 || dry.Young != 1 {
			t.Fatalf("a dry run aborted %v: %+v", f.aborted, dry)
		}
		var told []string
		r := AbortUploads(context.Background(), f, now, false, func(u store.Upload, why string) { told = append(told, u.ID+why) })
		want := []string{"cg/orders.g0/log/00000000000000000001.json@1", "seg/2026/01/08/10/a.seg@2", "seg/2026/01/08/11/b.seg@4"}
		if !slices.Equal(f.aborted, want) || r != (UploadReport{Abandoned: 3, Aborted: 3, Young: 1}) || !slices.Equal(told, []string{"1", "2", "4"}) {
			t.Fatalf("page %d: aborted %v, told %v: %+v", page, f.aborted, told, r)
		}
	}
}

func TestAnUploadThatCannotBeAbortedIsReported(t *testing.T) {
	f := &fakeUploads{all: uploads(), page: 2, abort: map[string]store.Outcome{"2": store.Transient}}
	var told []string
	r := AbortUploads(context.Background(), f, now, false, func(u store.Upload, why string) { told = append(told, u.ID+" "+why) })
	if r.Aborted != 2 || r.Failed != 1 || len(f.aborted) != 3 || !slices.Contains(told, "2 transient") {
		t.Fatalf("%+v, told %q", r, told)
	}
}

func TestAStoreThatDoesNotListUploadsIsNoError(t *testing.T) {
	for _, o := range []store.Outcome{store.Fatal, store.Transient, store.Exhausted} {
		r := AbortUploads(context.Background(), &fakeUploads{list: o}, now, false, nil)
		if r.Reason != fmt.Sprintf("listing uploads: %v", o) || r.Aborted != 0 {
			t.Fatalf("%v: %+v", o, r)
		}
	}
}
