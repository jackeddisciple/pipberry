package server

import (
	"testing"

	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/internal/core"
)

// The wire enum and the core codes are one closed set: same numbers, same
// names, nothing extra on either side.
func TestWireResultsMatchCoreCodes(t *testing.T) {
	n := 0
	for c := core.Code(1); c.Valid(); c++ {
		n++
		r := ResultOf(c)
		if want := "RESULT_" + c.String(); r.String() != want {
			t.Errorf("%v maps to %v, want %s", c, r, want)
		}
		if back := CodeOf(r); back != c {
			t.Errorf("%v round trips to %v", c, back)
		}
	}
	if got := len(pipberryv1.Result_name) - 1; got != n {
		t.Fatalf("wire has %d results, core has %d codes", got, n)
	}
	if CodeOf(pipberryv1.Result_RESULT_UNSPECIFIED).Valid() || CodeOf(pipberryv1.Result(99)).Valid() {
		t.Fatal("an unknown wire result maps to a valid code")
	}
	if ResultOf(0) != pipberryv1.Result_RESULT_UNSPECIFIED || ResultOf(200) != pipberryv1.Result_RESULT_UNSPECIFIED {
		t.Fatal("an invalid code maps to a wire result")
	}
}
