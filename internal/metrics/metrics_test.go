package metrics

import (
	"errors"
	"math"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTheTextFormat(t *testing.T) {
	var b strings.Builder
	w := NewWriter(&b)
	w.Counter("requests_total", "Requests sent,\nby \\ op.")
	w.Sample("requests_total", 12, "op", "put", "what", "say \"hi\"\nor \\")
	w.Sample("requests_total", 1<<53, "op", "get")
	w.Gauge("used", "A share.")
	w.Sample("used", 0.125)
	w.Sample("used", math.Inf(1))
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	want := `# HELP requests_total Requests sent,\nby \\ op.
# TYPE requests_total counter
requests_total{op="put",what="say \"hi\"\nor \\"} 12
requests_total{op="get"} 9007199254740992
# HELP used A share.
# TYPE used gauge
used 0.125
used +Inf
`
	if b.String() != want {
		t.Fatalf("got\n%s\nwant\n%s", b.String(), want)
	}
}

type broken struct{}

func (broken) Write([]byte) (int, error) { return 0, errors.New("gone") }

func TestAWriterRemembersWhatWentWrong(t *testing.T) {
	w := NewWriter(broken{})
	for range 1000 {
		w.Gauge("used", strings.Repeat("x", 100))
	}
	if w.Flush() == nil {
		t.Fatal("no error")
	}
}

func TestAnOddLabelIsABug(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("a label without a value was taken")
		}
	}()
	NewWriter(&strings.Builder{}).Sample("x", 1, strings.Fields("op")...)
}

func TestTheHandlerAsksEverySource(t *testing.T) {
	one := func(w *Writer) { w.Gauge("a", "A."); w.Sample("a", 1) }
	two := func(w *Writer) { w.Gauge("b", "B."); w.Sample("b", 2) }
	rec := httptest.NewRecorder()
	Handler(one, two).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if ct := rec.Header().Get("Content-Type"); ct != "text/plain; version=0.0.4; charset=utf-8" {
		t.Error(ct)
	}
	if body := rec.Body.String(); !strings.Contains(body, "\na 1\n") || !strings.HasSuffix(body, "\nb 2\n") {
		t.Error(body)
	}
}
