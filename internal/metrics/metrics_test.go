package metrics

import (
	"errors"
	"math"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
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

// What the writer writes the reader reads, whatever the labels say.
func TestSamplesReadBack(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var b strings.Builder
		w := NewWriter(&b)
		text := rapid.StringN(0, 20, -1)
		var want []Sample
		for i := range rapid.IntRange(0, 5).Draw(t, "n") {
			s := Sample{Name: "m" + strconv.Itoa(i), Value: rapid.Float64().Draw(t, "v"), Labels: map[string]string{}}
			w.Gauge(s.Name, text.Draw(t, "help"))
			var labels []string
			for j := range rapid.IntRange(0, 3).Draw(t, "labels") {
				k, v := "l"+strconv.Itoa(j), text.Draw(t, "label")
				labels, s.Labels[k] = append(labels, k, v), v
			}
			w.Sample(s.Name, s.Value, labels...)
			want = append(want, s)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		got, err := Read(strings.NewReader(b.String()))
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s\nreads as %+v, %v\nwant %+v", b.String(), got, err, want)
		}
	})
}

func TestWhatIsNoSample(t *testing.T) {
	for _, bad := range []string{"a", "a{", `a{b="c} 1`, `a{b="c"}`, `a{b="c"} x`, `a{b=c} 1`, `a{b="\x"} 1`} {
		if got, err := Read(strings.NewReader(bad + "\n")); err == nil {
			t.Errorf("%q reads as %+v", bad, got)
		}
	}
}

func TestAProcessKnowsWhatItUsed(t *testing.T) {
	var b strings.Builder
	w := NewWriter(&b)
	Process(w)
	_ = w.Flush()
	got, err := Read(strings.NewReader(b.String()))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range got {
		if s.Value <= 0 {
			t.Errorf("%s is %v", s.Name, s.Value)
		}
		if s.Name == "process_max_resident_memory_bytes" && (s.Value < 1<<20 || s.Value > 1<<36) {
			t.Errorf("%v bytes of memory", s.Value)
		}
	}
	if runtime.GOOS != "windows" && len(got) != 2 {
		t.Errorf("%+v", got)
	}
}

// What getrusage says on Linux starts with what the process before exec had.
func TestThePeakIsOurOwn(t *testing.T) {
	if os.Getenv("METRICS_CHILD") != "" {
		w := NewWriter(os.Stdout)
		Process(w)
		_ = w.Flush()
		os.Exit(0)
	}
	ballast := make([]byte, 512<<20)
	for i := 0; i < len(ballast); i += 4 << 10 {
		ballast[i] = 1
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestThePeakIsOurOwn$")
	cmd.Env = append(os.Environ(), "METRICS_CHILD=1")
	out, err := cmd.Output()
	runtime.KeepAlive(ballast)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Read(strings.NewReader(string(out)))
	if err != nil || runtime.GOOS != "windows" && len(got) != 2 {
		t.Fatalf("%q %v", out, err)
	}
	for _, s := range got {
		if s.Name == "process_max_resident_memory_bytes" && s.Value > 256<<20 {
			t.Fatalf("a small process says it had %.0f MiB", s.Value/(1<<20))
		}
	}
}

func TestAProcessKnowsWhatItHasNow(t *testing.T) {
	var b strings.Builder
	w := NewWriter(&b)
	Runtime(w)
	_ = w.Flush()
	samples, err := Read(strings.NewReader(b.String()))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, s := range samples {
		got[s.Name] = s.Value
	}
	want := []string{"go_goroutines", "go_heap_live_bytes", "go_memory_bytes", "process_start_time_seconds"}
	if runtime.GOOS == "linux" {
		want = append(want, "process_resident_memory_bytes", "process_open_fds")
	}
	for _, name := range want {
		if got[name] <= 0 {
			t.Errorf("%s is %v", name, got[name])
		}
	}
	if len(got) != len(want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if up := time.Since(time.Unix(0, int64(got["process_start_time_seconds"]*1e9))); up < 0 || up > time.Hour {
		t.Errorf("up for %v", up)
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
