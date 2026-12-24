// Package metrics writes what Prometheus scrapes, in its text format.
package metrics

import (
	"bufio"
	"io"
	"net/http"
	"strconv"
	"strings"
)

type Writer struct{ b *bufio.Writer }

func NewWriter(w io.Writer) *Writer { return &Writer{bufio.NewWriter(w)} }

// Counter and Gauge introduce a metric. Its samples follow.
func (w *Writer) Counter(name, help string) { w.head(name, "counter", help) }
func (w *Writer) Gauge(name, help string)   { w.head(name, "gauge", help) }

var (
	helpText  = strings.NewReplacer("\\", `\\`, "\n", `\n`)
	labelText = strings.NewReplacer("\\", `\\`, "\n", `\n`, `"`, `\"`)
)

// An error of the bufio.Writer stays, and Flush returns it.
func (w *Writer) head(name, kind, help string) {
	_, _ = w.b.WriteString("# HELP " + name + " " + helpText.Replace(help) + "\n# TYPE " + name + " " + kind + "\n")
}

// Sample writes one value. Labels are names and values in turn.
func (w *Writer) Sample(name string, v float64, labels ...string) {
	if len(labels)%2 != 0 {
		panic("metrics: label " + labels[len(labels)-1] + " of " + name + " has no value")
	}
	_, _ = w.b.WriteString(name)
	for i := 0; i < len(labels); i += 2 {
		sep := ","
		if i == 0 {
			sep = "{"
		}
		_, _ = w.b.WriteString(sep + labels[i] + `="` + labelText.Replace(labels[i+1]) + `"`)
	}
	if len(labels) > 0 {
		_ = w.b.WriteByte('}')
	}
	_, _ = w.b.WriteString(" " + value(v) + "\n")
}

func value(v float64) string {
	if v == float64(int64(v)) {
		return strconv.FormatInt(int64(v), 10)
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func (w *Writer) Flush() error { return w.b.Flush() }

// Source adds its metrics to a scrape. It is called from many goroutines.
type Source func(*Writer)

func Handler(sources ...Source) http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w := NewWriter(rw)
		for _, add := range sources {
			add(w)
		}
		_ = w.Flush()
	})
}
