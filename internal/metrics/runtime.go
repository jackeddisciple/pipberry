package metrics

import (
	"os"
	"runtime"
	rtm "runtime/metrics"
	"strconv"
	"strings"
	"time"
)

var started = time.Now()

// Runtime adds what this process has right now.
func Runtime(w *Writer) {
	gauge := func(name, help string, v float64) {
		w.Gauge(name, help)
		w.Sample(name, v)
	}
	gauge("process_start_time_seconds", "When it started, in Unix time.", float64(started.UnixMilli())/1e3)
	gauge("go_goroutines", "Goroutines there are.", float64(runtime.NumGoroutine()))
	mem := []rtm.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
	rtm.Read(mem)
	gauge("go_heap_live_bytes", "Memory of objects that are in use or not swept yet.", float64(mem[0].Value.Uint64()))
	gauge("go_memory_bytes", "All memory the Go runtime has and did not give back, swapped out or not.", float64(mem[1].Value.Uint64()-mem[2].Value.Uint64()))
	if n, ok := resident(); ok {
		gauge("process_resident_memory_bytes", "Memory it has.", float64(n))
	}
	if fds, err := os.ReadDir("/proc/self/fd"); err == nil {
		gauge("process_open_fds", "Files and connections it has open.", float64(len(fds)))
	}
}

// resident is only known on Linux.
func resident() (int64, bool) {
	raw, err := os.ReadFile("/proc/self/statm")
	fields := strings.Fields(string(raw))
	if err != nil || len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	return pages * int64(os.Getpagesize()), err == nil
}
