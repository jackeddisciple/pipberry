//go:build unix

package metrics

import (
	"runtime"
	"syscall"
)

// Process adds what this process used of the machine.
func Process(w *Writer) {
	var u syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &u) != nil {
		return
	}
	w.Counter("process_cpu_seconds_total", "User and system CPU time.")
	w.Sample("process_cpu_seconds_total", float64(u.Utime.Nano()+u.Stime.Nano())/1e9)
	unit := int64(1024)
	if runtime.GOOS == "darwin" || runtime.GOOS == "ios" {
		unit = 1
	}
	w.Gauge("process_max_resident_memory_bytes", "The most memory it ever had.")
	w.Sample("process_max_resident_memory_bytes", float64(int64(u.Maxrss)*unit)) //nolint:unconvert // it is an int32 on some systems
}
