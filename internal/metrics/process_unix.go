//go:build unix

package metrics

import (
	"os"
	"runtime"
	"strconv"
	"strings"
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
	w.Gauge("process_max_resident_memory_bytes", "The most memory it ever had.")
	w.Sample("process_max_resident_memory_bytes", float64(peak(&u)))
}

func peak(u *syscall.Rusage) int64 {
	most := int64(u.Maxrss) //nolint:unconvert // it is an int32 on some systems
	switch runtime.GOOS {
	case "darwin", "ios":
		return most
	case "linux":
		// There Maxrss is no less than what the process had that started this one.
		status, _ := os.ReadFile("/proc/self/status")
		_, own, _ := strings.Cut(string(status), "VmHWM:")
		own, _, _ = strings.Cut(own, "kB")
		if kb, err := strconv.ParseInt(strings.TrimSpace(own), 10, 64); err == nil {
			most = kb
		}
	}
	return most << 10
}
