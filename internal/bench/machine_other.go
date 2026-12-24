//go:build !darwin

package bench

import (
	"os"
	"strconv"
	"strings"
)

func hardware() (machine string, memory uint64) {
	field := func(file, name string) string {
		raw, _ := os.ReadFile(file)
		for line := range strings.Lines(string(raw)) {
			if k, v, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(k) == name {
				return strings.TrimSpace(v)
			}
		}
		return ""
	}
	kb, _ := strconv.ParseUint(strings.TrimSuffix(field("/proc/meminfo", "MemTotal"), " kB"), 10, 64)
	return field("/proc/cpuinfo", "model name"), kb << 10
}
