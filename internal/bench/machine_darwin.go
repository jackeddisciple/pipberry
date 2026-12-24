package bench

import (
	"encoding/binary"
	"syscall"
)

func hardware() (machine string, memory uint64) {
	machine, _ = syscall.Sysctl("machdep.cpu.brand_string")
	// Sysctl takes the last byte for the end of a string.
	raw, _ := syscall.Sysctl("hw.memsize")
	return machine, binary.LittleEndian.Uint64(append([]byte(raw), make([]byte, 8)...))
}
