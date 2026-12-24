//go:build unix && !solaris && !aix

package budget

import (
	"os"
	"syscall"
)

// lock waits for the file. Closing it unlocks it, and so does a crash.
func lock(f *os.File) error {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
		if err != syscall.EINTR {
			return err
		}
	}
}
