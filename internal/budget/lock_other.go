//go:build !unix || solaris || aix

package budget

import "os"

// lock does nothing here: run one process at a time on this system.
func lock(*os.File) error { return nil }
