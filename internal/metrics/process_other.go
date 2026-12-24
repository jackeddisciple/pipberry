//go:build !unix

package metrics

// Process adds what this process used of the machine.
func Process(*Writer) {}
