// Package pipberrylint is the determinism analyzer for the core and the
// simulator: it rejects clock reads, global randomness, goroutines,
// channels, sync primitives and operating system I/O in packages that must
// replay exactly.
package pipberrylint
