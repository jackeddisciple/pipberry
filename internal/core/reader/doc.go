// Package reader serves offsets through commit records only: it discovers
// the head from the chain, indexes offsets from commit records and reads
// blocks with hash-checked ranged GETs. It never lists segments.
package reader
