// Package e2e runs writers and readers as actors on real goroutines against
// a real store: the memory store, with and without faults, in every build,
// MinIO under the integration tag. It includes producers retrying through
// repeated writer crashes and a commit held past its deadline.
package e2e
