// Package recovery rebuilds a commit group's state from its chain: hint,
// checkpoint, head discovery, parallel GETs and validated replay. It never
// skips a record and stops at the first one it cannot trust.
package recovery
