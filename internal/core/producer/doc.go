// Package producer holds the idempotent producer table: per (partition,
// producer) sequences, duplicate answers within the window, and expiry.
package producer
