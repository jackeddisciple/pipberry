// Package liveness decides which agent should own each group: heartbeats,
// membership and rendezvous assignment. It never decides who may write; the
// chain does (ADR-035). A wrong answer here costs an epoch, never data.
package liveness
