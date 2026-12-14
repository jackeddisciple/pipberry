# ADR-030: The simulator hosts the real machines over a scheduled store

- Status: Accepted
- Date: 2026-12-14

## Context

The protocol's hard cases are timing cases: a create that lands two minutes after its caller
gave up, an owner paused through a takeover, a reply lost after the commit point. Unit tests
reach the ones someone thought of. Exploring the rest needs many runs that are cheap,
reproducible from a seed and faithful to the code that ships.

## Decision

- The simulator drives the production writer and reader machines, unchanged, through the same
  event and effect interface the runtime uses. Only the drivers are simulated: processes,
  store, network, clocks and clients.
- Everything runs on one goroutine. A discrete event scheduler orders events by virtual time,
  then a seeded tie break, then insertion order.
- All randomness comes from a tree of named splitmix64 streams derived from one seed, and all
  probabilities are integers, so a seed replays bit for bit on any platform. A run is named by
  the SHA-256 of its trace.
- The store is a scheduled component over the memory store's semantics. A request travels,
  applies and replies as separate events, so it can apply after its caller timed out, crashed
  or was fenced.
- Rare paths are reached with `env.Buggify` sites in the core, which production never enables.
- Runs end with a quiet period in which faults stop, then the invariants are checked against
  the store's final contents and the reference model.

## Consequences

- A failure found by a sweep replays from its seed alone, with the full trace.
- A bug in the machines shows up in simulation as it would in production; a bug in a driver
  does not, so the agent's glue around the machines is mirrored and kept small.
- The simulator and the core share the determinism rules, enforced by pipberrylint.
- Speed is about 1,350 to 2,300 seeds per minute per core for the current scenarios.

## Alternatives considered

- Simulating the runtime's goroutines with a deterministic scheduler: faithful to more code,
  but needs control of the Go scheduler or every channel operation.
- Jepsen style tests against real processes and MinIO: valuable and kept for the integration
  suite, but slow and not reproducible from a seed.
