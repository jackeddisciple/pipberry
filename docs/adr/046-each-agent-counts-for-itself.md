# ADR-046: Each agent counts for itself what a token uses

- Status: Accepted
- Date: 2026-12-29

## Context

A token was good for every topic and for as much as the agents could take. That suits one team. It does
not suit people who share a cluster and do not know each other: one of them could read what the others
write, or fill the disk and the bandwidth for all.

## Decision

- A line in the tokens file may end with limits: topics, calls open at the same time, and calls and bytes
  a second or a day. Without any a token is as good as before.
- Each agent counts in its own memory and asks nobody. What a cluster lets through is at most the limit
  times the number of agents, and a restart begins at zero.
- The headers are enough to refuse a call that is over a limit already. Its body is not read, so a client
  that does not stop costs next to nothing.
- A second is a rate: the agent makes a call wait for its turn, for up to a second. A day is an amount and
  is never overdrawn.
- The refusal is an answer. `resource_exhausted` with `Retry-After` says that nothing was written, which no
  other error of a produce does, so a client can keep the sequence and need not look for another agent. The
  [shared vectors](../../sdk/conformance) hold every SDK to that.

## Consequences

- Limits protect the agents and the people on them. They are no bill: who has to account for bytes exactly
  must not take them from here.
- An agent that restarts gives everybody a new day. What bounds the disk is the retention of the topics.
- An owner refuses a forwarded produce the same way, and the agent in between passes that on. If the owner
  says anything else the outcome stays unknown, as before.
- Older agents call a file with limits no good and go on with the lines they have. That is safe, but the
  limits hold only once all agents are new enough.

## Alternatives considered

- Counting in the bucket: a request to the store for every call, to be exact about something that need not
  be.
- Splitting a limit among the agents that are up: a client talks to the owners of its partitions, and those
  are not spread evenly. It would be refused with most of its limit unused.
- Leaving it to a proxy in front: it knows neither topics nor what a record weighs, and cannot say of a
  batch that it was not written.
