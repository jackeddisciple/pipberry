# ADR-035: Heartbeats say who should own a group, the chain says who does

- Status: Accepted
- Date: 2026-12-22

## Context

Until now a group moved only when a client or an operator asked for it. A cluster has to
notice a dead agent by itself, agree on who replaces it, and spread groups over the agents that
are up, without a coordinator and without adding a second source of truth about ownership.

## Decision

- Every agent overwrites `agents/<id>.json` with its incarnation, a growing `seq`, its endpoint
  and the groups it serves with their epochs. The write is unconditional and best effort.
- Others go by change, not by time stamps. An agent is presumed dead once its heartbeat stayed
  the same for the lease timeout of the observer's own monotonic time. Only time between two
  successful reads counts, and at most one and a half listing intervals per read, so an observer
  that was paused or cut off from the store never wakes up and declares everybody dead.
- The live agents rank themselves for each group by rendezvous hashing. The same live set gives
  the same owner everywhere, and an agent that leaves moves only its own groups.
- The winner takes a group over when its owner is presumed dead, or when a live agent stopped
  claiming it. A group nobody was ever seen to claim, and those of an agent that has just
  restarted, get one lease timeout first.
- A takeover names the agents to spare. If the chain says one of them owns the group now, the
  takeover is dropped: somebody else was faster, and it costs nobody an epoch.
- A group moves to a better owner only from an owner that held it for the minimum dwell, once
  no agent came, went or restarted for a lease timeout and a listing, and at most a tenth of an
  agent's groups at a time. Lost races back off exponentially, and every interval is jittered.
- An agent that shuts down says `leaving`, seals each group for the agent that ranks next and
  drops the claim. The next owner does not wait for a timeout.
- A heartbeat also lists the groups its agent knows of and nobody claims. So the last word of an
  agent that left tells of the groups it gave up, to agents that never saw it claim them too.
- A heartbeat may be the only object that says a group needs an owner. So an agent reads the one
  it left behind before it overwrites it, however long that takes, and hands a group over only
  once a heartbeat naming the group has landed.
- An agent whose own heartbeat has not landed for a lease timeout takes nothing over.

## Consequences

- A wrong guess costs an epoch and a short stall. Every write is still decided by the
  create-if-absent of the commit record, so no liveness bug can lose or duplicate data.
- A crash is noticed after one to one and a half lease timeouts with the default intervals.
- Each agent costs one PUT per heartbeat interval, and one LIST plus one GET per other agent per
  listing interval. Agents gone for long are read every fourth round.
- Known groups come from heartbeats, also those of dead agents, and from groups opened here. No
  agent lists `cg/` or `topics/` to find work. Two rare cases slip through: an owner that died
  before a heartbeat named the group, and one whose last heartbeat was replaced after its death
  by an older write that the store applied late. The first request for the group finds it an
  owner then, through any agent.

## Alternatives considered

- Leases with timestamps in the heartbeat: needs synchronized clocks.
- Conditional heartbeats: a lost response would make an agent fight its own previous write.
- One elected coordinator that assigns groups: another role to fail over, for an answer every
  agent can compute.
- Modulo hashing: one agent joining would move nearly every group.
