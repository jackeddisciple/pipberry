# ADR-035: Heartbeats say who should own a group, the chain says who does

- Status: Accepted
- Date: 2026-12-22, amended 2026-12-23: heartbeats are written with `If-Match`, and 2026-12-24:
  the store says how old a heartbeat is

## Context

Until now a group moved only when a client or an operator asked for it. A cluster has to
notice a dead agent by itself, agree on who replaces it, and spread groups over the agents that
are up, without a coordinator and without adding a second source of truth about ownership.

## Decision

- Every agent overwrites `agents/<id>.json` with its incarnation, a growing `seq`, its endpoint
  and the groups it serves with their epochs. The write carries `If-Match` with the ETag of the
  one before, so a heartbeat that was given up on and lands late cannot replace a newer one.
- A refused heartbeat is most often one whose predecessor landed without an answer. The agent
  reads back what is there, which counts as the answer it missed, and goes on from it. If that
  is from before its restart, it takes note of the groups in it.
- A store that refuses three in a row with no lost answer to explain it, while it takes
  heartbeats without a condition, gets them that way and keeps the gap this closes.
- Others go by change, not by the clocks of agents. An agent is presumed dead once its heartbeat
  stayed the same for the lease timeout of the observer's own monotonic time. Only time between
  two successful reads counts, and at most one and a half listing intervals per read, so an
  observer that was paused or cut off from the store never wakes up and declares everybody dead.
- A heartbeat is up to a listing interval old when it is read first. The answer says how old:
  `Date` less `Last-Modified`, two times on the store's one clock. This counts too, up to the
  time since the read before, so a store with a wrong clock cannot make much of a difference.
- A silent agent is read again when its lease runs out, not when the next round is due. Live
  agents are never read twice in a round.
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
- A crash is noticed within two seconds of the lease timeout. Going by change alone and in
  rounds, as decided at first, took up to 18.4 s in 200 simulated crashes at the defaults.
- Each agent costs one PUT per heartbeat interval, and one LIST plus one GET per other agent per
  listing interval. Agents gone for long are read every fourth round.
- Known groups come from heartbeats, also those of dead agents, and from groups opened here. No
  agent lists `cg/` or `topics/` to find work. One rare case slips through: an owner that died
  before a heartbeat named the group. The first request for the group finds it an owner then,
  through any agent.
- A lost answer costs one more GET and PUT at the next heartbeat.

## Alternatives considered

- Leases with timestamps in the heartbeat: needs synchronized clocks.
- Unconditional heartbeats, as decided at first for fear that a lost response makes an agent
  fight its own previous write. Reading it back settles that. Without a condition a late write
  could erase the only object that named a group, which the simulator found.
- One elected coordinator that assigns groups: another role to fail over, for an answer every
  agent can compute.
- Modulo hashing: one agent joining would move nearly every group.
