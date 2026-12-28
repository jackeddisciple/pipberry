# Liveness

Version 1.0. The liveness layer decides who *should* own each group. Who *may* write is decided
by the chain alone ([commit protocol](commit.md)). A wrong guess here costs an epoch and a short
stall, never data ([ADR-035](../adr/035-heartbeats-suggest-the-chain-decides.md)).

`internal/liveness` is a state machine like the ones in `internal/core`. It reads and writes only
`agents/`, hears from the local writers who owns their groups, and tells its agent what to do.

## Heartbeats

Every agent overwrites [`agents/<id>.json`](../formats.md#heartbeat) every 2 s. A change of its
groups is announced sooner, after an eighth of that. A failed write is not retried: the next
heartbeat says the same and more. Each is written with `If-Match` on the one before, so one that
lands late replaces nothing. An agent whose heartbeat is refused reads what is there and writes
again on top of it. After three refusals in a row that nothing it reads explains, it takes the
store for one that cannot do this and writes without a condition. At start an agent first reads the
heartbeat it left behind and opens the groups in it, so a quick restart takes back what it had
before anybody else moves. It keeps trying to read it before it writes one, since that may be all
that names those groups.

## Membership

Every 5 s an agent lists `agents/` and reads every heartbeat but its own. LIST only tells of new
agents: known ones are read with or without it.

| State | When |
|---|---|
| `live` | Its last read heartbeat differs from the one before, or has not been the same for the lease timeout yet |
| `leaving` | Its heartbeat says so. It wants no groups but still serves those it lists |
| `dead` | Its heartbeat did not change for the lease timeout (10 s). It is then read every fourth round |

Three things count towards the lease timeout:

- the time between two reads that found the same heartbeat, on the clock of the agent that reads;
- how old the heartbeat was when it was read first. The store knows when it was written and what
  time it is, both on its own clock and to the second. At most the time since the read before
  counts, which did not find it yet;
- after a gap between reads of more than one and a half listing intervals, only that much of it
  and no age: whoever was paused or cut off from the store cannot tell who else was.

An agent that has fallen silent is read once more when its lease runs out, not at the next round.
An agent counts itself as live only while its own heartbeats land.

## Assignment

Each group belongs to the live agent with the highest hash of group and agent name. Every agent
computes this for itself. When one leaves, only its groups move, spread over all others.

| A group that | Is taken by the agent it belongs to |
|---|---|
| was served by an agent now dead | at once |
| a live agent no longer claims, or sealed | at once |
| nobody claims, for no known reason | after a lease timeout |
| nobody claims, not even the agent it belongs to | by the next in line, one more lease timeout each |
| a live agent claims | never: that agent hands it over |

The line is the order of the hashes. It matters when the agent a group belongs to does not know
the group exists: one that handed everything over and is back before anyone looked starts out
empty and is the best owner again.

An agent names in its heartbeat every group it knows of that nobody claims. Others learn of the
group from that, and take one that an agent gave up on its way out at once, even if they never
saw it claimed. A claim older than what the local writer saw in the chain does not count.

A takeover spares every other live agent: if the chain names one of them as the owner by then,
nothing is written. Only when that owner still does not claim the group a lease timeout later
does the next attempt take it anyway: it has forgotten about it.

A live owner seals a group for the agent it belongs to when all of this holds:

- it has owned the group for the minimum dwell (30 s), and a heartbeat that says so has landed;
- nobody came, went or restarted for a lease timeout and one and a half listings;
- the other agent's heartbeat changed when it was last read;
- less than a tenth of its groups are moving already.

A takeover or handoff that fails is retried after a backoff that starts at one heartbeat interval
and doubles up to four lease timeouts. All intervals are jittered by a tenth.

## Shutdown

An agent that stops marks itself `leaving`, seals every group for the agent it belongs to next,
and sends a last heartbeat that claims nothing and names those groups. The others see that at
their next read. The last agent of a cluster seals nothing: there is nobody to hand over to.

## Requests

Any agent takes any request. For a group it does not own it answers `NOT_OWNER` with the agent to
ask, which is the owner the chain names unless that one is dead: then it is the agent the group
belongs to. That agent takes the group over on the first request, without waiting for its next
round.

## Settings

| Setting | Default | Trade-off |
|---|---|---|
| `heartbeat_interval` | 2 s | One PUT per interval and agent |
| `listing_interval` | 5 s | One LIST and one GET per other agent. How soon others hear of a change |
| `lease_timeout` | 10 s | Shorter notices crashes sooner, longer forgives longer pauses |
| `min_dwell` | 30 s | How long a group stays put before it may move to a better owner |

A crash is noticed 10 to 12 s after the last heartbeat with these. On a store that does not say
when an object was written it takes up to 15.5 s.
