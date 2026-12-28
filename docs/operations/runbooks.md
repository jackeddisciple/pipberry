# Runbooks

What to do when an [alert](../../deploy/prometheus/pipberry.rules.yml) goes off. Two things hold for
all of them:

- **Never change or delete an object in the bucket by hand.** The records under `cg/<group>/log/`
  are the log. Every one has the hash of the one before it, so a gap or an edit stops the group.
- **An append that got an error is not lost silently.** Whatever was acknowledged is in the log. A
  client that repeats an append with the same producer ID and sequence never gets it in there twice.

`pipberry status` shows who owns what, `make observe-up` starts the dashboard, and
[an attempt ID](logs.md#from-an-error-to-its-requests) leads from an error to its requests.

## Impossible commit

`PipberryImpossibleCommit`. A slot of a log has a record that no agent following the protocol can
have put there. The store broke a guarantee, something else writes to the bucket, or Pipberry has a
bug. The group has stopped, and nothing in it is acknowledged any more.

1. Stop all agents and collectors of the cluster. Leave the bucket as it is, and copy it if you can.
2. Keep the logs. This has the attempt, the record it met and what the writer believed:
   `jq -c 'select(.msg == "alert" or .outcome == "impossible")' agent.log`
3. Audit: `pipberry verify --config pipberry.yaml --deep --report audit.json`
4. Ask the store for its guarantees again: `pipberry storage check --config pipberry.yaml`
5. File a bug with the attempt ID, the audit and those log lines. Records are not in any of them.

Start the agents again once the audit has no errors.

## Corrupt chain

`PipberryCorruptChain`. A record is unreadable or missing or breaks a rule, or the store denies what
it said before. Agents never skip a record, so the group stays closed.

1. Leave the bucket as it is, and stop collectors.
2. `pipberry verify --config pipberry.yaml --deep` names every damaged object and what is wrong.
3. `pipberry debug chain <group> --config pipberry.yaml` prints the log up to the damage.
4. Only the original bytes fit the hash in the next record. If the bucket keeps versions or has a
   replica, put that object back from there and restart the agent.
5. With `read_after_write_violated`, run `pipberry storage check`: the store is at fault.

## Group halted

`PipberryGroupHalted`. An agent stopped a group over an error it cannot get past. `code` says which:
`jq -c 'select(.msg == "alert")' agent.log`

| `code` | What it means |
|---|---|
| `store_refused` | The store said no for good: credentials, a policy or a missing bucket |
| `budget_exhausted` | [The budget](#budget-high) is spent |
| `corrupt_chain`, `read_after_write_violated` | [Corrupt chain](#corrupt-chain) |
| `impossible_state` | [Impossible commit](#impossible-commit) |

A halted group does not come back by itself. With the cause gone, restart the agent.

## Group uncertain

`PipberryGroupUncertain`. A commit was sent, no clear answer came, and the store does not say either
whether the record is there. The agent takes no appends for the group until it knows, and keeps
asking. Once the store answers, the group goes on by itself.

1. Is the store up? `jq -c 'select(.msg == "store request")' agent.log` has what failed and why.
2. `pipberry budget show`: a spent budget also refuses the read that would decide it.
3. Moving the group does not help. Its next owner asks the same store.

Clients got `UNKNOWN_RESULT`, and should repeat the append with the same producer ID and sequence.

## Appends fail

`PipberryAppendsFailing`. More than one of twenty appends got an error or no answer in time.

| `result` | What it means |
|---|---|
| `unavailable` | Nothing was committed. The store did not take the blocks within `storage.commit_deadline`, the buffer is [full](#buffer-full), or the group is [halted](#group-halted) |
| `unknown_result` | A commit is [uncertain](#group-uncertain) |
| `gave_up` | The client's own timeout was shorter than the store took |

It is nearly always the store: see [store failing](#store-failing). Without credentials nothing is
sent to it, and the log has `store credentials` lines. Clients should repeat what failed with the same
producer ID and sequence, as the SDKs do.

## Groups without an owner

`PipberryGroupsWithoutOwner`. No agent that is up has these groups, and appends to them fail. Agents
take the groups of a dead one after `liveness.lease_timeout`, so either none is left or none can.

1. `pipberry status` lists the agents and what is free.
2. None is live: start one.
3. Some are: their logs say why a takeover failed, `jq -c 'select(.msg == "ownership")' agent.log`
4. `pipberry partition takeover <topic> <partition> --agent <id>` makes one try right away.

## Agent down

`PipberryAgentDown`. Prometheus gets no answer. The others take over its groups within 12 seconds,
so there is no hurry while any are left. Start it again with the same `server.agent_id`.

## Appends are slow

`PipberryAppendsSlow`. One of a hundred takes more than a second. The dashboard shows which stage
the time goes to, and a [trace](traces.md) the same for one append.

| Stage | Look at |
|---|---|
| `wait` | `write.max_batch_delay`, and how long commits take: a group sends one at a time, and what arrives meanwhile waits. More partitions help |
| `segment`, `commit` | The latency of the store. `max_batch_delay` below what a commit takes gains nothing |
| `readback` | Answers that get lost: [store failing](#store-failing) |

## Store failing

`PipberryStoreFailing`. More than one of twenty requests failed. Agents retry, so appends take longer
and nothing is lost.

| `outcome` | What it means |
|---|---|
| `ambiguous` | No complete answer: a timeout or a dropped connection. The network, or a store that is overloaded. With `status` 403 the credentials ran out, and all goes on once they are renewed |
| `throttled` | Too many requests. Raise `write.max_batch_delay` or set `write.shared_segments` |
| `transient` | The store has a problem of its own |
| `fatal` | Credentials, a policy or a missing bucket. Groups [halt](#group-halted) over it |

`request_id` in the `store request` lines is what the operator of the store will ask for.

## Buffer full

`PipberryBufferFull`. Appends arrive faster than the store takes them. Past `write.agent_buffer` they
are refused with `UNAVAILABLE`, and clients have to slow down and repeat them. Find out why appends
are [slow](#appends-are-slow) before you raise it: a larger buffer only makes the queue longer.

## Groups keep moving

`PipberryGroupKeepsMoving`. Agents take a group from each other because they take each other for
dead. Every move stalls appends for a moment. The log decides who owns the group, so it costs time
and never records.

1. `pipberry_store_latency_seconds{prefix_class="heartbeat"}`: an agent whose heartbeats take
   longer than `liveness.lease_timeout` looks dead to the others. Raise it.
2. `process_start_time_seconds`: an agent that keeps restarting leaves its groups each time.
3. Two agents with the same `server.agent_id` take turns. Give each its own.
4. `liveness.min_dwell` is how long a group stays before it goes back to the agent it belongs to.

## Budget high

`PipberryBudgetHigh`. More than 80% of the requests of this month or this run are used. At 100%
agents send nothing more and groups halt, rather than run up a bill.

1. `pipberry budget show` has what was sent and what is left.
2. `pipberry bench cost --table` has what other settings would take. `write.max_batch_delay` and
   `write.shared_segments` count most, and for new topics `--cg-size`.
3. Tests and anything that runs all day belong on MinIO.
4. `pipberry budget set` raises the limit. Past the free tier that costs money, and agents still
   refuse to start unless `budget.max_spend_usd` allows it.

## Garbage grows

`PipberryCollectorStale` and `PipberryOrphansGrowing`. Segments without a commit pile up. It costs
storage and breaks nothing. `pipberry gc run --config pipberry.yaml --dry-run` reports what would go
and why the rest stays:

| `class` | What it means |
|---|---|
| `collectable` | A delete failed. The collector needs a role that [may delete](../storage.md) |
| `open_slot` | A commit could still name it, until its group gets the next append. A group nobody writes to keeps a few |
| `unreadable` | Its header is damaged, so nobody can tell. `pipberry verify --deep` says more |

A collector that cron starts has no metrics. Watch its exit status, which is 1 if anything failed.
