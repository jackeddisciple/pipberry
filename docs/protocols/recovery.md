# Recovery protocol

Version 0.1. Recovery rebuilds a commit group's state from its chain alone: head generation
and hash, epoch and owner, seal status, each partition's next offset and log start, and the
producer table. `internal/core/recovery` implements it as a sans-I/O run that a writer embeds
and a standalone machine that answers `Recover` requests.

## Steps

1. **Hint.** GET `cg/<cg>/hint.json`. If it decodes and names this cluster and group, its
   `head_at_least` becomes the plan: GET records `1..head_at_least`. Anything else (missing,
   garbled, foreign, a retryable error) means listing instead. The hint never supplies an
   epoch, an owner or an offset ([ADR-013](../adr/013-hint-is-advisory.md)). Whatever it
   held, its ETag is reported so the next owner can replace it with If-Match.
2. **Checkpoint.** At the same time, LIST `cg/<cg>/ckpt/` with `MaxKeys=1`, which returns the
   newest checkpoint thanks to inverted keys. GET it, check its digest and that it names this
   cluster and group, then GET record `G` it describes: the record must hash to the
   checkpoint's `sha256` and carry its generation, epoch and `created_ms`. Replay then starts
   at `G + 1` from the checkpoint's state. Records are read only once the start is known.
3. **Head discovery.** Without a usable hint, LIST `log/` page by page after the start. Only
   the contiguous run of generations after it extends the plan; a gap ends it.
4. **Parallel GETs.** Up to 32 record GETs are in flight. Records are applied strictly in
   generation order as they arrive.
5. **Probes.** Once the plan is exhausted, GET `log/<head+1>` until a 404. A 404 inside the
   plan ends it early and hands over to probing. LIST and the hint only choose what to read;
   probes decide where the chain ends. If the cluster's chains may be [pruned](retention.md#pruning),
   the milestone after the missing record is read next. If it exists and the record is still
   missing after that, the run started too far back and starts over from the newest checkpoint, at
   most 3 times.
6. **Validated replay.** Every record goes through the same chain rules as the writer and
   reader: hash links, generations, epochs, ownership, offsets and producer sequences, and
   record 1 must name this cluster and group.

A run given a state it already validated skips steps 1 to 4 and probes from its head. A
writer uses this to re-read its chain after an uncertain commit, to refresh a stale view and
to retry a takeover.

## Checkpoint fallback

A checkpoint is an optimisation, so a bad one never stops recovery. Each of these raises a
`corrupt_checkpoint` alert with the checkpoint's bytes and moves on: LIST with
`StartAfter=<its key>` and `MaxKeys=1` returns the next older one.

| Finding | Next |
|---|---|
| Unparsable, fails its digest or a validity rule, or names another group | Older checkpoint |
| Record `G` is missing, hashes differently or disagrees on generation, epoch or time | Older checkpoint |
| A record after `G` does not continue the checkpoint's state | Replay from genesis |
| More than 3 checkpoints rejected | Replay from genesis |
| No checkpoint, or the LIST is refused | Replay from genesis, no alert |
| In a prunable cluster: the LIST is refused and that replay needs a record that was pruned | None: the run stops with what refused it, `budget_exhausted` or `store_refused` |
| A checkpoint deleted between the LIST and its GET | Older checkpoint, no alert |
| In a prunable cluster: a record after `G` does not continue the state | Older checkpoint, then genesis |
| In a prunable cluster: record `G` is missing | The newest checkpoint again, once, no alert |
| In a prunable cluster: a record does not link to the replayed one before it | The newest checkpoint again, at most 3 times: that one was a late takeover |

The last kind of finding cannot tell a wrong checkpoint from a wrong record, so the run forgets
everything it read and replays from genesis, where the chain's own links decide. A record
below `G` is never read, so a flipped bit there is caught only by a replay from genesis
(`pipberry debug recover <cg> --from-genesis`). The result names the checkpoint the run started
from and carries the appends replayed after it, which a writer turns into the next
checkpoint's manifest.

## Halting

Recovery never skips a record. It stops, answers `UNAVAILABLE` and raises an alert with the
offending bytes when:

| Finding | Alert |
|---|---|
| A record is unparsable, fails a chain rule, or record 1 names another group | `corrupt_chain` |
| Record `k` answers 404 while a later record exists, and it was not pruned | `corrupt_chain` (a hole) |
| A GET or probe is refused (403, 400, missing bucket) | `store_refused` |

A hole is told apart from a lagging LIST by reading: when probing stops at `k` but a LIST
named a later generation, that generation is fetched. If it exists, the chain has a hole.

Timeouts, 5xx and throttling are retried with jittered backoff (20 ms doubling to 2 s), as
many times as it takes. A run either confirms a head with a 404 or stops on a finding above.

## Cost

| Start | Requests |
|---|---|
| Honest hint | 1 GET (hint), 1 LIST and 2 GETs (checkpoint and record `G`), `n` GETs, 1 probe |
| No hint | 1 GET, 2 or more LISTs, `n` GETs, 1 probe |
| Hint too high | at most 32 extra GETs that answer 404 |
| Hint too low | one probe per record past it |
| Continue from a known state | one probe per new record, plus one |

`n` is the number of records after the checkpoint, at most about 1,000 when the owner writes
one every 1,000 commits, or every record without one. It is less where they hold more than 16
appends each: 16,384 appends are enough for a checkpoint too, so what recovery has to read stays
within a few MB. `pipberry debug recover <cg>` runs recovery on a bucket or snapshot and prints these
counts.

## Equivalence

The recovered state equals the reference model's state at the same head (INV-11). A property
test runs 500 random workloads under store faults, crashes the writer after every `Handle`
call (about 12,000 crash points), lets each request it had outstanding land or vanish, plants
no hint or an honest, stale or too high one, and recovers on a strong or lagging-LIST store.
Every crash point must give the reference model's state with every acknowledged record at its
offsets. Random checkpoints are planted too: none, honest ones, or a damaged newest one over
honest older ones. A record below the head with one flipped bit must halt a replay from genesis. Then every request
is sent again with the same producer and sequence to a writer continuing from the recovered
state, and each must be committed exactly once (INV-06) with answers that agree with the
chain. `PIPBERRY_CRASH_WORKLOADS` changes the number of workloads.
