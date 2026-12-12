# Recovery protocol

Version 0.1. Recovery rebuilds a commit group's state from its chain alone: head generation
and hash, epoch and owner, seal status, each partition's next offset and log start, and the
producer table. `internal/core/recovery` implements it as a sans-I/O run that a writer embeds
and a standalone machine that answers `Recover` requests.

## Steps

1. **Hint.** GET `cg/<cg>/hint.json`. If it decodes and names this cluster and group, its
   `head_at_least` becomes the plan: GET records `1..head_at_least`. Anything else (missing,
   garbled, foreign, a retryable error) means listing instead. The hint never supplies an
   epoch, an owner or an offset ([ADR-013](../adr/013-hint-is-advisory.md)).
2. **Checkpoint.** LIST `cg/<cg>/ckpt/` with `MaxKeys=1`, which returns the newest checkpoint
   thanks to inverted keys. Checkpoints are not written yet, so the key is reported and replay
   still starts at genesis.
3. **Head discovery.** Without a usable hint, LIST `log/` page by page. Only the contiguous
   run of generations after the head extends the plan; a gap ends it.
4. **Parallel GETs.** Up to 32 record GETs are in flight. Records are applied strictly in
   generation order as they arrive.
5. **Probes.** Once the plan is exhausted, GET `log/<head+1>` until a 404. A 404 inside the
   plan ends it early and hands over to probing. LIST and the hint only choose what to read;
   probes decide where the chain ends.
6. **Validated replay.** Every record goes through the same chain rules as the writer and
   reader: hash links, generations, epochs, ownership, offsets and producer sequences, and
   record 1 must name this cluster and group.

A run given a state it already validated skips steps 1 to 4 and probes from its head. A
writer uses this to re-read its chain after an uncertain commit.

## Halting

Recovery never skips a record. It stops, answers `UNAVAILABLE` and raises an alert with the
offending bytes when:

| Finding | Alert |
|---|---|
| A record is unparsable, fails a chain rule, or record 1 names another group | `corrupt_chain` |
| Record `k` answers 404 while a later record exists | `corrupt_chain` (a hole) |
| A GET or probe is refused (403, 400, missing bucket) | `store_refused` |

A hole is told apart from a lagging LIST by reading: when probing stops at `k` but a LIST
named a later generation, that generation is fetched. If it exists, the chain has a hole.

Timeouts, 5xx and throttling are retried with jittered backoff (20 ms doubling to 2 s), as
many times as it takes. A run either confirms a head with a 404 or stops on a finding above.

## Cost

| Start | Requests |
|---|---|
| Honest hint | 1 GET (hint), 1 LIST (checkpoint), `n` GETs, 1 probe |
| No hint | 1 GET, 2 or more LISTs, `n` GETs, 1 probe |
| Hint too high | at most 32 extra GETs that answer 404 |
| Hint too low | one probe per record past it |
| Continue from a known state | one probe per new record, plus one |

Until checkpoints exist, `n` is every record in the chain. With them, recovery will start at
the newest valid checkpoint and read at most about 1,000 records. `pipberry debug recover <cg>` runs
recovery on a bucket or snapshot and prints these counts.

## Equivalence

The recovered state equals the reference model's state at the same head (INV-11). A property
test runs 500 random workloads under store faults, crashes the writer after every `Handle`
call (about 12,000 crash points), lets each request it had outstanding land or vanish, plants
no hint or an honest, stale or too high one, and recovers on a strong or lagging-LIST store.
Every crash point must give the reference model's state with every acknowledged record at its
offsets. A record below the head with one flipped bit must halt recovery. Then every request
is sent again with the same producer and sequence to a writer continuing from the recovered
state, and each must be committed exactly once (INV-06) with answers that agree with the
chain. `PIPBERRY_CRASH_WORKLOADS` changes the number of workloads.
