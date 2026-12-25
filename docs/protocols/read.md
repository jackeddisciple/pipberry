# Read protocol

Version 0.1 (draft). A reader learns what is committed from the commit chain alone, and reads
data only through the block references in commit records.

## Sources of truth

- The chain `cg/<cg>/log/` is the only authority for offsets, and every record is validated
  before it is used.
- LIST is a hint for finding records faster. It never decides where the chain ends.
- A block is in the segment its reference names, or [inline](../formats.md#inline-blocks) in the
  commit record itself.
- Readers never list `seg/` ([ADR-018](../adr/018-readers-never-list-segments.md)). A segment
  that no commit references is invisible, even when its intents name a real slot.
- Caches hold only immutable, hash-checked data. They are never consulted for metadata.

## Finding the head

1. **Cold start.** Read the checkpoints from the newest back until their manifests name every
   live offset, and check the newest against the record it describes
   ([ADR-037](../adr/037-manifests-stand-in-for-the-log.md)). Without usable ones, start at
   genesis. Then LIST `log/` after that point once, following pages, and keep only the contiguous
   run of generations. A gap ends the run: anything past it was not created by the protocol, or
   will be found by probing. Listed records are fetched with up to 32 GETs in flight and applied
   strictly in generation order. A record that does not continue the checkpoint raises
   `corrupt_checkpoint` and the reader replays the log from genesis instead.
2. **Probe.** GET `log/<head+1>` until it returns 404. Only that 404 proves the end of the
   chain. A listed key that a GET cannot see stops trusting the listing: later pages are
   ignored and probing takes over. Records already fetched are applied without a second read,
   and only one probe is ever in flight. In a cluster whose chains may be
   [pruned](retention.md#pruning), the milestone after the missing record has to be missing
   too, or the reader starts over from the newest checkpoint. Fetches wait for that.
3. **Validate.** Every record goes through the same chain rules as the writer (hash link,
   generation, epoch, ownership, offsets, producer sequences). Record 1 must name the expected
   cluster and group. A record that breaks the chain halts the reader: every fetch answers
   `UNAVAILABLE` and nothing past the break is ever served. Producer rules depend on the dedup
   window and expiry, which must match the writers' (see the
   [commit protocol](commit.md#idempotent-producers)).

Transient errors are retried with capped jittered backoff. A refused call fails the fetches
waiting on it, but not the reader. Results and retries from an abandoned refresh are dropped
by run number.

## Offset index

Each `append` entry adds an extent to its partition: the offset range, the commit's
`created_ms` and one slice per block (offsets, where it is, SHA-256, producer and sequence).
Extents are contiguous and found by binary search. A `trim` drops extents below the
new log start, which may lie inside a batch. A fetch below it answers `OFFSET_OUT_OF_RANGE`
with the log start, where the reader can go on.

## Serving a fetch

`Fetch(topic, partition, offset, max_bytes, mode, max_wait)` returns a contiguous run of
committed records starting exactly at `offset`.

1. Plan the blocks from the one holding `offset` forward, until `max_bytes` (default 1 MiB) of
   block bytes. At least one block is always planned, so a large batch cannot stall a consumer.
2. Blocks next to each other in a segment take one ranged GET of exactly their bytes. An append is
   a block, and a writer puts those of a partition side by side, so that is one GET for each segment
   a fetch reaches into. Blocks held inline take one GET of their record, which brings all of them.
   A block already in the cache or already being read is shared.
3. Check the SHA-256 before decoding anything. Then check that the block's topic, partition,
   producer, sequence and record count match its commit entry.
4. A block that fails its hash is read twice more, to absorb a bit flip in transit, then the fetch
   fails with `UNAVAILABLE` (`corrupt block`). Fetches that only need what came along with it do
   not. When a committed segment, or a record with inline blocks, is missing the head is read
   again: if a trim has passed the offset, garbage collection was right to take it and the answer
   is `OFFSET_OUT_OF_RANGE`, otherwise it is `UNAVAILABLE`. No fetch ever returns a prefix that
   silently ends early.
5. Records before `offset` in the first block are skipped. Timestamps are the commit's
   `created_ms` plus each record's delta.

Decoded blocks go into an LRU cache that the readers of all groups on an agent share. So do the
inline blocks of every record a reader applies, so a consumer at the end of the log gets them
without another request. `read.cache` (256 MiB) limits the memory they take, which for small
records is several times their size in a segment, and `0` turns the cache off. A key names the
object, the place in it and the hash of a block, and none of these ever changes, so an entry
never goes stale and is never asked about the log itself. `/metrics` has
[hits, misses and size](../cost.md#the-bill-while-it-runs).

## Freshness

| Mode | May answer from the known head when | Guarantee |
|---|---|---|
| `cached` (default) | the head was confirmed within the refresh interval (100 ms) | staleness bounded by the interval |
| `fresh` | a probe issued after the fetch arrived found the end of the chain | a fetch issued after an ack observes it |

Committed records never change, so a fetch needs the head only when its answer depends on where
the chain ends: an empty answer, an unknown partition, or a run that reaches the known head. A
run cut short by `max_bytes` is served at once in either mode. The `high_watermark` it reports
may then be older than the call, even in fresh mode: only an answer that is empty or reaches
the high watermark says where the log ends.

A writer on the same agent tells the reader the next offset it acknowledged per partition
before the client hears the ack. A cached fetch on a partition whose known head is behind that
offset waits for a fresh head, so a client always reads its own acknowledged writes, even in
cached mode. The hint only decides when to look; what is served still comes from the chain.

The reader orders fetch arrivals against probes with a logical clock. A refresh already in
flight serves a fresh fetch only if its final probe was issued after the fetch arrived. A probe
issued earlier may have run before an ack the client already saw.

While fetches keep arriving or waiting, the reader refreshes the head every 100 ms. After one
idle second with nothing waiting, it stops sending requests.

The offset index is most of what a reader keeps in memory, 328 bytes for each block that is not
trimmed yet. An agent needs it for retention in the groups it serves. The log of any other group it
forgets once nobody has asked about it for five minutes, and whoever asks next causes a cold start.

## Long poll

A fetch at or past the head with `max_wait > 0` waits instead of answering empty. It is
re-checked after every refresh and answered as soon as records commit, normally within one
refresh interval. When its wait ends it answers empty with the current high watermark.
`max_wait` is capped at 30 s.

## Where the log ends

`Reach` asks whether a partition's log is at least so many records long, which is how an agent
keeps a [consumer offset](offsets.md) from pointing past it. Committed records never go away, so
a head seen at any time answers yes at no cost; only a no needs a fresh one. It reads no blocks
and does not start the refresh timer.

## Results

| Code | When |
|---|---|
| `OK` | Records from `offset` on, possibly none. `high_watermark` is the next offset as of the head used |
| `OFFSET_OUT_OF_RANGE` | `offset` is below the partition's log start |
| `TOPIC_NOT_FOUND` | the group's chain does not list the partition (checked against a current head) |
| `UNAVAILABLE` | broken chain, corrupt or missing block, a refused store call, or a group whose chain has not begun |
| `INVALID_REQUEST` | bad topic, negative `max_bytes` or `max_wait`, unknown mode |

## Defaults

| Setting | Default |
|---|---|
| Cold-start GETs in flight | 32 |
| Keys per LIST | 1000 |
| Refresh interval | 100 ms |
| Idle after | 1 s |
| Maximum long poll | 30 s |
| Block cache | 256 MiB per agent |
| Extra reads of a corrupt block | 2 |
| Retry backoff | 20 ms doubling to 2 s, jittered |

## Open items

- Direct reads from object storage in the Go SDK, using the same index logic.
