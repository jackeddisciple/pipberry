# Commit protocol

Version 0.2 (draft). The chain is the coordinator: appends, ownership changes and trims are all
records in one chain per commit group, and each generation is created exactly once.

## Key layout

```
<prefix>/
  cluster.json                                   created once: cluster id, format version
  topics/<topic>/rev-<0000000001>.json           topic config revisions (create-if-absent)
  cg/<cg>/log/<00000000000000001843>.json        commit chain: THE authority (create-if-absent)
  cg/<cg>/ckpt/<99999999999999998156>.json       checkpoints, inverted generation keys
  cg/<cg>/hint.json                              advisory head pointer (If-Match, best effort)
  seg/<yyyy>/<mm>/<dd>/<hh>/<agent>-<epoch>-<ulid>.seg   immutable segments
  groups/<group>/<topic>/<partition>/log/<gen>.json      consumer offset chains
  agents/<agent>.json                            heartbeats (liveness only)
```

- Generations are zero-padded to 20 digits so lexicographic order equals numeric order.
- Checkpoint keys use `99999999999999999999 - gen`, so `LIST MaxKeys=1` returns the newest.
- Only `log/` records are authoritative. Segments are data that commits point to; checkpoints,
  hints and heartbeats are derived or advisory and can be rebuilt or ignored.
- A commit group is a set of partitions sharing one chain, owner and epoch sequence: one partition
  by default, up to `cg_size` of a topic otherwise ([ADR-006](../adr/006-commit-groups.md)).

## Commit records

A commit record is a canonical JSON object (see [formats](../formats.md)) stored at
`cg/<cg>/log/<gen>.json`, created once with `If-None-Match: *` and never modified.

| Kind | Purpose | Kind field | Rules |
|---|---|---|---|
| `genesis` | First record of a group | `genesis: {owner, partitions}` | `gen = 1`, `epoch = 1`, no `prev` |
| `append` | Commit one or more batches | `entries: [{topic, partition, offsets, blocks}]` | epoch in effect; offsets start at each partition's next offset |
| `epoch_change` | Transfer ownership, fence the previous owner | `change: {from, owner, reason}` | `from` = epoch in effect, `epoch = from + 1`; reason is `takeover`, `handoff` or `bootstrap` |
| `seal` | Owner stops voluntarily | `seal: {successor?}` | The sealing owner MUST NOT commit again at this epoch |
| `trim` | Advance log start (retention) | `trims: [{topic, partition, log_start}]` | `log_start` never decreases and never passes the next offset |

### Validity rules

Every record MUST satisfy, and the reference model and verifier check:

1. `gen = prev.gen + 1` and `prev.sha256` is the SHA-256 of the canonical bytes at `prev.gen`.
2. `epoch` equals the epoch in effect, except in an `epoch_change`, where it is exactly one more.
3. For every partition entry, `offsets.first` equals that partition's next offset, and the
   block record counts sum to `last - first + 1`.
4. Every block's segment lists `(cg, gen)` among its intents, and its byte range and SHA-256
   match the segment's footer. A block held [inline](../formats.md#inline-blocks) matches its own
   hash.
5. No `(producer, partition, seq)` appears in more than one committed block.

In addition, the reference model enforces the ownership rules below: records other than
`epoch_change` are written by the owner in effect, nothing but an `epoch_change` follows a
`seal`, and the epoch change is written by the agent it names.

## Append and commit

1. **Accept.** The group exists, this agent owns it, sizes are within limits, and the producer
   sequence is next. Duplicates inside the window are answered with their original offsets.
2. **Batch** per group until `max_batch_bytes` (4 MiB) or `max_batch_delay` (250 ms).
3. **Upload the segment** to a fresh key with `If-None-Match: *`, listing the intent
   `(cg, head + 1)`. An uploaded segment is not a commit and acknowledges nothing. A batch that is
   no larger than `write.inline_threshold` skips this and travels in the record
   ([ADR-016](../adr/016-inline-commits.md)). With `write.shared_segments` one segment takes the
   batches of all groups and lists the slot of each ([ADR-040](../adr/040-groups-share-segments.md)).
4. **Build** record `g + 1` from the current head: previous hash, epoch, offsets from each
   partition's next offset, block references or the blocks themselves, a fresh attempt ID.
5. **Create** `cg/<cg>/log/<g+1>.json` with `If-None-Match: *`. This is the linearization point.
6. **Resolve** the outcome (below). Only a resolved commit moves the head, the producer table
   and the next offsets.
7. **Acknowledge** every request in the commit with `COMMITTED` and its offsets.

Each group has at most one outstanding commit, because record `g + 2` names the hash of `g + 1`.
Segment uploads for later batches may overlap it. A batch that would go inline has nothing to
upload, so it stays open and takes more records until the commit ahead of it is settled.

## Outcome resolution

| Store response to the create of `g + 1` | Interpretation | Action | Client result |
|---|---|---|---|
| 200 | We created `g + 1` | Apply, acknowledge | `COMMITTED` |
| 412, read-back returns our exact bytes | An earlier attempt of ours landed | Apply, acknowledge | `COMMITTED` |
| 412, record has a higher epoch | A takeover fenced us | Step down, drop buffers | `NOT_OWNER` |
| The same after an ambiguous attempt, and the slot was [pruned](retention.md#pruning) | Ours may have landed there first | Recover | `UNKNOWN_RESULT` |
| 412, record at our epoch from another writer | Impossible under the protocol | Halt the group, alert, dump state | `UNKNOWN_RESULT` |
| 412, then the read-back is 404 | Provider violates C2, unless the slot was [pruned](retention.md#pruning) | Halt, mark the profile violated; if pruned, recover | `UNKNOWN_RESULT` |
| 409 | Unexpected for log keys | Treat as ambiguous, read back | pending |
| Timeout, reset, 5xx, 503 | Ambiguous | Retry identical bytes with jittered backoff; on 412, read back | pending |
| 403 / 400 / missing bucket | Configuration error, unless the credentials were at their end, which counts as no answer | Halt, alert | `UNAVAILABLE` |
| Still ambiguous after the commit deadline (60 s) | Cannot decide now | Enter Uncertain, stop serving, recover | `UNKNOWN_RESULT` |
| Budget refuses the first attempt | Nothing was sent | Halt the group, alert `budget_exhausted` | `UNAVAILABLE` |
| Budget refuses a retry after an ambiguous attempt | Must not spend | Halt, alert, read back from the reserve until decided or the deadline | `COMMITTED`, `NOT_OWNER` or `UNKNOWN_RESULT` |

The budget rows are a last resort. An agent stops accepting appends while what is left of its
budget still pays for the commits in flight and their retries ([ADR-027](../adr/027-zero-cost-plan.md)).

Never treat a timeout as a failure, and never retry an ambiguous commit with different bytes or
at a different generation. Retrying the identical record at the same slot is what makes every
outcome decidable by a single read-back. See [ADR-009](../adr/009-ambiguity-by-identical-retry.md). Each row
has a test in `internal/core/writer/outcomes_test.go`; the budget rows are in `budget_test.go`.

## Ownership and fencing

The owner of a group is the agent named by its latest `epoch_change` (or `genesis`), unless a
later `seal` released it. A takeover is an ordinary create of the next slot:

1. Recover the chain to its head `h` and read the epoch in effect `e`.
2. Create `log/<h+1>` = `epoch_change{from: e, owner: me}` at epoch `e + 1`.
3. On 200, serve at epoch `e + 1` from slot `h + 1`. If the cluster's chains may be
   [pruned](retention.md#pruning), read the milestone after that slot first: if it exists, the
   slot was old and empty, and the chain is recovered again.
4. On 412, read slot `h + 1`. Another epoch change means someone else won: abort. An append by
   the old owner means it is alive: back off and let liveness reconsider.

An agent MUST NOT accept writes until its own epoch change (or genesis) is the latest
epoch-bearing record in its recovered chain, and MUST step down as soon as it observes any record
with a higher epoch. A paused owner's next create targets a slot the new owner already filled,
fails with 412, and the read-back tells it to step down. Clocks decide when to try a takeover,
never whether a write is valid.

Graceful handoff: the owner writes a `seal` and stops; the successor writes its epoch change at
the next slot without waiting for a lease.

`internal/core/ownership` decides from the recovered chain alone, given the agent's ID and the
epoch of the genesis or epoch change this incarnation created (`own`):

| Chain | Decision |
|---|---|
| Owner is this agent at `own`, not sealed | Serve |
| Sealed, and a `TakeOver` was requested | Take over, reason `handoff` |
| Sealed by this incarnation | Defer to the successor |
| Sealed for nobody or for this agent | Take over, reason `handoff` |
| Sealed for another agent | Defer to it |
| Owner is this agent at an earlier incarnation's epoch | Take over, reason `takeover` |
| Owner is another agent, and a `TakeOver` was requested that does not spare it | Take over, reason `takeover` |
| Owner is another agent | Defer: `NOT_OWNER` names it |

A restart is a new incarnation, so it always fences the previous one with an epoch change.
Which agent asks for a takeover, and when, is up to the [liveness layer](liveness.md).

## Idempotent producers

Producer IDs are client-generated UUIDv7 values; sequences are per `(producer, partition)` and
start at 0. With `L` the last committed sequence:

| Incoming sequence `s` | Result |
|---|---|
| `s = L + 1`, or `s = 0` for a new producer | Accept |
| `s <= L` and among the last 5 committed batches | `DUPLICATE` with the original offsets |
| `s <= L` and older than the window | `DUPLICATE` without offsets |
| `s > L + 1` | `OUT_OF_ORDER_SEQUENCE` |
| Unknown producer and `s != 0` (state expired after 7 idle days) | `UNKNOWN_PRODUCER` |

The table is rebuilt from the chain on recovery, so deduplication survives failover. Idle time
is measured with commit timestamps, which are informational; expiry only bounds memory. The
writer decides a request when it arrives and again at the commit time of the record it goes
into, so a producer that expires in between gets `UNKNOWN_PRODUCER`. See
[ADR-017](../adr/017-idempotent-producers.md).

Expiry is part of the chain rules: whether a sequence is valid depends on whether its producer's
state had expired at that commit's time. The writer, every reader and the verifier must
therefore use the same window and expiry, or a reader rejects a valid chain. Until topic
configuration records them, they stay at the defaults (5 batches, 7 days). A reader that
rejects a record on a producer rule says that these settings may differ.

## Writer states

| State | Event | Action | Next |
|---|---|---|---|
| Unowned | Assigned, owner dead or sealed | Start recovery | Recovering |
| Recovering | Head rebuilt and validated | Prepare epoch change `e + 1` | TakingOver |
| Recovering | Corrupt or inconsistent record | Mark unavailable, alert | Unowned |
| TakingOver | Create of `h + 1` returns 200 | Serve at `e + 1` | Serving |
| TakingOver | 412, slot holds another epoch change | Abort | Unowned |
| Serving | Batch sealed by size or time | Upload segment, create commit | Committing |
| Committing | Resolved: ours | Acknowledge, advance head | Serving |
| Committing | Resolved: higher epoch | Fail pending with `NOT_OWNER` | SteppingDown |
| Committing | Deadline passed while ambiguous | Fail pending with `UNKNOWN_RESULT` | Uncertain |
| Uncertain | Timer | Re-read the chain | Recovering |
| Serving | Idle probe finds a higher epoch | Fail pending with `NOT_OWNER` | SteppingDown |
| Serving | Handoff requested, dwell met | Create seal | SteppingDown |
| SteppingDown | Pending requests failed | Release buffers | Unowned |

Only Serving and Committing accept or acknowledge writes. The writer reports these as phases:
`recovering`, `taking_over`, `serving` (Serving and Committing), `sealing`, `uncertain`,
`fenced` (Unowned after stepping down) and `halted`.

## Writer

`internal/core/writer` implements the append path for one group with one owner.

- **Start.** `Recover` first rebuilds the group from the bucket with the
  [recovery protocol](recovery.md), refusing work meanwhile. An empty chain means genesis; a
  corrupt one halts the writer with a `corrupt_chain` alert. Genesis is created once: a 412
  is read back, our bytes mean we created it, anything else means the group already exists
  and the writer fences itself. Given a recovered chain, it serves only if the chain names it
  as owner and the group is not sealed. `Describe` is answered once this is settled.
- **Accept.** A request is checked against committed state plus every batch not yet resolved.
  The next sequence is accepted. A sequence still in flight joins it and gets `DUPLICATE` with
  the same offsets once it commits. A gap gets `OUT_OF_ORDER_SEQUENCE`. Limits: the topic's
  record limit (1 MiB by default) and `max_batch_bytes` per request. A `Limits` request
  carrying a newer topic revision changes the record limit for requests after it.
- **Seal.** A batch seals at 4 MiB or 250 ms after its first request, whichever comes first.
  Requests are ordered stably by partition, so each partition's blocks keep arrival order. One
  segment per batch carries the single intent `(cg, gen)` and a key drawn from `env`, unless the
  batch is small enough to go inline.
- **Share.** With `Shared` set, a batch seals at the next multiple of `MaxBatchDelay` on the clock
  that all writers of the agent read, and goes to the packer as an `Ask`. The `Answer` says where
  its blocks are and brings the segment's header. One that comes after the deadline changes nothing.
- **Pipeline.** While commit `g + 1` is outstanding, the next batch seals for slot `g + 2` and
  uploads its segment, or waits open if it would go inline. Its commit is built only once `g + 1`
  resolves, from the new head. At sealing, sequences are checked again against the in-flight
  commit and commit-time expiry, so the writer never builds a record the chain would reject.
- **Segments.** A segment 412 is read back. Our bytes mean it landed. Other bytes mean a key
  collision, and the same bytes move to a fresh key. A 404 means it landed and was collected,
  which GC does only once every slot the segment names is filled, so another writer took
  ours: the same bytes go up once more and the commit finds out. A second 404 for the same
  segment is the store breaking read after write and halts the writer, as a refused upload
  does. If an upload in between got no clear answer, it may have landed and been collected
  too, and the bytes go up again.
- **Retries.** Ambiguous outcomes back off from 20 ms, doubling to 2 s, jittered to between
  half and all of each step. Every retry sends identical bytes to the same key. A 409 on a log
  key is read back before any retry.
- **Refusals.** A refused create (403, 400, missing bucket) answers `UNAVAILABLE` if no attempt
  could have landed, and `UNKNOWN_RESULT` otherwise. It also halts the writer.
- **Deadline.** Every batch has a commit deadline (60 s, `storage.commit_deadline`), started
  when it seals and again when its commit is first sent. A batch whose segment is not stored
  by then fails with `UNAVAILABLE`: no commit was ever built for it. A commit still ambiguous
  at its deadline turns the writer **Uncertain**.
- **Uncertain.** The commit's clients hear `UNKNOWN_RESULT`, queued batches `UNAVAILABLE`, and
  so does every new request. An `uncertain` alert carries the undecided record. The fast
  retry loop stops; the writer rechecks the slot from 1 s, backing off to 30 s, and only ever
  with the identical bytes, because any other content could race a delayed apply of them. Each
  recheck first re-reads the chain past the head it validated (phase `recovering`). An empty
  slot gets the identical create again. A filled slot is adopted with whatever the chain now
  says: our record, so the writer serves again and a client retrying its sequence gets
  `DUPLICATE` with the original offsets; a higher epoch, which fences it; or a record that
  breaks the chain, which halts it. A late 200 or read-back of our bytes ends it at once.
- **Intents.** Before building a commit, the writer decodes the header of the segment bytes
  it uploaded, or got from the packer, and requires `(cg, gen)` among the intents. Anything else
  is a bug: the batch fails with `UNAVAILABLE`, no commit is sent, and the writer halts.
- **Halt.** Halting fails everything queued with `UNAVAILABLE` and refuses new requests. The
  commit in flight still resolves and acknowledges. Every halt raises an alert:
  `impossible_state`, `read_after_write_violated`, `store_refused` or `corrupt_chain`. It
  carries the records involved under their keys, our own attempt as `writer/attempt`, and the
  writer's view (head, hash, epoch, owner, phase) as `writer/state`.
- **Fence.** A higher epoch in our slot fails the in-flight commit, every queued request and
  every later request with `NOT_OWNER`. Each answer names the owner that record put in effect,
  so the client can retry there with the same producer ID and sequence. A writer started on a
  chain owned by another agent names that agent the same way. A fenced writer whose view is
  older than `RetryMax` re-reads the chain before answering, so a redirect follows the owner
  the chain names now, and a successor named by a seal takes over on its first request.
- **Take over.** The epoch change is sent through the same create, retry, deadline and
  read-back path as a commit. Produce requests that arrive meanwhile wait for its outcome. A
  412 with another epoch change aborts and answers every waiting `TakeOver` with `NOT_OWNER`;
  a 412 with an append or seal by the old owner backs off, re-reads the chain and decides
  again at the next slot.
- **Step down.** With `IdleProbe` set (2 s in an agent) a serving writer with nothing in flight
  GETs `log/<head+1>`, at most once per interval after its last commit. A busy writer learns
  the same from its own creates. An epoch change there steps it down; anything else in that
  slot is impossible and halts it. An `Observe` notice from a reader that validated a higher
  epoch probes at once.
- **Hand off.** `HandOff{successor}` commits what was accepted before it, holds later requests
  and then creates the seal. Requests held during the seal get `NOT_OWNER` naming the
  successor. Without `Force` it is refused until the owner has served `MinDwell` (30 s in an
  agent).
- **Trim.** `Trim{topic, partition, before}` drops a partition's records below an offset, or all
  it holds if that is past the end, with a `trim` record. It waits for the pipeline to drain,
  since a batch uploaded ahead names the slot it would take, and no batch is sealed while it
  waits. Trims that wait together share a record. One that would move nothing writes nothing,
  but the slot past the head is read before it is answered: an owner that was replaced knows
  neither what the log holds nor where it starts. Nothing in the server asks for trims yet.
- **Checkpoints.** With `CheckpointEvery` (1,000 in an agent) the owner writes a checkpoint at
  its head after that many commits, with `CheckpointBlocks` (16,384) once they hold that many
  appends, and with `CheckpointInterval` (5 min) that long after the first commit since the last
  one. A checkpoint names every append, at about 280 bytes each, so a group with many small ones
  writes more of them and not huge ones. It is built from the committed state and the appends
  since the previous checkpoint, which the writer keeps from recovery and its own commits,
  and created if absent in the background: retried with the same bytes when ambiguous,
  given up with an alert when refused, never in the way of a commit. A record that reached
  the state some other way restarts the manifest without a link. See
  [ADR-012](../adr/012-checkpoints-are-derived.md).
- **Hint.** With `HintEvery` (64) or `HintInterval` (10 s) the owner rewrites `hint.json` with
  its head, newest checkpoint, epoch and itself, If-Match the ETag it knows, or if absent when
  it knows none. See [ADR-013](../adr/013-hint-is-advisory.md).
- **Linking.** The next record's prev hash seals in the bytes of the head. A head the writer
  read rather than wrote is read again before anything links to it; different bytes mean one
  read was damaged in transit, so the writer recovers the chain from the start and checks
  again, halting with `corrupt_chain` after 8 tries.

Only commit records move the head, the producer table and offsets. An acknowledgement always
follows the resolution of the record that holds it.

## Packer

`internal/core/packer` uploads the shared segments of an agent.

- **Collect.** The first batch opens a segment, which stays open for 5 ms or up to 16 MiB. A slot
  that is offered twice, because its writer gave the first batch up, is listed once.
- **Upload.** Retries, a 412 and a collision are settled as for a segment of the writer's own.
  Uploads do not wait for each other. A segment without a clear answer is given up after the commit
  deadline, when the writers have given up its batches too.
- **Answer.** Every batch gets exactly one answer: the key, the header and where its blocks begin,
  or what the store said. A refusal (403, 400, budget) halts the writers in it as one of their own
  uploads would. The next segment is a new try.
