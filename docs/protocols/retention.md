# Retention and garbage collection

Version 0.1. Retention moves log starts. Garbage collection deletes the segments nobody can read
any more, and those no commit ever named. The two never talk: the chain is all they share.

## Retention

The owner of a group checks its partitions every `retention.check_interval` (5 min) against the
topic's newest revision ([ADR-038](../adr/038-owners-enforce-retention.md)):

| Policy | Lets go of |
|---|---|
| `retention_ms` | The oldest commits made longer ago than that. An idle log can become empty |
| `retention_bytes` | The oldest commits until the rest fits. The newest commit always stays |

What goes is trimmed with one `trim` record per group, whole commits only. A log start never moves
back. A read below it answers `OFFSET_OUT_OF_RANGE` with the log start, and so does a read whose
segment is collected under it.

## Garbage collection

`internal/core/gc` is a state machine like the writer. One run ([ADR-010](../adr/010-slot-filled-garbage-collection.md)):

1. **List** `seg/`, oldest hour first, up to the hour in which the grace begins.
2. **Skip** segments a loaded group needs, without a request.
3. **Read the header** of any other and take its intents.
4. **Load each group** an intent names, once per run: checkpoints back to the log start, then
   every record after the newest one up to a 404, then the head once more.
5. **Read each intent slot.** Above the head it is open and the segment stays. A record that names
   the segment at or above a log start makes it live.
6. **Delete** the segment once every slot holds a record and nothing live names it. One that groups
   [share](../adr/040-groups-share-segments.md) waits for the last of them.

| Verdict | Means | Goes |
|---|---|---|
| `live` | Holds a record at or above a log start | no |
| `open_slot` | A commit at one of its slots may still land | no |
| `unreadable` | Its header, a slot or a group could not be read or trusted | no |
| `orphan` | No record names it and none ever can | yes |
| `trimmed` | All it holds lies below the log start, or the record that could tell was pruned | yes |

A failed request is sent up to 8 times and then left to the next run. A group the store says
nothing about for 30 s counts as unreadable. A run that hits its request budget stops.

Multipart uploads older than a day are aborted after the segments. Pipberry never uploads in
parts, but tools that copy a bucket do, and no listing of objects shows what they leave behind.
MinIO lists no uploads by prefix and expires them itself.

Trims only ever free more, and later records can only fill slots above the head a run saw. So
a run may act on what it loaded at the start, and any number of runs may overlap or die partway.

## Pruning

Commit records are small, but there is one per commit and they stay for good unless the cluster was
created with `gc.prune_chain: true`. Then `cluster.json` carries a `prune_stride`, and records far
enough below the newest checkpoints may be deleted
([ADR-039](../adr/039-pruned-chains-keep-milestones.md)). What always stays:

- genesis, record 1;
- every epoch change, so that a takeover still fences whoever slept through it;
- every record whose generation the stride divides, the milestones.

Any other record may go only after the milestone that follows it is at or below the third newest
checkpoint. So whoever finds a record missing reads that milestone next:

| Record `g` | Then its milestone | Means |
|---|---|---|
| 404 | 404 | `g` was never written: the end of the chain, or a hole if a later record exists |
| 404 | exists | read `g` once more. Still 404: the log went on and was pruned, so start over from the newest checkpoint |

A new owner does the same after its epoch change has landed, and serves only if the milestone is missing.

A takeover that was sent long ago may still land in a slot that was pruned. It links to the record
before it, but the next one that is left does not link to it. So a broken link right after a replayed
record also means starting over from the newest checkpoint, at most 3 times. If it is still broken then,
it is damage and raises `corrupt_chain`.

A checkpoint can be gone too by the time a slow answer lets its writer read it back. If three newer
ones are listed it was pruned, and the next one links to the newest of them. If not, the store lost it.

A record with [inline data](../formats.md#inline-blocks) holds the only copy of it. It stays, and so
does every record after it, until the third newest checkpoint has that data below the log start.

The collector prunes after it has collected the segments. For each log with something to prune it:

1. **Reads** the three newest checkpoints and, manifest by manifest, whatever they lead back to.
   If the oldest live inline data lies further back, it goes on as if the three checkpoints after
   that were the newest.
2. **Replays** every record from the oldest usable checkpoint through the newest of the three, and
   compares the state with each checkpoint on the way.
3. **Deletes** the records, oldest first, then the checkpoints nothing leads back to any more.

If anything does not fit, the log stays whole and the run says why. A record that is gone may have
been pruned by another run, which may see newer checkpoints, so a run looks again and leaves the log
to the other one if it has to. A record still missing at the next look is reported as lost. A log
with no new records to prune costs a few requests. What a stopped run or a late create left behind
goes with the next one, except for epoch changes: those stay, whoever wrote them. No run has more than
32 deletes of a log under way, so if more old records than that are left before one that is gone, the
store lost it, and the log stays whole with a `corrupt_chain` alert.

## Running it

[`pipberry gc run`](../cli.md#gc-run) from cron or any scheduler, about once a day:

```sh
export PIPBERRY_GC_ACCESS_KEY=... PIPBERRY_GC_SECRET_KEY=...
pipberry gc run --config pipberry.yaml --dry-run   # what would go, and why
pipberry gc run --config pipberry.yaml
```

What a run costs is in [B-16](../evidence/b16-gc.md): two GETs per segment that goes, next to nothing
for one that stays.

Only the collector needs to delete, so give it and the agents [keys of their
own](../operations/security.md#roles-in-the-bucket). Then the store itself refuses an agent's deletes
and a collector's writes.
A lifecycle rule that aborts incomplete multipart uploads after a day does no harm beside it. One
that expires objects would delete live segments.
