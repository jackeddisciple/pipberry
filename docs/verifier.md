# Verifier

`pipberry-verify` audits a bucket from storage alone. It is a program and a Go module of its own
that shares no code with the engine ([ADR-011](adr/011-independent-verifier.md)), and it can only
read.

```sh
pipberry verify ./snap --deep                      # a snapshot directory
pipberry verify snap.tar.gz                        # or an archive, or - for a tar on stdin
pipberry verify --config pipberry.yaml --deep      # the bucket an agent uses, also while it runs
pipberry-verify s3://bucket/prefix --endpoint http://127.0.0.1:9000 --json
pipberry-verify checks                             # every code and what it means
```

`pipberry verify` runs `pipberry-verify`, looked for in `PIPBERRY_VERIFY`, next to `pipberry`, then
on `PATH`. It replaces `--config` with the target, endpoint, region and GC grace in that file and
passes everything else on. On a store that bills, it sets the request caps from the
[budget](cli.md#budget) and books what the report says was sent.

## Modes

| Mode | Reads | Finds |
|---|---|---|
| `--quick` | the cluster record, topics, and the ends of every group | a bucket that is missing something obvious |
| `--standard` (default) | every record, checkpoint, topic and offset chain; lists segments | everything but damage inside segments |
| `--deep` | all that and every live segment | everything |
| `--deep-sample 1%` | like deep, for a share of the segments | most damage, for less |

Data that is [inline](formats.md#inline-blocks) in a commit record is checked whenever the record is
read, in any mode. A sample is chosen by hashing keys: the same `--sample-seed` picks the same
segments again.
What each mode notices of 71 kinds of damage is in the
[detection matrix](evidence/detection-matrix.md).

## Codes

| Code | Severity | Rule |
|---|---|---|
| V-01 | error | `cluster.json` is there, well formed and of a known format |
| V-02 | error | topic revisions are contiguous and partitions never decrease |
| V-03 | error | each group's chain is contiguous from genesis, but for what pruning may take |
| V-04 | error | genesis is generation 1 at epoch 1 |
| V-05 | error | every record links to the bytes of the one before |
| V-06 | error | epochs only move by epoch changes and only owners write |
| V-07 | error | nothing is committed after a seal at the same epoch |
| V-08 | error | offsets are contiguous in every partition |
| V-09 | error | trims move forward and stay within what is committed |
| V-10 | error, deep | referenced bytes are in bounds and match their SHA-256 |
| V-11 | error, deep | blocks are well formed and hold the records they claim |
| V-12 | error, deep | a segment lists every slot that references it |
| V-13 | error | producer sequences go up by one, with no duplicates |
| V-14 | error | each checkpoint equals replay and anchors the right record |
| V-15 | error | consumer offset chains are contiguous and within the log |
| V-16 | warning | a hint is never ahead of the head |
| V-17 | info, deep | segments nothing references, by whether they can be collected |
| V-18 | warning | records in slots that pruning had emptied |
| V-19 | warning | keys Pipberry does not write |
| V-20 | error | segments the live log references are there, and records that hold live data |
| V-21 | info | commit times do not run backwards by more than the skew bound |
| V-22 | error | every object is well formed and of a known format |

A code is listed at most 20 times per group and counted in full. Garbage that is no JSON at all is
V-22. A record that says the right thing in other bytes, with a space or reordered keys, is V-05.

Exit status is 0 without errors, 1 with errors, 2 with warnings under `--strict`, and 3 when the
audit could not run or finish. A format newer than the verifier also gives 3, because it judged
less than everything.

## Pruned chains

A cluster created with [pruning](protocols/retention.md#pruning) may lose old records. The audit
then replays from the first checkpoint after which nothing may be missing, and holds the rest to
what has to stay:

- genesis, every epoch change and every milestone are there, and their epochs follow each other;
- the three newest checkpoints lead back, manifest by manifest, to every live offset, and agree
  with the records that are left;
- a record that holds live data [inline](formats.md#inline-blocks) is still there, or it is V-20;
- everything else in there is a late create or what a stopped collector left. Nobody reads it, so
  it is only a warning, V-18. The next `pipberry gc run` removes it, except for epoch changes.

In any other cluster a missing record is V-03.

## A bucket in use

Agents may write during an audit. Groups are read up to the head they had when the audit came to
them, and anything a write in between could explain is read again before it is reported.

`--state file` remembers what was checked, so the next audit reads only what is new and a stopped
one goes on where it was. A chain that got shorter or changed since then is reported, and the file
keeps the proof. Segments it has checked are not read again, so damage that comes to old data later
needs an audit without `--state`.

## Requests and cost

An audit sends one GET per object and one LIST per 1,000 keys, and deep mode one more GET for
most segments. Every report has the counts by class and what they cost at list prices. Nothing is sent
to an endpoint that is not on this machine without `--allow-spend`, and there `--max-class-a`
(100,000) and `--max-class-b` (1,000,000) end an audit before it goes past them. Speed by mode and
reads in flight is in [B-11](evidence/b11-verifier.md).

## Where it runs

- Every simulation campaign in CI hands a share of its buckets to a deep audit
  (`sim campaign --verify n`).
- Every end-to-end test, in memory and on MinIO, ends with one. Tests that damage a bucket must be
  told so by the right code.
- `make verify-fixtures` runs the corruption corpus. `make detection-matrix` rewrites its page.

## What it does not see

- Data that was never committed, or was committed and answered wrongly: that takes the clients'
  history, which the [simulator](simulation.md) checks.
- A chain that was cut at its end, unless a checkpoint, a hint, a consumer offset or a state file
  still points past it.
- Someone who rewrites a whole chain with all its links. The hashes are not signatures.
