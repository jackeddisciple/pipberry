# ADR-012: Checkpoints are derived, verifiable and keyed by inverted generation

- Status: Accepted
- Date: 2026-12-13

## Context

Without checkpoints, every cold recovery and every cold reader replays a group's chain from
genesis. That is one GET per record forever, and recovery time grows with the age of the
group. A snapshot of the group's state lets recovery start late in the chain, but a snapshot
is a second copy of authoritative facts: if it can disagree with the chain, it can make an
agent rebuild the wrong offsets, owner or producer table.

## Decision

- A checkpoint at generation `G` is stored once at `cg/<cg>/ckpt/<99999999999999999999 - G>.json`
  with `If-None-Match: *`. Inverted keys make `LIST MaxKeys=1` return the newest, and the next
  older one is a `LIST` with `StartAfter` set to the key just rejected.
- It is **derived**: head hash, epoch, owner, seal and successor, each partition's next offset
  and log start, the producer table, a manifest of every append since the previous
  checkpoint, and a link to that checkpoint. `created_ms` is record `G`'s, not the writer's
  clock. Two agents that checkpoint the same `G` from the same previous checkpoint write the
  same bytes, so a 412 on a checkpoint is settled by comparing bytes. Other bytes that decode
  and describe the same record are as good, and the next checkpoint links to them; anything
  else is read twice more, as it may be only the answer that is damaged, then reported and never
  linked to. The next checkpoint then links to the last good one and covers everything since.
- It carries a `digest` over its own canonical bytes, so a flipped bit fails decoding even
  when the JSON stays valid.
- Recovery trusts a checkpoint only after reading record `G` and checking that its hash is
  `sha256` and that the record agrees with its generation, epoch and `created_ms`. Anything
  else raises a `corrupt_checkpoint` alert and recovery falls back to the previous
  checkpoint, then to genesis. It never skips records after `G`, and a record after `G` that
  does not continue the checkpoint's state sends recovery back to genesis.
- The owner writes one every 1,000 generations, or 5 minutes after the previous one when new
  records exist, or once those hold 16,384 appends (since 0.1.7). Writing it never blocks or fails
  an append.

## Consequences

- A cold recovery reads one LIST, one checkpoint, record `G` and at most about 1,000 records.
- INV-12 is checkable: every checkpoint must equal the reference model's state after
  replaying the chain to `G`, and its manifest must equal the chain's appends since `from`.
  A property test checks every checkpoint written in random workloads with crashes.
- A wrong checkpoint whose record hash still matches is caught by the first record after it
  that it does not explain. One at the head is not caught by recovery; that is the verifier's
  job, which re-derives every checkpoint from the chain.
- The manifest makes a checkpoint grow with the appends since the previous one, about
  380 KB per 1,000 single-block commits. Where a commit holds hundreds of appends, going by commits
  and time alone made that 34 MB for five minutes of 400 appends a second, which a slow line never
  got through. Counting appends keeps it below 5 MB.

## Alternatives considered

- A binary checkpoint: 1,000 commits take 380 KB of JSON, which gzip makes 70, and decode in 15 ms.
  The [1,000 records after it](../evidence/benchmarks.md) are what recovery waits for, 467 ms in
  all, so there is little to win and a second encoder for the verifier to keep up with.
- Trusting the newest checkpoint without reading record `G`: one GET cheaper, but a
  checkpoint from another chain, or one for a generation that never existed, would be
  accepted.
- Writer identity and wall-clock time in the checkpoint: would make two honest writers of
  the same generation conflict, and the conflict undecidable without trusting one of them.
- A mutable "latest state" object updated with If-Match: loses history, needs C5, and can
  be overwritten by a stale owner.
