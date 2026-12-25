# ADR-041: Agents flush every 250 ms by default

- Status: Accepted
- Date: 2026-12-24

## Context

Two settings decide most of what a log costs and how long an append takes: how often a group
flushes, and how many partitions share a group. The first defaults, 50 ms and one partition, were
guesses until there was a cost model and something to measure them with.

[Measured](../evidence/benchmarks.md) on MinIO on a laptop, 1 KiB records:

| Flush every | p50 | p99 | A month of 16 busy partitions on S3 |
|---|---|---|---|
| 50 ms | 33 ms | 58 ms | $8,294 |
| 250 ms | 143 ms | 266 ms | $1,659 |
| 1 s | 541 ms | 1032 ms | $415 |

The last column is `pipberry bench cost --partitions 16 --table`, and counted requests came within
2% of the model. The free tier of R2 is 1,000,000 PUTs a month, which is one every 2.6 s: no flush
interval anybody would want fits a log that is written to all the time.

## Decision

- `write.max_batch_delay` is 250 ms by default. Going from 50 ms costs a median append about
  110 ms and saves four of five requests. Going on to 1 s costs another 400 ms and saves less than
  a fifth of what the first step did.
- `cg_size` stays 1. A larger group is cheaper still, but the size cannot be changed once a topic
  exists, the number of partitions has to be a multiple of it, and a group is what moves between
  agents: four groups keep at most four agents busy.
- `write.shared_segments` and `write.inline_threshold` stay off. Agents before 0.1.7 cannot read
  inline records, and a default must not lock them out of their own log.
- `pipberry dev` flushes every 5 ms. Nothing is billed there.

## Consequences

- Whoever needs an answer sooner sets `write.max_batch_delay: 50ms` and pays for it. It takes no
  migration, and agents of one cluster may differ.
- Nothing runs all month for free on R2 but an idle log, and
  [the budget](027-zero-cost-plan.md) stops an agent before it bills.
- A group has one commit on its way at a time, so an interval shorter than a commit takes gains
  nothing. On R2 over a home connection that is 0.75 s: a median append took 1.8 s at 250 ms and
  1.9 s at 1 s.

## Alternatives considered

- 100 ms: half the wait of 250, two and a half times the bill. Those who care about one of them
  care a lot, so the default goes with the bill, which grows unseen.
- A default that depends on the provider: the same config would behave differently on MinIO, where
  people try things out, and on S3, where they pay.
