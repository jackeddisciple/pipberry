# Benchmarks

`make bench` measures the plans in [`bench/plans`](../bench/plans) on a local MinIO and writes raw
results to `bench/results`; `make bench-report` turns those into `docs/evidence/benchmarks.md`.

## How it measures

- **Open loop.** Appends arrive at random times at a fixed mean rate, as from many clients that know
  nothing of each other. None waits for the one before it, and each is timed from when it was due.
  A log that stands still for a second makes everyone who arrives in it wait.
- **Real processes.** Each run starts agents of its own on an empty log below `bench/` in the bucket
  and deletes it afterwards.
- **Counted requests.** They come from `/metrics` of the agents, between the end of the warmup and
  the end of the run, and are held against the [cost model](cost.md). At default settings they have
  to agree within 5%, or `make test-int` fails.
- **Several runs** of each point with the same arrivals. Tables show the median and the range.
- **Conditions in every file:** machine, versions, round trip to the store, all settings.

Records are random bytes, which do not compress. On a laptop the load, the agents and MinIO share
the same cores, so throughput here says how much one laptop does, not how much an agent can.

## A plan

```yaml
id: B-01
title: Append latency
warmup: 5s                  # before anything counts
measure: 30s
runs: 3
show: [p50, p99, off]       # columns of the table, bench run names them all if one is wrong
base: {partitions: 4, rate: 1000, bytes: 1KiB}
vary:                       # every combination is a point
  write.max_batch_delay: [50ms, 250ms, 1s]
```

A point has `agents`, `partitions`, `cg_size`, `rate` in appends a second or `mib_per_second`, and
`records` of `bytes` for each append. A key with a dot is a setting from `pipberry.yaml`.

## On a provider that bills

`pipberry bench run bench/plans/b01.yaml --config r2.yaml --allow-spend` first says how many
requests it is going to send. It does not start if they are more than what is left of the month, or
more than `budget.per_run_class_a` and `budget.per_run_class_b`. Its agents book what they send in
the same [ledger](cli.md#budget).
