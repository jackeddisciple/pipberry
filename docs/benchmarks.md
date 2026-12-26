# Benchmarks

`make bench` measures the plans in [`bench/plans`](../bench/plans) on a local MinIO and writes raw
results to `bench/results`; `make bench-report` turns those into tables and charts:
[the results](evidence/benchmarks.md).

## How it measures

- **Open loop.** Appends and fetches arrive at random times at a fixed mean rate, as from many
  clients that know nothing of each other. None waits for the one before it, and each is timed from
  when it was due. A log that stands still for a second makes everyone who arrives in it wait.
- **Real processes.** Each run starts agents of its own on an empty log below `bench/` in the bucket
  and deletes it afterwards.
- **Next to the store.** Load and agents run in a container on MinIO's own network. On a Mac the way
  into Docker's VM would be what is measured: it brought 340 MiB/s of reads, MinIO ten times that.
- **Counted requests.** They come from `/metrics` of the agents, between the end of the warmup and
  the end of the run, and are held against the [cost model](cost.md). `make test-int` fails if they
  are 5% more than that, or 10% less in three runs, as one can be held up by a slow disk. It also fails
  if an agent counts anything but what MinIO itself counted.
- **Several runs** of each point with the same arrivals. Tables show the median and the range.
- **Groups where they belong.** A new topic's groups all start on the agent that created it, so
  before the load comes each is handed to the agent that would get it in the long run.
- **No crash without its end.** The load goes on after the window, uncounted, until every group of a
  killed agent has a commit again.
- **Conditions in every file:** machine, versions, round trip to the store, all settings.

Records are random bytes, which do not compress. On a laptop the load, the agents and MinIO share
the same cores, so throughput here says how much one laptop does, not how much an agent can.

Give Docker 25 GB of free disk. The heaviest points write 6 GiB a run (`b02-limit`) and 8 GiB (`b13`
on Kafka, with three copies), and in its first five minutes MinIO keeps what was deleted. On a full
disk appends fail.

How long a run takes is up to its plan: five minutes after a minute of warmup for the targets
(`b00`) and the comparison of providers (`b10`), a minute after ten seconds where latency is the
point, and 15 seconds after 5 for the many points of the others. `make bench BENCH_ARGS='--warmup 1m
--measure 5m'` takes its time with all of them.

## A plan

```yaml
id: B-01
title: Append latency
pause: 10s                  # before each run, if a load leaves the store busy
warmup: 5s                  # before anything counts
measure: 15s
runs: 3
show: [p50, p99, off]       # columns of the table, bench run names them all if one is wrong
base: {partitions: 4, rate: 1000, bytes: 1KiB}
vary:                       # every combination is a point
  write.max_batch_delay: [50ms, 250ms, 1s]
  segments:                 # or names for settings that go together
    one per group: {}
    one per agent: {write.shared_segments: true}
```

A point has `agents`, `partitions` and `cg_size`. A key with a dot is a setting from
`pipberry.yaml`. What happens is up to `do`:

| `do` | What is timed | Keys |
|---|---|---|
| `append` | appends that arrive at a rate | `rate` a second or `mib_per_second`, `records` of `bytes` each, `consumers` that follow each partition |
| `fetch` | fetches that arrive at a rate, from anywhere in a log | `rate`, `fill` bytes of log, `fetch_bytes`, `at_end`, `fresh` |
| `read` | consumers that go through such a log once, as fast as they can | `fill`, `fetch_bytes`, `readers` |
| `recover` | an agent from the start of its process to its first commit, over and over | `commits` in the log before it starts |

Appends can be disturbed: `crash_every` kills the agent with the most groups that often and
`back_after` starts it again, and `lose_replies` has a proxy drop a share of what the store answers.

## Against Kafka

`make bench-kafka` puts the appends of [`b13.yaml`](../bench/plans/b13.yaml) on three Kafka brokers in
Docker, from the same load generator with the same arrivals. It is a [module of its
own](../bench/kafka), so the client library stays out of the engine.

The two promise different things when they acknowledge an append. With `acks=all` Kafka has it in the
memory of at least two brokers and writes it to disk later: one machine can fail, but a power cut
that hits all of them can take it. Pipberry has it in the object store, where S3 and R2 answer once
it is stored with redundancy, and no agent has to survive. That is what the longer wait pays for, so
neither latency says much without the other half.

## A soak

Some things only show after hours: memory that is never given back, a chain nobody prunes, the one
unlucky order of a kill and a late request. `make soak` (B-15) runs three agents and a collector for a
day on MinIO, as processes that hold no more than [their roles'](operations/security.md) rights.
About 90 records a second go to topics of all three kinds: groups of several partitions with records
inline, groups of one, and large records. Every five minutes something goes wrong: a kill, a rolling
restart, lost or late requests, an agent or everybody cut off from the store, or a store that is slow.
One agent is never restarted, and its memory is what counts.

Each record says who wrote it, which it is and what bytes follow from that. A consumer group reads
every partition as it grows, and others start over from its beginning now and then. So whatever is
lost, doubled, changed, moved or out of order is found while it runs. An append with an unknown result
may be there once or not at all. In the end all agents die at once, everything is read again from what
is in the bucket alone, and `pipberry-verify --deep` audits it.

What is allowed is in the code and was set before the first run: no finding at all, 0.1% of appends
that fail after all retries, and 10% more memory in the last hour than in the second. `make soak
SOAK=10m` packs the same into less time, with trouble every few seconds, and the integration tests run
one of a minute, and one on a store with stale reads that has to fail. The machine must stay awake;
if it sleeps, that time does not count. `make soak-report` turns the result into a page.

## On a provider that bills

`pipberry bench run bench/plans/b10.yaml --config r2.yaml --allow-spend` first says how many
requests it is going to send. It does not start if they are more than what is left of the month, or
more than `budget.per_run_class_a` and `budget.per_run_class_b`. Its agents book what they send in
the same [ledger](cli.md#budget). Plans that kill agents, lose replies or write a long history run on
a local store only.

`b10` and `b14-sample` ran on Cloudflare R2 that way, over the internet from a home connection. That
says how pipberry gets on with a store far away. An agent next to its bucket should do better, but
nobody has measured that yet.
