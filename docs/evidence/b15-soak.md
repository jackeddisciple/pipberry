# B-15: 24 hours of load and trouble

Do records survive a day in which something goes wrong every few minutes, and does anything pile up?

3 agents and a collector shared a bucket for 24 hours, all processes of their own. Writers appended 91 records a
second to 8 partitions, a consumer group read them as they came, and every 10m another reader started
over from the beginning of a partition. Every 5m something went wrong, 287 times in all. Each record says
who wrote it and which it is, so every reader can tell if one that was acknowledged is missing, there
twice, changed, somewhere else or in another order.

Generated from `bench/results/soak/minio.json` by `make soak-report`. Do not edit by hand. What is allowed was
set before it ran.

| | Allowed | Got | |
|---|---:|---:|---|
| Records lost, doubled, changed or out of order, and everything else that must not happen | 0 | 0 | ✓ |
| Errors the verifier finds in the bucket afterwards | 0 | 0 | ✓ |
| Appends that fail for good | 0.1% | 0% (0 of 7856531) | ✓ |
| Alerts of agents that trouble does not explain | 0 | 0 | ✓ |
| Growth of the memory of the agent that is never restarted, from its second hour to its last | 10% | 2.198% | ✓ |
| Growth of its goroutines | 10% | 0% | ✓ |

## Load

| Topic | Partitions | Per group | Writers to each | Records a second | Bytes each |
|---|---:|---:|---:|---:|---:|
| clicks | 4 | 4 | 2 | 60 | 100 to 300 |
| orders | 3 | 1 | 2 | 30 | 512 to 1,536 |
| files | 1 | 1 | 1 | 1 | 32,768 to 98,304 |

7,856,531 records were sent and 7,856,531 acknowledged. Half of them took 364.5ms, 99% at most 1.44s, and the slowest
31.3s, from when they were due and with all retries.
The writers learned what became of every one.
The group read 7,902,029 records with 1,635 changes of its members, and those who started over 6,417,431 in 151 goes.

## Trouble

The slowest append is that of all that were due from one trouble to the next.

| | | Times | Slowest append, median | At worst |
|---|---|---:|---:|---:|
| Kill | An agent or the collector dies at once, and is back at once or up to 25s later | 71 | 9.27s | 25.6s |
| Rolling restart | All of them but one agent stop and start again, one after another | 24 | 8.55s | 31.3s |
| Lost replies | The store does what one of them asks and no answer gets back | 48 | 1.03s | 22.8s |
| Late requests | Requests of one of them get to the store 15s late, after it gave up on them and others took over | 48 | 12.4s | 25.6s |
| Cut off | One of them does not reach the store | 48 | 8.65s | 25s |
| Slow store | Every answer of the store takes 333ms longer | 24 | 1.86s | 23.5s |
| Store gone | Nobody reaches the store | 24 | 19.4s | 25.4s |

Agents took groups over 184 times from one that was gone and 281 times by agreement. 16,989 requests to the
store had an unclear outcome. 142 commits were found to be in by reading them back, and 93 times an
agent learned from the log that a group was no longer its own.

## Memory

All the Go runtime has from the system. Agent a is never restarted, and its cache of 64MiB fills up in the
first hours. The others start anew every now and then.

![Memory of the agents and the collector](b15-soak/memory.svg)

## Bucket

Records older than 1h are trimmed and collected every 10m, and with them the commits that nothing
needs any more. The offsets a consumer group commits are a chain that nothing prunes yet.

![Objects in the bucket](b15-soak/bucket.svg)

| After | Memory of a | Goroutines of a | Commits | Segments | Offsets | MiB | Group behind by | p50 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 hours | 227 MiB | 61 | 68,246 | 55,403 | 10,879 | 681 | 0 | 364.5ms | 524.3ms |
| 4 hours | 239 MiB | 61 | 64,740 | 51,595 | 21,760 | 653 | 12 | 364.5ms | 524.3ms |
| 6 hours | 244 MiB | 61 | 67,507 | 51,979 | 32,601 | 660 | 1 | 360.4ms | 520.2ms |
| 8 hours | 239 MiB | 61 | 71,251 | 48,201 | 43,451 | 646 | 4 | 360.4ms | 516.1ms |
| 10 hours | 236 MiB | 61 | 67,000 | 52,416 | 54,313 | 666 | 4 | 364.5ms | 1.41s |
| 12 hours | 237 MiB | 61 | 67,434 | 51,829 | 65,142 | 658 | 0 | 360.4ms | 516.1ms |
| 14 hours | 235 MiB | 60 | 71,557 | 47,954 | 75,989 | 647 | 0 | 368.6ms | 14.8s |
| 16 hours | 249 MiB | 61 | 71,047 | 47,497 | 86,804 | 642 | 12 | 368.6ms | 1.44s |
| 18 hours | 233 MiB | 62 | 74,806 | 49,017 | 97,679 | 663 | 0 | 360.4ms | 516.1ms |
| 20 hours | 253 MiB | 62 | 67,868 | 50,910 | 108,486 | 677 | 16 | 364.5ms | 7.67s |
| 22 hours | 232 MiB | 61 | 72,821 | 48,423 | 119,404 | 665 | 0 | 360.4ms | 516.1ms |
| 24 hours | 245 MiB | 61 | 75,252 | 46,827 | 130,166 | 658 | 0 | 360.4ms | 516.1ms |

The collector deleted 1,050,231 trimmed segments, 76 that no commit names, and 1,280,347 old commits and checkpoints.

## Audit

`pipberry-verify --deep` shares no code with the engine. It read 68,618 commits, 228 checkpoints and 46,827
segments of 5 groups and the offsets of 8 consumers in 1m26s, and found nothing wrong.

## Where it ran

Apple M1, 8 cores, 8 GiB, darwin/arm64, go1.27.5, from 26 December 2026 13:14 UTC on, with minio (MinIO RELEASE.2026-08-04T00-00-00Z without Docker, on the same laptop) and 5 processes of
Pipberry on the same machine. Pipberry v0.1.7-24-g3a3ac80, seed 20261226. A request that has nothing to do takes 300µs.
`make soak` runs it again.
