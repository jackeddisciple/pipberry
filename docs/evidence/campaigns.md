# Simulation campaigns

A campaign runs clusters by the thousand. A seed decides what each of them does, what goes wrong and
when. All 16 [invariants](../simulation.md#checks) are checked in every run, and the bucket that some
leave behind goes to the [verifier](../verifier.md), which shares no code with the engine. This is
what ran before each release.

Generated from the raw reports in `docs/evidence/campaigns/` by `make campaign-evidence`. Do not edit by hand.

## 0.2.0

**No seed of 1,175,000 broke an invariant**, and the verifier found damage in none of 61,843 buckets.
All of it ran commit [`e737dd2`](https://github.com/jackeddisciple/pipberry/commit/e737dd2e5e45f3e9726426f9b008288f89a8bc8c)
on runners of GitHub Actions with 4 cores (linux/amd64, go1.27.5), for 17 core hours.

| Campaign | Seeds | Failed | Buckets audited | Events | Store faults | Takeovers | Operations judged |
|---|---:|---:|---:|---:|---:|---:|---:|
| SC-14 swarm | 1,000,000 | 0 | 52,632 | 7,223,711,105 | 106,754,188 | 5,559,081 | 119,828,752 |
| every scenario | 100,000 | 0 | 5,263 | 509,676,444 | 1,308,318 | 342,984 | 12,410,615 |
| SC-14 swarm, `--cg-size 1` | 25,000 | 0 | 1,316 | 178,605,052 | 2,634,516 | 149,078 | 2,828,058 |
| SC-14 swarm, `--cg-size 4` | 25,000 | 0 | 1,316 | 182,896,866 | 2,675,852 | 136,298 | 3,158,525 |
| SC-14 swarm, `--cg-size 16` | 25,000 | 0 | 1,316 | 209,882,890 | 2,778,779 | 136,634 | 4,868,139 |

The history of every partition was checked for being linearizable, 143,094,089 appends and fresh reads in all.
Cached reads promise less: 264,120 of 55,447,290 missed something that had been acknowledged, for
92 ms of simulated time at most.

### Each scenario

| Scenario | Seeds | Failed | Events | Store faults | Takeovers |
|---|---:|---:|---:|---:|---:|
| SC-01 single-writer-happy-path | 6,667 | 0 | 10,245,890 | 0 | 0 |
| SC-02 concurrent-producers | 6,667 | 0 | 22,170,930 | 6,345 | 0 |
| SC-03 ambiguous-commit | 6,667 | 0 | 26,510,044 | 86,104 | 0 |
| SC-04 delayed-apply | 6,667 | 0 | 31,937,325 | 26,423 | 28,443 |
| SC-05 takeover-storm | 6,667 | 0 | 36,906,350 | 2,300 | 49,578 |
| SC-06 split-brain | 6,667 | 0 | 32,219,991 | 0 | 28,457 |
| SC-07 paused-owner | 6,667 | 0 | 40,518,112 | 0 | 25,848 |
| SC-08 clock-chaos | 6,667 | 0 | 13,200,184 | 0 | 16,777 |
| SC-09 slow-and-throttled-store | 6,667 | 0 | 12,173,034 | 49,755 | 0 |
| SC-10 store-outage | 6,667 | 0 | 13,721,814 | 305,359 | 398 |
| SC-11 retention-and-gc | 6,666 | 0 | 68,006,333 | 59,910 | 48,383 |
| SC-12 checkpoint-churn | 6,666 | 0 | 19,021,193 | 19,665 | 46,020 |
| SC-13 consumer-offsets | 6,666 | 0 | 19,737,000 | 9,610 | 16,218 |
| SC-14 swarm | 1,081,666 | 0 | 7,842,879,643 | 115,546,658 | 6,018,448 |
| SC-15 pruned-chains | 6,666 | 0 | 115,524,514 | 39,524 | 45,505 |

### What they went through

Most seeds have a part of this on and none has all of it. What each does is in
[faults and chaos](../simulation.md#faults-and-chaos) and [buggify](../simulation.md#buggify).

| Fault or workload | Seeds with it | Times it struck |
|---|---:|---:|
| `buggify.ckpt.now` | 555,637 | 6,316,168 |
| `buggify.gc.eager` | 550,234 | 373,203 |
| `buggify.hint.fail` | 543,759 | 1,674,708 |
| `buggify.owner.idle_probe` | 547,059 | 3,099,286 |
| `buggify.reader.rest` | 540,632 | 2,989,206 |
| `buggify.runtime.small_mailbox` | 542,624 | 3,481,063 |
| `buggify.writer.delay_commit` | 565,314 | 1,889,070 |
| `buggify.writer.slow_takeover` | 4,645 | 22,179 |
| `buggify.writer.tiny_batches` | 555,222 | 2,894,182 |
| `chaos.clocks` | 330,821 | 3,005,177 |
| `chaos.deaths` | 169,427 | 232,162 |
| `chaos.disrupt` | 582,297 | 3,546,639 |
| `chaos.pause` | 335,045 | 762,971 |
| `chaos.slow` | 329,972 | 1,780,904 |
| `chaos.split_brain` | 331,185 | 533,413 |
| `liveness` | 559,915 |  |
| `net.drop` | 540,989 | 2,422,286 |
| `net.dup` | 540,986 | 2,480,211 |
| `net.reorder` | 540,997 | 5,059,591 |
| `operator.gc` | 1,094,998 |  |
| `operator.join` | 540,923 |  |
| `operator.leave` | 540,667 |  |
| `operator.rolling` | 1,088,333 |  |
| `store.budget` | 165,503 |  |
| `store.burst` | 330,246 | 5,027,501 |
| `store.conflict_after` | 545,219 | 2,537,689 |
| `store.conflict_before` | 544,977 | 2,636,663 |
| `store.corrupt` | 331,109 | 606,973 |
| `store.delayed_apply` | 563,140 | 2,365,162 |
| `store.error_after` | 552,727 | 15,508,651 |
| `store.error_before` | 546,029 | 15,810,845 |
| `store.hang` | 545,586 | 6,198,678 |
| `store.lost_reply` | 568,062 | 10,177,985 |
| `store.outage_fail` | 327,816 | 46,693,412 |
| `store.outage_hang` | 328,695 | 8,581,027 |
| `store.overcommit` | 1,642 |  |
| `store.spike` | 330,572 |  |
| `store.throttle` | 2,041 | 7,067 |
| `workload.admin` | 727,409 |  |
| `workload.groups` | 728,667 | 480,697 |
| `workload.rate_change` | 1,088,331 | 8,103,723 |
| `writer.inline` | 445,103 |  |
| `writer.shared` | 442,473 |  |

### Run it again

A seed does the same on every machine. So whoever checks out that commit and runs one of these lines has
to get the same digest, which is a hash over the trace of every run:

```sh
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612290000000 --shard 1/4 --expect-digest 3a2852026998d7d4818b477c33766fd8b25c08977b0e00c296d7e220a1bb8335
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612290000000 --shard 2/4 --expect-digest 61369ac351a6d47e550ac729e08e98314f7fee704d36caf58b6934b973331919
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612290000000 --shard 3/4 --expect-digest a3beff18919c4104c4956f85d3eca06592afb376c04451e0c3785d173beb0691
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612290000000 --shard 4/4 --expect-digest bb2f60c597422eec3c3b86aee10ae88f43de3124f8627fa76bc7ebe58b1aa2a0
pipberry sim campaign --scenario all --seeds 100000 --from 202612290000000 --expect-digest dd88a2cedb2da08c80fbf5cacbcaa642f05d1e0e93cc38be0ea9364a363e538e
pipberry sim campaign --scenario SC-14 --seeds 25000 --from 202612290000000 --cg-size 1 --expect-digest c86818cfe4fa8078907233c95c04dc818282270bf966e1bfed2a3eddd7b72067
pipberry sim campaign --scenario SC-14 --seeds 25000 --from 202612290000000 --cg-size 4 --expect-digest 03996c6022cee1e71d6b8f6c181e8a5c6488e88b53a0308bf90e88c8504ef927
pipberry sim campaign --scenario SC-14 --seeds 25000 --from 202612290000000 --cg-size 16 --expect-digest ddcc4c649bb5e93730193f519c949789e8f419bab9661a12ce3677dfd0fc640e
```

## Earlier releases

| Release | Commit | Seeds | Failed | Buckets audited | With findings | Events | Store faults |
|---|---|---:|---:|---:|---:|---:|---:|
| 0.1.9 | [`714d471`](https://github.com/jackeddisciple/pipberry/commit/714d471480626a057706c263d1527ee396baf294) | 1,175,000 | 0 | 61,843 | 0 | 8,304,886,153 | 116,065,108 |
| 0.1.8 | [`92ecbb4`](https://github.com/jackeddisciple/pipberry/commit/92ecbb4c7c8840c509ae6ca289bc96274efeb26e) | 1,075,000 | 0 | 56,580 | 0 | 7,800,327,758 | 114,880,587 |

## What this does not show

- A seed that finds nothing says so about one run. How many seeds it takes to find a mistake that is
  there is in the [bug zoo](bug-zoo.md). One that shows up in fewer than one run in a million can still
  be in there.
- The code under test is the real one, but the store, the network and the clocks are simulated. What
  real stores do is in the [provider matrix](providers.md), what real processes do in the
  [soak](b15-soak.md).
