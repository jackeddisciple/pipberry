# Simulation campaigns

A campaign runs clusters by the thousand. A seed decides what each of them does, what goes wrong and
when. All 16 [invariants](../simulation.md#checks) are checked in every run, and the bucket that some
leave behind goes to the [verifier](../verifier.md), which shares no code with the engine. This is
what ran before each release.

Generated from the raw reports in `docs/evidence/campaigns/` by `make campaign-evidence`. Do not edit by hand.

## 0.1.9

**No seed of 1,175,000 broke an invariant**, and the verifier found damage in none of 61,843 buckets.
All of it ran commit [`714d471`](https://github.com/jackeddisciple/pipberry/commit/714d471480626a057706c263d1527ee396baf294)
on runners of GitHub Actions with 4 cores (linux/amd64, go1.27.5), for 14 core hours.

| Campaign | Seeds | Failed | Buckets audited | Events | Store faults | Takeovers | Operations judged |
|---|---:|---:|---:|---:|---:|---:|---:|
| SC-14 swarm | 1,000,000 | 0 | 52,632 | 7,223,014,539 | 106,763,919 | 5,555,017 | 119,840,642 |
| every scenario | 100,000 | 0 | 5,263 | 510,586,995 | 1,295,207 | 341,179 | 12,523,861 |
| SC-14 swarm, `--cg-size 1` | 25,000 | 0 | 1,316 | 178,655,317 | 2,612,013 | 148,877 | 2,836,075 |
| SC-14 swarm, `--cg-size 4` | 25,000 | 0 | 1,316 | 182,858,330 | 2,648,459 | 136,299 | 3,156,062 |
| SC-14 swarm, `--cg-size 16` | 25,000 | 0 | 1,316 | 209,770,972 | 2,745,510 | 137,133 | 4,863,737 |

The history of every partition was checked for being linearizable, 143,220,377 appends and fresh reads in all.
Cached reads promise less: 263,416 of 55,388,101 missed something that had been acknowledged, for
91 ms of simulated time at most.

### Each scenario

| Scenario | Seeds | Failed | Events | Store faults | Takeovers |
|---|---:|---:|---:|---:|---:|
| SC-01 single-writer-happy-path | 6,667 | 0 | 10,264,442 | 0 | 0 |
| SC-02 concurrent-producers | 6,667 | 0 | 22,425,482 | 6,551 | 0 |
| SC-03 ambiguous-commit | 6,667 | 0 | 26,727,809 | 85,617 | 0 |
| SC-04 delayed-apply | 6,667 | 0 | 31,982,992 | 26,010 | 28,165 |
| SC-05 takeover-storm | 6,667 | 0 | 36,707,543 | 2,262 | 49,253 |
| SC-06 split-brain | 6,667 | 0 | 32,132,287 | 0 | 28,033 |
| SC-07 paused-owner | 6,667 | 0 | 40,359,468 | 0 | 25,717 |
| SC-08 clock-chaos | 6,667 | 0 | 13,232,062 | 0 | 16,837 |
| SC-09 slow-and-throttled-store | 6,667 | 0 | 12,192,422 | 48,061 | 0 |
| SC-10 store-outage | 6,667 | 0 | 13,775,516 | 304,844 | 378 |
| SC-11 retention-and-gc | 6,666 | 0 | 67,685,501 | 59,358 | 48,004 |
| SC-12 checkpoint-churn | 6,666 | 0 | 19,097,022 | 19,321 | 45,927 |
| SC-13 consumer-offsets | 6,666 | 0 | 19,836,310 | 9,861 | 16,164 |
| SC-14 swarm | 1,081,666 | 0 | 7,842,382,908 | 115,464,148 | 6,014,551 |
| SC-15 pruned-chains | 6,666 | 0 | 116,084,389 | 39,075 | 45,476 |

### What they went through

Most seeds have a part of this on and none has all of it. What each does is in
[faults and chaos](../simulation.md#faults-and-chaos) and [buggify](../simulation.md#buggify).

| Fault or workload | Seeds with it | Times it struck |
|---|---:|---:|
| `buggify.ckpt.now` | 554,414 | 6,293,716 |
| `buggify.gc.eager` | 550,971 | 372,484 |
| `buggify.hint.fail` | 544,672 | 1,676,599 |
| `buggify.owner.idle_probe` | 547,194 | 3,106,466 |
| `buggify.reader.rest` | 541,037 | 2,990,874 |
| `buggify.runtime.small_mailbox` | 543,095 | 3,486,923 |
| `buggify.writer.delay_commit` | 566,060 | 1,889,517 |
| `buggify.writer.slow_takeover` | 4,637 | 22,287 |
| `buggify.writer.tiny_batches` | 555,398 | 2,896,225 |
| `chaos.clocks` | 331,198 | 3,003,500 |
| `chaos.deaths` | 169,195 | 232,528 |
| `chaos.disrupt` | 582,299 | 3,543,459 |
| `chaos.pause` | 335,640 | 764,398 |
| `chaos.slow` | 328,683 | 1,772,995 |
| `chaos.split_brain` | 330,908 | 533,552 |
| `liveness` | 560,423 |  |
| `net.drop` | 541,041 | 2,424,493 |
| `net.dup` | 541,037 | 2,475,132 |
| `net.reorder` | 541,046 | 5,042,401 |
| `operator.gc` | 1,094,998 |  |
| `operator.join` | 539,990 |  |
| `operator.leave` | 541,616 |  |
| `operator.rolling` | 1,088,333 |  |
| `store.budget` | 165,036 |  |
| `store.burst` | 330,000 | 4,979,773 |
| `store.conflict_after` | 544,673 | 2,530,995 |
| `store.conflict_before` | 543,939 | 2,623,294 |
| `store.corrupt` | 331,196 | 607,454 |
| `store.delayed_apply` | 563,915 | 2,359,989 |
| `store.error_after` | 552,290 | 15,454,511 |
| `store.error_before` | 545,383 | 15,765,302 |
| `store.hang` | 544,551 | 6,193,761 |
| `store.lost_reply` | 568,451 | 10,187,398 |
| `store.outage_fail` | 328,021 | 46,787,924 |
| `store.outage_hang` | 328,840 | 8,567,036 |
| `store.overcommit` | 1,663 |  |
| `store.spike` | 331,178 |  |
| `store.throttle` | 2,019 | 7,671 |
| `workload.admin` | 726,743 |  |
| `workload.groups` | 727,870 | 478,404 |
| `workload.rate_change` | 1,088,330 | 8,096,997 |
| `writer.inline` | 444,062 |  |
| `writer.shared` | 441,206 |  |

### Run it again

A seed does the same on every machine. So whoever checks out that commit and runs one of these lines has
to get the same digest, which is a hash over the trace of every run:

```sh
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612280000000 --shard 1/4 --expect-digest 0b2a81569fade76fc9499b94bcbfa1deb4d79f7e76c0adf9f16e3af8dbb45031
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612280000000 --shard 2/4 --expect-digest 1a202243f26505b4337dfb9a79431581733076f82889fd464d04d64457f24d76
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612280000000 --shard 3/4 --expect-digest 185d324f572868d62c662fa18b828de58875a21dc969cc821a788e5020732cfe
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612280000000 --shard 4/4 --expect-digest 79c34daf107595cbc44e30abc72ae64065ce592b880343efa066eb68ad86d424
pipberry sim campaign --scenario all --seeds 100000 --from 202612280000000 --expect-digest 447b80e7ce51ee5c0d67363abe8cbf00c80563c1ddba25a59cf57a1498f0c7b2
pipberry sim campaign --scenario SC-14 --seeds 25000 --from 202612280000000 --cg-size 1 --expect-digest 9d23ed227304ad54440e5963fd2c7d766e90e5aaa6e17af4d8d4805a97cfd88d
pipberry sim campaign --scenario SC-14 --seeds 25000 --from 202612280000000 --cg-size 4 --expect-digest f7dc0bf0ec866e22cf000d0a6a10de8b33a9a6452fbed56a26b2c9158ca8352e
pipberry sim campaign --scenario SC-14 --seeds 25000 --from 202612280000000 --cg-size 16 --expect-digest 80f1b2479027bbe73ae514bf0075ae905ba6f7118b41f188bc883efb066ab09b
```

## Earlier releases

| Release | Commit | Seeds | Failed | Buckets audited | With findings | Events | Store faults |
|---|---|---:|---:|---:|---:|---:|---:|
| 0.1.8 | [`92ecbb4`](https://github.com/jackeddisciple/pipberry/commit/92ecbb4c7c8840c509ae6ca289bc96274efeb26e) | 1,075,000 | 0 | 56,580 | 0 | 7,800,327,758 | 114,880,587 |

## What this does not show

- A seed that finds nothing says so about one run. How many seeds it takes to find a mistake that is
  there is in the [bug zoo](bug-zoo.md). One that shows up in fewer than one run in a million can still
  be in there.
- The code under test is the real one, but the store, the network and the clocks are simulated. What
  real stores do is in the [provider matrix](providers.md), what real processes do in the
  [soak](b15-soak.md).
