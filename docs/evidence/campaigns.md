# Simulation campaigns

A campaign runs clusters by the thousand. A seed decides what each of them does, what goes wrong and
when. All 16 [invariants](../simulation.md#checks) are checked in every run, and the bucket that some
leave behind goes to the [verifier](../verifier.md), which shares no code with the engine. This is
what ran before each release.

Generated from the raw reports in `docs/evidence/campaigns/` by `make campaign-evidence`. Do not edit by hand.

## 0.1.8

**No seed of 1,075,000 broke an invariant**, and the verifier found damage in none of 56,580 buckets.
All of it ran commit [`92ecbb4`](https://github.com/jackeddisciple/pipberry/commit/92ecbb4c7c8840c509ae6ca289bc96274efeb26e)
on runners of GitHub Actions with 4 cores (linux/amd64, go1.27.5), for 13 core hours.

| Campaign | Seeds | Failed | Buckets audited | Events | Store faults | Takeovers | Operations judged |
|---|---:|---:|---:|---:|---:|---:|---:|
| SC-14 swarm | 1,000,000 | 0 | 52,632 | 7,225,989,964 | 106,687,767 | 5,554,304 | 119,837,505 |
| SC-14 swarm, `--cg-size 1` | 25,000 | 0 | 1,316 | 179,513,950 | 2,672,101 | 148,318 | 2,834,872 |
| SC-14 swarm, `--cg-size 4` | 25,000 | 0 | 1,316 | 183,942,520 | 2,709,195 | 135,882 | 3,161,800 |
| SC-14 swarm, `--cg-size 16` | 25,000 | 0 | 1,316 | 210,881,324 | 2,811,524 | 136,543 | 4,863,757 |

The history of every partition was checked for being linearizable, 130,697,934 appends and fresh reads in all.
Cached reads promise less: 230,468 of 51,354,849 missed something that had been acknowledged, for
91 ms of simulated time at most.

### Run it again

A seed does the same on every machine. So whoever checks out that commit and runs one of these lines has
to get the same digest, which is a hash over the trace of every run:

```sh
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612270000000 --shard 1/4 --expect-digest 695047f28678c93c7d9c1c19f1229954e3cd701e5842f2c6efd35a0f9cdb0a97
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612270000000 --shard 2/4 --expect-digest 18a67937ef9c5fe015fc02c73eb3174502b738741acbb265c92cee05d5ce4713
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612270000000 --shard 3/4 --expect-digest 9b857f9df5ea021dc50a443d6fceb89e46ba826238529629025c0192aeecd467
pipberry sim campaign --scenario SC-14 --seeds 1000000 --from 202612270000000 --shard 4/4 --expect-digest 2d2b48ed388c02ff6f15249e2576057e37ad239e4dac709217f892f9b1192e67
pipberry sim campaign --scenario SC-14 --seeds 25000 --from 202612270000000 --cg-size 1 --expect-digest 40befea2b5169033c8ba9fd11b37459f29cf06f766f3b7e366e2bdd08f681832
pipberry sim campaign --scenario SC-14 --seeds 25000 --from 202612270000000 --cg-size 4 --expect-digest 3472fd29eb4ab536f6ae00126deb829aab93eeb7350b69c5f1aa39e3134065ef
pipberry sim campaign --scenario SC-14 --seeds 25000 --from 202612270000000 --cg-size 16 --expect-digest a9d902d8fc325863ae669f5624b7a6623a29a38f750a39b0a0e8257afe796e42
```

## What this does not show

- A seed that finds nothing says so about one run. How many seeds it takes to find a mistake that is
  there is in the [bug zoo](bug-zoo.md). One that shows up in fewer than one run in a million can still
  be in there.
- The code under test is the real one, but the store, the network and the clocks are simulated. What
  real stores do is in the [provider matrix](providers.md), what real processes do in the
  [soak](b15-soak.md).
