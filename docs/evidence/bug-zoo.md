# The bug zoo

Twelve protocol mistakes, planted behind a build tag to test the tests. Each is turned on in
the scenario meant to provoke it, and seeds run in order until the simulator has caught it 25
times, by the invariant it is meant to break. "Median" is how many seeds that takes, "worst" the
longest wait, and "fail" how many of all the seeds broke anything. A bug counts as caught if the
median is within 10,000 seeds. The first failure is then
[minimized](../adr/034-minimizing-failures.md).

| ID | Bug | What it does | Breaks | Scenario | Median | Worst | Fail | Events | Minimized | Faults | Nodes |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| BZ-01 | `ack-on-timeout` | a commit that timed out is acknowledged | INV-01 | SC-03 | 1 | 3 | 73% | 3,581 | 52 | 1 | 2 |
| BZ-02 | `recommits-on-timeout` | a commit that timed out is committed again in the next slot | INV-06 | SC-03 | 1 | 2 | 96% | 15,327 | 86 | 1 | 5 |
| BZ-03 | `reuses-offsets` | a batch that lost its slot keeps the offsets it had there | INV-02 | SC-04 | 15 | 60 | 6% | 34,993 | 383 | 6 | 5 |
| BZ-04 | `writes-before-epoch` | writes that wait for a takeover are committed ahead of the epoch change | INV-07 | SC-04 | 2 | 12 | 29% | 8,375 | 220 | 1 | 5 |
| BZ-05 | `ignores-fence` | a fenced writer moves on to the next slot at its old epoch | INV-07 | SC-04 | 4 | 30 | 39% | 34,532 | 67 | 1 | 2 |
| BZ-06 | `recovery-skips-producers` | recovery drops the checkpoint's producer table | INV-11 | SC-12 | 1 | 1 | 100% | 4,287 | 59 | 2 | 2 |
| BZ-07 | `gc-skips-slot-check` | the gc deletes segments whose intent slots are still open | INV-10 | SC-11 | 1 | 4 | 66% | 7,498 | 67 | 1 | 2 |
| BZ-08 | `reads-from-listing` | a fetch at the head is answered from the newest segment in seg/ | INV-04 | SC-03 | 2 | 6 | 45% | 3,888 | 86 | 1 | 3 |
| BZ-09 | `checkpoint-skips-producers` | checkpoints leave the producer table out | INV-12 | SC-12 | 1 | 1 | 100% | 4,368 | 39 | 1 | 2 |
| BZ-10 | `trims-past-end` | a trim may put the log start past the end of the log | INV-02 | SC-11 | 1 | 6 | 51% | 37,407 | 28 | 0 | 1 |
| BZ-11 | `epoch-from-memory` | a takeover counts on from the last epoch the writer had itself | INV-13 | SC-04 | 3 | 10 | 28% | 18,312 | 107 | 3 | 2 |
| BZ-12 | `skips-head-probe` | a fresh fetch is answered from a cached head | INV-03 | SC-04 | 7 | 31 | 10% | 3,906 | 274 | 0 | 7 |

12 of 12 caught. Half of the counterexamples have 67 events or fewer, the longest has 383.

## Other planted bugs

These cover what the twelve do not: a bug for every remaining invariant, and more ways to break
the ones above.

| Bug | What it does | Breaks | Scenario | Median | Worst | Fail | Events | Minimized | Faults | Nodes |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| `offsets-at-seal` | offsets are assigned before the commit ahead lands | INV-02 | SC-02 | 1 | 1 | 100% | 29,317 | 44 | 1 | 4 |
| `cache-by-offset` | the block cache forgets which segment a block came from | INV-04 | SC-01 | 1 | 1 | 100% | 1,712 | 118 | 0 | 3 |
| `partial-fetch` | a fetch answers before all its blocks arrived | INV-05 | SC-01 | 1 | 2 | 89% | 1,314 | 74 | 0 | 3 |
| `skips-dedup` | a retried batch is committed again | INV-06 | SC-04 | 1 | 4 | 71% | 31,709 | 108 | 1 | 4 |
| `link-at-seal` | a commit links to a head that has moved | INV-08 | SC-02 | 1 | 1 | 100% | 29,317 | 44 | 1 | 4 |
| `prunes-takeovers` | pruning deletes epoch changes like any other record | INV-08 | SC-15 | 1 | 4 | 56% | 20,595 | 299 | 1 | 5 |
| `commit-before-upload` | a commit does not wait for its segment | INV-09 | SC-02 | 1 | 5 | 63% | 2,735 | 46 | 0 | 5 |
| `collects-for-one` | the gc deletes a shared segment once its first group is done with it | INV-10 | SC-11 | 10 | 46 | 8% | 7,595 | 171 | 2 | 3 |
| `prunes-inline` | pruning deletes records that hold live data inline | INV-10 | SC-15 | 4 | 25 | 16% | 19,271 | 144 | 0 | 2 |
| `trusts-missing` | a pruned record is taken for the end of the chain | INV-11 | SC-15 | 1 | 5 | 57% | 18,904 | 607 | 4 | 9 |
| `trusts-slot` | a takeover that landed in a pruned slot is believed | INV-12 | SC-15 | 8 | 45 | 18% | 50,000 | 1,530 | 2 | 6 |
| `serves-unclaimed` | a writer serves at another agent's epoch | INV-13 | SC-11 | 1 | 2 | 100% | 34,510 | 82 | 0 | 4 |
| `offsets-past-log` | agents take an offset past the end of the log | INV-14 | SC-13 | 1 | 1 | 100% | 3,666 | 67 | 0 | 2 |
| `skips-failover` | agents do not take over the groups of a dead agent | INV-15 | SC-05 | 1 | 4 | 61% | 11,268 | 725 | 2 | 3 |
| `forgets-retry` | a commit that timed out is never looked at again | INV-15 | SC-03 | 1 | 1 | 100% | 31,815 | 114 | 1 | 1 |
| `admits-any-store` | agents start on a store whose profile is unsupported | INV-16 | SC-01 | 1 | 1 | 100% | 1,877 | 32 | 0 | 2 |

16 of 16 caught. Half of the counterexamples have 108 events or fewer, the longest has 1530.

## Try it

```sh
make zoo          # measures all of them again and rewrites this page
bin/pipberry-planted sim inspect sim-out/zoo/<bundle>
```

The numbers are a function of the code and the seeds (from 1), not of the machine. `make check`
runs a shorter version, and fails if a bug is not found or does not shrink by 90%.
