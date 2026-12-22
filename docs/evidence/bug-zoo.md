# The bug zoo

Twelve protocol mistakes, planted behind a build tag to test the tests. Each is turned on in
the scenario meant to provoke it, and seeds run in order until the simulator has caught it 25
times, by the invariant it is meant to break. "Median" is how many seeds that takes, "worst" the
longest wait, and "fail" how many of all the seeds broke anything. A bug counts as caught if the
median is within 10,000 seeds. The first failure is then
[minimized](../adr/034-minimizing-failures.md).

| ID | Bug | What it does | Breaks | Scenario | Median | Worst | Fail | Events | Minimized | Faults | Nodes |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| BZ-01 | `ack-on-timeout` | a commit that timed out is acknowledged | INV-01 | SC-03 | 1 | 3 | 74% | 3,524 | 33 | 1 | 2 |
| BZ-02 | `recommits-on-timeout` | a commit that timed out is committed again in the next slot | INV-06 | SC-03 | 1 | 2 | 96% | 15,389 | 63 | 1 | 3 |
| BZ-03 | `reuses-offsets` | a batch that lost its slot keeps the offsets it had there | INV-02 | SC-04 | 13 | 34 | 8% | 24,039 | 199 | 3 | 5 |
| BZ-04 | `writes-before-epoch` | writes that wait for a takeover are committed ahead of the epoch change | INV-07 | SC-04 | 3 | 14 | 26% | 8,501 | 111 | 1 | 5 |
| BZ-05 | `ignores-fence` | a fenced writer moves on to the next slot at its old epoch | INV-07 | SC-04 | 4 | 33 | 40% | 33,708 | 95 | 2 | 3 |
| BZ-06 | `recovery-skips-producers` | recovery drops the checkpoint's producer table | INV-11 | SC-12 | 1 | 1 | 100% | 4,562 | 59 | 2 | 2 |
| BZ-07 | `gc-skips-slot-check` | the gc deletes segments whose intent slots are still open | INV-10 | SC-11 | 1 | 2 | 96% | 9,392 | 57 | 0 | 2 |
| BZ-08 | `reads-from-listing` | a fetch at the head is answered from the newest segment in seg/ | INV-04 | SC-03 | 1 | 3 | 68% | 3,976 | 163 | 1 | 7 |
| BZ-09 | `checkpoint-skips-producers` | checkpoints leave the producer table out | INV-12 | SC-12 | 1 | 1 | 100% | 4,562 | 96 | 1 | 5 |
| BZ-10 | `trims-past-end` | a trim may put the log start past the end of the log | INV-02 | SC-11 | 1 | 6 | 48% | 41,427 | 28 | 0 | 1 |
| BZ-11 | `epoch-from-memory` | a takeover counts on from the last epoch the writer had itself | INV-13 | SC-04 | 3 | 17 | 23% | 33,717 | 73 | 2 | 2 |
| BZ-12 | `skips-head-probe` | a fresh fetch is answered from a cached head | INV-03 | SC-04 | 3 | 19 | 17% | 3,923 | 229 | 0 | 9 |

12 of 12 caught. Half of the counterexamples have 73 events or fewer, the longest has 229.

## Other planted bugs

These cover what the twelve do not: a bug for every remaining invariant, and more ways to break
the ones above.

| Bug | What it does | Breaks | Scenario | Median | Worst | Fail | Events | Minimized | Faults | Nodes |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| `offsets-at-seal` | offsets are assigned before the commit ahead lands | INV-02 | SC-02 | 1 | 1 | 100% | 28,323 | 44 | 1 | 4 |
| `cache-by-offset` | the block cache forgets which segment a block came from | INV-04 | SC-01 | 1 | 1 | 100% | 1,711 | 124 | 0 | 3 |
| `partial-fetch` | a fetch answers before all its blocks arrived | INV-05 | SC-01 | 1 | 2 | 93% | 1,441 | 67 | 0 | 5 |
| `skips-dedup` | a retried batch is committed again | INV-06 | SC-04 | 1 | 3 | 81% | 31,738 | 87 | 1 | 3 |
| `link-at-seal` | a commit links to a head that has moved | INV-08 | SC-02 | 1 | 1 | 100% | 28,323 | 44 | 1 | 4 |
| `commit-before-upload` | a commit does not wait for its segment | INV-09 | SC-02 | 1 | 1 | 100% | 2,787 | 46 | 0 | 5 |
| `serves-unclaimed` | a writer serves at another agent's epoch | INV-13 | SC-11 | 1 | 1 | 100% | 50,000 | 55 | 0 | 5 |
| `offsets-past-log` | agents take an offset past the end of the log | INV-14 | SC-13 | 1 | 1 | 100% | 3,661 | 116 | 0 | 7 |
| `skips-failover` | agents do not take over the groups of a dead agent | INV-15 | SC-05 | 1 | 4 | 63% | 11,259 | 721 | 2 | 3 |
| `forgets-retry` | a commit that timed out is never looked at again | INV-15 | SC-03 | 1 | 1 | 100% | 31,800 | 114 | 1 | 1 |
| `admits-any-store` | agents start on a store whose profile is unsupported | INV-16 | SC-01 | 1 | 1 | 100% | 1,887 | 32 | 0 | 2 |

11 of 11 caught. Half of the counterexamples have 67 events or fewer, the longest has 721.

## Try it

```sh
make zoo          # measures all of them again and rewrites this page
bin/pipberry-planted sim inspect sim-out/zoo/<bundle>
```

The numbers are a function of the code and the seeds (from 1), not of the machine. `make check`
runs a shorter version, and fails if a bug is not found or does not shrink by 90%.
