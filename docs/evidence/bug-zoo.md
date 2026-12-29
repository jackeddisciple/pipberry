# The bug zoo

Twelve protocol mistakes, planted behind a build tag to test the tests. Each is turned on in
the scenario meant to provoke it, and seeds run in order until the simulator has caught it 25
times, by the invariant it is meant to break. "Median" is how many seeds that takes, "worst" the
longest wait, and "fail" how many of all the seeds broke anything. A bug counts as caught if the
median is within 10,000 seeds. The first failure is then [minimized](../adr/034-minimizing-failures.md),
and the name of the bug leads to what is left of it, drawn as a timeline. How many events that is
leads to the same run beside one without the bug. For bugs that nobody planted see
[what the simulator found](found-bugs.md).

| ID | Bug | What it does | Breaks | Scenario | Median | Worst | Fail | Events | Minimized | Faults | Nodes |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| BZ-01 | [`ack-on-timeout`](https://jackeddisciple.github.io/pipberry/counterexamples/ack-on-timeout.html) | a commit that timed out is acknowledged | INV-01 | SC-03 | 1 | 2 | 72% | 3,616 | [52](https://jackeddisciple.github.io/pipberry/counterexamples/ack-on-timeout-side-by-side.html) | 1 | 2 |
| BZ-02 | [`recommits-on-timeout`](https://jackeddisciple.github.io/pipberry/counterexamples/recommits-on-timeout.html) | a commit that timed out is committed again in the next slot | INV-06 | SC-03 | 1 | 2 | 96% | 15,327 | [86](https://jackeddisciple.github.io/pipberry/counterexamples/recommits-on-timeout-side-by-side.html) | 1 | 5 |
| BZ-03 | [`reuses-offsets`](https://jackeddisciple.github.io/pipberry/counterexamples/reuses-offsets.html) | a batch that lost its slot keeps the offsets it had there | INV-02 | SC-04 | 9 | 42 | 9% | 34,993 | [547](https://jackeddisciple.github.io/pipberry/counterexamples/reuses-offsets-side-by-side.html) | 5 | 5 |
| BZ-04 | [`writes-before-epoch`](https://jackeddisciple.github.io/pipberry/counterexamples/writes-before-epoch.html) | writes that wait for a takeover are committed ahead of the epoch change | INV-07 | SC-04 | 2 | 12 | 31% | 8,379 | [220](https://jackeddisciple.github.io/pipberry/counterexamples/writes-before-epoch-side-by-side.html) | 1 | 5 |
| BZ-05 | [`ignores-fence`](https://jackeddisciple.github.io/pipberry/counterexamples/ignores-fence.html) | a fenced writer moves on to the next slot at its old epoch | INV-07 | SC-04 | 6 | 15 | 38% | 34,532 | [67](https://jackeddisciple.github.io/pipberry/counterexamples/ignores-fence-side-by-side.html) | 1 | 2 |
| BZ-06 | [`recovery-skips-producers`](https://jackeddisciple.github.io/pipberry/counterexamples/recovery-skips-producers.html) | recovery drops the checkpoint's producer table | INV-11 | SC-12 | 1 | 1 | 100% | 4,287 | [59](https://jackeddisciple.github.io/pipberry/counterexamples/recovery-skips-producers-side-by-side.html) | 2 | 2 |
| BZ-07 | [`gc-skips-slot-check`](https://jackeddisciple.github.io/pipberry/counterexamples/gc-skips-slot-check.html) | the gc deletes segments whose intent slots are still open | INV-10 | SC-11 | 1 | 4 | 64% | 7,325 | [59](https://jackeddisciple.github.io/pipberry/counterexamples/gc-skips-slot-check-side-by-side.html) | 1 | 2 |
| BZ-08 | [`reads-from-listing`](https://jackeddisciple.github.io/pipberry/counterexamples/reads-from-listing.html) | a fetch at the head is answered from the newest segment in seg/ | INV-04 | SC-03 | 2 | 6 | 50% | 3,743 | [89](https://jackeddisciple.github.io/pipberry/counterexamples/reads-from-listing-side-by-side.html) | 1 | 3 |
| BZ-09 | [`checkpoint-skips-producers`](https://jackeddisciple.github.io/pipberry/counterexamples/checkpoint-skips-producers.html) | checkpoints leave the producer table out | INV-12 | SC-12 | 1 | 1 | 100% | 4,368 | [39](https://jackeddisciple.github.io/pipberry/counterexamples/checkpoint-skips-producers-side-by-side.html) | 1 | 2 |
| BZ-10 | [`trims-past-end`](https://jackeddisciple.github.io/pipberry/counterexamples/trims-past-end.html) | a trim may put the log start past the end of the log | INV-02 | SC-11 | 1 | 6 | 51% | 37,407 | [28](https://jackeddisciple.github.io/pipberry/counterexamples/trims-past-end-side-by-side.html) | 0 | 1 |
| BZ-11 | [`epoch-from-memory`](https://jackeddisciple.github.io/pipberry/counterexamples/epoch-from-memory.html) | a takeover counts on from the last epoch the writer had itself | INV-13 | SC-04 | 3 | 10 | 25% | 18,312 | [107](https://jackeddisciple.github.io/pipberry/counterexamples/epoch-from-memory-side-by-side.html) | 3 | 2 |
| BZ-12 | [`skips-head-probe`](https://jackeddisciple.github.io/pipberry/counterexamples/skips-head-probe.html) | a fresh fetch is answered from a cached head | INV-03 | SC-04 | 8 | 34 | 10% | 4,303 | [252](https://jackeddisciple.github.io/pipberry/counterexamples/skips-head-probe-side-by-side.html) | 0 | 5 |

12 of 12 caught. Half of the counterexamples have 67 events or fewer, the longest has 547.

## Other planted bugs

These cover what the twelve do not: a bug for every remaining invariant, and more ways to break
the ones above.

| Bug | What it does | Breaks | Scenario | Median | Worst | Fail | Events | Minimized | Faults | Nodes |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| [`offsets-at-seal`](https://jackeddisciple.github.io/pipberry/counterexamples/offsets-at-seal.html) | offsets are assigned before the commit ahead lands | INV-02 | SC-02 | 1 | 1 | 100% | 29,317 | [44](https://jackeddisciple.github.io/pipberry/counterexamples/offsets-at-seal-side-by-side.html) | 1 | 4 |
| [`cache-by-offset`](https://jackeddisciple.github.io/pipberry/counterexamples/cache-by-offset.html) | the block cache forgets which segment a block came from | INV-04 | SC-01 | 1 | 1 | 100% | 1,712 | [115](https://jackeddisciple.github.io/pipberry/counterexamples/cache-by-offset-side-by-side.html) | 0 | 3 |
| [`partial-fetch`](https://jackeddisciple.github.io/pipberry/counterexamples/partial-fetch.html) | a fetch answers before all its blocks arrived | INV-05 | SC-01 | 1 | 2 | 83% | 1,470 | [95](https://jackeddisciple.github.io/pipberry/counterexamples/partial-fetch-side-by-side.html) | 0 | 3 |
| [`skips-dedup`](https://jackeddisciple.github.io/pipberry/counterexamples/skips-dedup.html) | a retried batch is committed again | INV-06 | SC-04 | 1 | 4 | 71% | 31,709 | [108](https://jackeddisciple.github.io/pipberry/counterexamples/skips-dedup-side-by-side.html) | 1 | 4 |
| [`link-at-seal`](https://jackeddisciple.github.io/pipberry/counterexamples/link-at-seal.html) | a commit links to a head that has moved | INV-08 | SC-02 | 1 | 1 | 100% | 29,317 | [44](https://jackeddisciple.github.io/pipberry/counterexamples/link-at-seal-side-by-side.html) | 1 | 4 |
| [`prunes-takeovers`](https://jackeddisciple.github.io/pipberry/counterexamples/prunes-takeovers.html) | pruning deletes epoch changes like any other record | INV-08 | SC-15 | 1 | 4 | 64% | 20,507 | [679](https://jackeddisciple.github.io/pipberry/counterexamples/prunes-takeovers-side-by-side.html) | 1 | 8 |
| [`commit-before-upload`](https://jackeddisciple.github.io/pipberry/counterexamples/commit-before-upload.html) | a commit does not wait for its segment | INV-09 | SC-02 | 1 | 5 | 63% | 2,735 | [46](https://jackeddisciple.github.io/pipberry/counterexamples/commit-before-upload-side-by-side.html) | 0 | 5 |
| [`collects-for-one`](https://jackeddisciple.github.io/pipberry/counterexamples/collects-for-one.html) | the gc deletes a shared segment once its first group is done with it | INV-10 | SC-11 | 10 | 46 | 8% | 7,379 | [461](https://jackeddisciple.github.io/pipberry/counterexamples/collects-for-one-side-by-side.html) | 0 | 5 |
| [`prunes-inline`](https://jackeddisciple.github.io/pipberry/counterexamples/prunes-inline.html) | pruning deletes records that hold live data inline | INV-10 | SC-15 | 4 | 25 | 16% | 18,108 | [158](https://jackeddisciple.github.io/pipberry/counterexamples/prunes-inline-side-by-side.html) | 3 | 2 |
| [`trusts-missing`](https://jackeddisciple.github.io/pipberry/counterexamples/trusts-missing.html) | a pruned record is taken for the end of the chain | INV-11 | SC-15 | 2 | 4 | 57% | 21,030 | [242](https://jackeddisciple.github.io/pipberry/counterexamples/trusts-missing-side-by-side.html) | 1 | 5 |
| [`trusts-slot`](https://jackeddisciple.github.io/pipberry/counterexamples/trusts-slot.html) | a takeover that landed in a pruned slot is believed | INV-12 | SC-15 | 3 | 37 | 23% | 24,415 | [574](https://jackeddisciple.github.io/pipberry/counterexamples/trusts-slot-side-by-side.html) | 3 | 7 |
| [`serves-unclaimed`](https://jackeddisciple.github.io/pipberry/counterexamples/serves-unclaimed.html) | a writer serves at another agent's epoch | INV-13 | SC-11 | 1 | 2 | 100% | 34,510 | [82](https://jackeddisciple.github.io/pipberry/counterexamples/serves-unclaimed-side-by-side.html) | 0 | 4 |
| [`offsets-past-log`](https://jackeddisciple.github.io/pipberry/counterexamples/offsets-past-log.html) | agents take an offset past the end of the log | INV-14 | SC-13 | 1 | 2 | 96% | 3,666 | [67](https://jackeddisciple.github.io/pipberry/counterexamples/offsets-past-log-side-by-side.html) | 0 | 2 |
| [`skips-failover`](https://jackeddisciple.github.io/pipberry/counterexamples/skips-failover.html) | agents do not take over the groups of a dead agent | INV-15 | SC-05 | 1 | 4 | 61% | 11,268 | [725](https://jackeddisciple.github.io/pipberry/counterexamples/skips-failover-side-by-side.html) | 2 | 3 |
| [`forgets-retry`](https://jackeddisciple.github.io/pipberry/counterexamples/forgets-retry.html) | a commit that timed out is never looked at again | INV-15 | SC-03 | 1 | 1 | 100% | 31,815 | [114](https://jackeddisciple.github.io/pipberry/counterexamples/forgets-retry-side-by-side.html) | 1 | 1 |
| [`admits-any-store`](https://jackeddisciple.github.io/pipberry/counterexamples/admits-any-store.html) | agents start on a store whose profile is unsupported | INV-16 | SC-01 | 1 | 1 | 100% | 1,877 | [32](https://jackeddisciple.github.io/pipberry/counterexamples/admits-any-store-side-by-side.html) | 0 | 2 |

16 of 16 caught. Half of the counterexamples have 108 events or fewer, the longest has 725.

## Try it

```sh
pipberry sim inspect testdata/zoo/ack-on-timeout
make zoo          # measures all of them again and rewrites this page and testdata/zoo
bin/pipberry-planted sim replay --bundle testdata/zoo/ack-on-timeout --allow-build-mismatch
```

The numbers are a function of the code and the seeds (from 1), not of the machine. `make check`
runs a shorter version, and fails if a bug is not found, does not shrink by 90%, or if one of the
counterexamples above no longer breaks what it broke.
