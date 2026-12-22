# B-12: simulator throughput

Seeds per minute and events per second for each scenario on one core, from
`BenchmarkSimulator` in `internal/sim/bench_test.go` (`make sim-bench`, GOMAXPROCS 1). The
target is at least 1,000 seeds per minute per core on a standard scenario. The nightly
workflow runs the same benchmark on a GitHub Actions runner and prints it in the job summary.

Laptop: Apple M1, 8 cores, darwin/arm64, Go 1.27.5, 22 December 2026, 100 seeds each. The two
releases ran in turns, scenario by scenario, on a laptop in everyday use, so compare the
columns with each other and not with another day's figures.

| Scenario | 0.0.9 seeds/min | 0.1.0 seeds/min | 0.1.0 events/s |
|---|---:|---:|---:|
| SC-01 single-writer-happy-path | 4,245 | 4,524 | 113,930 |
| SC-02 concurrent-producers | 1,664 | 1,883 | 109,012 |
| SC-03 ambiguous-commit | 3,326 | 3,571 | 237,432 |
| SC-04 delayed-apply | 2,450 | 2,538 | 220,588 |
| SC-05 takeover-storm | 2,227 | 2,100 | 97,618 |
| SC-06 split-brain | 2,694 | 2,815 | 103,304 |
| SC-07 paused-owner | 3,266 | 3,029 | 101,127 |
| SC-08 clock-chaos | 2,962 | 2,787 | 92,081 |
| SC-09 slow-and-throttled-store | 3,911 | 3,737 | 113,546 |
| SC-10 store-outage | 3,747 | 4,095 | 141,569 |
| SC-11 retention-and-gc | 1,206 | 1,228 | 168,321 |
| SC-12 checkpoint-churn | 1,364 | 1,457 | 72,291 |
| SC-13 consumer-offsets | 3,313 | 3,285 | 156,862 |
| SC-14 swarm | 1,589 | 1,684 | 139,033 |

Every scenario clears 1,000 seeds per minute on one core. 0.1.0 checks all invariants as the
run goes and records every client's history, and lands between 7% slower and 13% faster than
0.0.9: the final replay it no longer needs pays for the rest. Judging the histories afterwards
comes on top. Campaign reports divide by every worker, efficiency cores included, and count
that judging, so their per core figure is lower than this table's.
