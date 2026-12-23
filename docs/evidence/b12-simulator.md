# B-12: simulator throughput

Seeds per minute and events per second for each scenario on one core, from
`BenchmarkSimulator` in `internal/sim/bench_test.go` (`make sim-bench`, GOMAXPROCS 1). The
target is at least 1,000 seeds per minute per core on a standard scenario. The nightly
workflow runs the same benchmark on a GitHub Actions runner and prints it in the job summary.

Laptop: Apple M1, 8 cores, darwin/arm64, Go 1.27.5, 24 December 2026, 100 seeds each. The two
releases ran in turns, scenario by scenario, on an otherwise idle laptop, so compare the columns
with each other and not with another day's figures.

| Scenario | 0.1.5 seeds/min | 0.1.6 seeds/min | 0.1.6 events/s |
|---|---:|---:|---:|
| SC-01 single-writer-happy-path | 7,763 | 7,707 | 194,259 |
| SC-02 concurrent-producers | 3,050 | 3,016 | 172,773 |
| SC-03 ambiguous-commit | 6,119 | 6,038 | 402,430 |
| SC-04 delayed-apply | 4,062 | 3,780 | 329,472 |
| SC-05 takeover-storm | 2,468 | 2,365 | 207,272 |
| SC-06 split-brain | 2,867 | 2,776 | 218,807 |
| SC-07 paused-owner | 2,458 | 2,494 | 249,499 |
| SC-08 clock-chaos | 4,770 | 4,679 | 154,698 |
| SC-09 slow-and-throttled-store | 6,549 | 6,428 | 196,939 |
| SC-10 store-outage | 6,530 | 6,117 | 212,557 |
| SC-11 retention-and-gc | 1,936 | 1,522 | 253,216 |
| SC-12 checkpoint-churn | 2,336 | 2,152 | 105,193 |
| SC-13 consumer-offsets | 4,764 | 4,515 | 226,920 |
| SC-14 swarm | 2,184 | 1,664 | 215,114 |
| SC-15 pruned-chains | | 241 | 72,778 |

SC-15 misses the target by a factor of four. Its runs last longer, since a log has to outgrow three
checkpoints before anything can be pruned, and takeovers, readers and pruners keep reading it again.
The smoke and sharded campaigns give it as many seeds as any other scenario all the same.

SC-11 and SC-14 lost a fifth to a quarter to more work per run: owners enforce retention, readers
load checkpoints and the collector that ships replaced a simpler one. The others are within 8% of
0.1.5. Judging the histories comes on top. Campaign reports divide by every worker, efficiency cores
included, and count that judging, so their per core figure is lower than this table's.
