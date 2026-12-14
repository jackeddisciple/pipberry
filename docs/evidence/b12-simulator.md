# B-12: simulator throughput

Seeds per minute and events per second for each scenario on one core, from
`make sim-bench` (`BenchmarkSimulator` in `internal/sim/bench_test.go`, 200 seeds each,
GOMAXPROCS 1). The target is at least 1,000 seeds per minute per core on a standard
scenario. The nightly workflow runs the same benchmark on a GitHub Actions runner and
prints it in the job summary.

Laptop: Apple M1, 8 cores, darwin/arm64, Go 1.27.5, 14 December 2026.

| Scenario | Seeds/min | Events/s |
|---|---:|---:|
| SC-01 single-writer-happy-path | 6,294 | 163,450 |
| SC-02 concurrent-producers | 2,467 | 139,946 |
| SC-03 ambiguous-commit | 5,098 | 333,401 |
| SC-04 delayed-apply | 3,475 | 285,571 |
| SC-05 takeover-storm | 2,636 | 116,671 |
| SC-06 split-brain | 3,883 | 144,975 |
| SC-07 paused-owner | 4,674 | 156,915 |
| SC-08 clock-chaos | 4,181 | 138,822 |
| SC-09 slow-and-throttled-store | 5,286 | 163,674 |
| SC-10 store-outage | 5,403 | 185,829 |
| SC-11 retention-and-gc | 1,661 | 210,032 |
| SC-12 checkpoint-churn | 2,076 | 102,751 |
| SC-13 consumer-offsets | 4,781 | 232,634 |
| SC-14 swarm | 2,128 | 168,433 |

Every scenario clears 1,000 seeds per minute on one core. Across all fourteen, 1,000 seeds
take 17 to 18 s on one core and 5 s on eight (`make sim-double`); a 2,000 seed campaign
across every scenario takes about 10 s on the laptop's eight cores. Campaign reports divide
by every worker, efficiency cores included, so their per core figure is lower than this
table's.
