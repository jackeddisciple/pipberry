# B-12: simulator throughput

Seeds per minute and events per second for each scenario on one core, from
`BenchmarkSimulator` in `internal/sim/bench_test.go` (`make sim-bench`, GOMAXPROCS 1). The
target is at least 1,000 seeds per minute per core on a standard scenario. The nightly
workflow runs the same benchmark on a GitHub Actions runner and prints it in the job summary.

Laptop: Apple M1, 8 cores, darwin/arm64, Go 1.27.5, 22 December 2026, 100 seeds each. The two
releases ran in turns, scenario by scenario, on an idle laptop, so compare the columns with each
other and not with another day's figures.

| Scenario | 0.1.0 seeds/min | 0.1.2 seeds/min | 0.1.2 events/s |
|---|---:|---:|---:|
| SC-01 single-writer-happy-path | 7,880 | 7,890 | 198,705 |
| SC-02 concurrent-producers | 3,044 | 3,044 | 176,242 |
| SC-03 ambiguous-commit | 6,178 | 5,958 | 396,134 |
| SC-04 delayed-apply | 3,943 | 4,073 | 354,042 |
| SC-05 takeover-storm | 3,425 | 2,442 | 215,160 |
| SC-06 split-brain | 4,554 | 2,731 | 217,815 |
| SC-07 paused-owner | 4,951 | 2,521 | 252,395 |
| SC-08 clock-chaos | 4,570 | 4,774 | 157,723 |
| SC-09 slow-and-throttled-store | 6,563 | 6,533 | 198,514 |
| SC-10 store-outage | 6,640 | 6,418 | 221,917 |
| SC-11 retention-and-gc | 1,936 | 1,969 | 271,090 |
| SC-12 checkpoint-churn | 2,355 | 2,301 | 114,192 |
| SC-13 consumer-offsets | 5,198 | 4,823 | 243,417 |
| SC-14 swarm | 2,719 | 2,186 | 251,958 |

Every scenario clears 2,000 seeds per minute on one core but SC-11, at just under. SC-05, SC-06
and SC-07 run five agents with heartbeats instead of three without, and SC-14 does so on some
seeds: more happens in a run, so they do fewer runs and more events in the same time. The others
are within 8% of 0.1.0. Judging the histories comes on top. Campaign reports divide by every
worker, efficiency cores included, and count that judging, so their per core figure is lower
than this table's.
