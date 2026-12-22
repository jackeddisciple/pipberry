# Planted bugs: caught and minimized

One bug is planted against each invariant. Each ran on seeds 1 to 60 of the scenario that
provokes it, and the first seed that broke the bug's own invariant was minimized. "Caught" is
how many of the 60 seeds failed. Measured 22 December 2026 on darwin/arm64, Go 1.27.5.

| Bug | Breaks | Scenario | Caught of 60 | First seed | Events | Minimized | Faults | Nodes | Reruns |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| `ack-on-timeout` | INV-01 | SC-03 | 43 | 2 | 3,524 | 33 | 1 | 2 | 327 |
| `offsets-at-seal` | INV-02 | SC-02 | 60 | 1 | 28,323 | 44 | 1 | 4 | 335 |
| `skips-head-probe` | INV-03 | SC-04 | 11 | 3 | 3,923 | 183 | 0 | 5 | 728 |
| `cache-by-offset` | INV-04 | SC-01 | 60 | 1 | 1,711 | 124 | 0 | 3 | 218 |
| `partial-fetch` | INV-05 | SC-01 | 57 | 2 | 1,441 | 67 | 0 | 5 | 223 |
| `skips-dedup` | INV-06 | SC-04 | 46 | 1 | 31,738 | 87 | 1 | 3 | 381 |
| `ignores-fence` | INV-07 | SC-04 | 27 | 1 | 33,708 | 95 | 2 | 3 | 615 |
| `link-at-seal` | INV-08 | SC-02 | 60 | 1 | 28,323 | 44 | 1 | 4 | 335 |
| `commit-before-upload` | INV-09 | SC-02 | 60 | 1 | 2,787 | 46 | 0 | 5 | 218 |
| `gc-skips-slot-check` | INV-10 | SC-11 | 57 | 1 | 9,460 | 36 | 1 | 2 | 435 |
| `recovery-skips-producers` | INV-11 | SC-12 | 60 | 1 | 4,562 | 100 | 2 | 5 | 394 |
| `checkpoint-skips-producers` | INV-12 | SC-12 | 60 | 1 | 4,562 | 39 | 1 | 2 | 820 |
| `serves-unclaimed` | INV-13 | SC-11 | 60 | 1 | 50,000 | 55 | 0 | 5 | 252 |
| `offsets-past-log` | INV-14 | SC-13 | 60 | 1 | 3,584 | 64 | 0 | 2 | 93 |
| `forgets-retry` | INV-15 | SC-03 | 59 | 1 | 31,800 | 114 | 1 | 1 | 320 |
| `admits-any-store` | INV-16 | SC-01 | 60 | 1 | 1,887 | 32 | 0 | 2 | 163 |

The median counterexample is 60 events. The largest, for `skips-head-probe`, has no fault left
in it, only enough traffic for a fresh read to be answered from a cached head that is behind.
None came near the budget of 2,000 reruns.

`make test-planted` checks that every bug breaks its invariant and shrinks by at least 90%. To
do one by hand:

```sh
go build -tags planted -o bin/pipberry-planted ./cmd/pipberry
bin/pipberry-planted sim campaign --scenario SC-04 --from 1 --seeds 60 --plant ignores-fence
bin/pipberry-planted sim minimize sim-out/bundles/<dir>
```
