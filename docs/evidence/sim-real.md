# Simulator against a real store

The same clients and agents run twice: in the simulator, on a store as fast as the provider lab
measured `minio` (suites ed484cd, 2026-12-23), and as real agents in one process on the real store. The
simulator was given the latency of single requests and nothing about these runs. The median and
p99 wait, the commits and the requests have to agree within 2 times, a limit set before the first
comparison. Written by `make sim-real` on darwin/arm64 with 8 cores, 2026-12-24.

- A scenario's latency spikes and 503 bursts are put in front of the real store at the same times.
  A spike of 40 adds 39 times what requests of the same run take in calm times, not of what the
  request itself took: in a spike the store is nearly idle, and an idle local MinIO is slower.
- Slow agents are left out, because nobody can slow a real processor down on cue. Partitions are
  rounded up to whole commit groups, because a real topic has no others.
- Refusals are not judged. They come in storms, when a consumer catches up during a burst, and two
  runs of the same seeds on the real store can differ several times over.

## SC-01 single-writer-happy-path

7773 batches over 4 seeds, with producers sending 40 times what the scenario says to last until
its faults arrive.

| | Simulator | Real store | Real / simulated | |
|---|---:|---:|---:|---|
| wait for an ack, median | 9.2 ms | 8.3 ms | 0.89 | agrees |
| wait for an ack, p90 | 10.6 ms | 9.9 ms | 0.93 |  |
| wait for an ack, p99 | 13.9 ms | 13.0 ms | 0.94 | agrees |
| commits | 4485 | 4343 | 0.97 | agrees |
| requests | 15672 | 15049 | 0.96 | agrees |
| requests refused with 503 | 0 | 0 |  |  |
| time to the last ack | 28.7 s | 28.2 s | 0.98 |  |

## SC-09 slow-and-throttled-store

7773 batches over 4 seeds, with producers sending 40 times what the scenario says to last until
its faults arrive.

| | Simulator | Real store | Real / simulated | |
|---|---:|---:|---:|---|
| wait for an ack, median | 9.3 ms | 8.5 ms | 0.91 | agrees |
| wait for an ack, p90 | 12.4 ms | 15.2 ms | 1.22 |  |
| wait for an ack, p99 | 469.8 ms | 433.1 ms | 0.92 | agrees |
| commits | 4503 | 4396 | 0.98 | agrees |
| requests | 17175 | 16590 | 0.97 | agrees |
| requests refused with 503 | 284 | 317 | 1.12 |  |
| time to the last ack | 55.5 s | 55.3 s | 1.00 |  |

