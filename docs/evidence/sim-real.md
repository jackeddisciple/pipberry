# Simulator against a real store

The same clients and agents run twice: in the simulator, on a store as fast as the provider lab
measured `minio` (suites ae3e39c, 2026-12-22), and as real agents in one process on the real store. The
simulator was given the latency of single requests and nothing about these runs. The median and
p99 wait, the commits and the requests have to agree within 2 times, a limit set before the first
comparison. Written by `make sim-real` on darwin/arm64 with 8 cores, 2026-12-22.

- A scenario's latency spikes and 503 bursts are put in front of the real store at the same times.
  A spike of 40 adds 39 times what requests of the same run take in calm times, not of what the
  request itself took: in a spike the store is nearly idle, and an idle local MinIO is slower.
- Slow agents are left out, because nobody can slow a real processor down on cue. Every partition
  is a commit group of its own, which is all that real agents support so far.
- Refusals are not judged. They come in storms, when a consumer catches up during a burst, and two
  runs of the same seeds on the real store can differ several times over.

## SC-01 single-writer-happy-path

7773 batches over 4 seeds, with producers sending 40 times what the scenario says to last until
its faults arrive.

| | Simulator | Real store | Real / simulated | |
|---|---:|---:|---:|---|
| wait for an ack, median | 9.4 ms | 9.1 ms | 0.97 | agrees |
| wait for an ack, p90 | 10.8 ms | 11.0 ms | 1.02 |  |
| wait for an ack, p99 | 12.5 ms | 15.3 ms | 1.22 | agrees |
| commits | 4695 | 4653 | 0.99 | agrees |
| requests | 19078 | 18842 | 0.99 | agrees |
| requests refused with 503 | 0 | 0 |  |  |
| time to the last ack | 28.8 s | 29.4 s | 1.02 |  |

## SC-09 slow-and-throttled-store

7773 batches over 4 seeds, with producers sending 40 times what the scenario says to last until
its faults arrive.

| | Simulator | Real store | Real / simulated | |
|---|---:|---:|---:|---|
| wait for an ack, median | 9.5 ms | 9.1 ms | 0.96 | agrees |
| wait for an ack, p90 | 11.5 ms | 13.3 ms | 1.16 |  |
| wait for an ack, p99 | 337.6 ms | 411.3 ms | 1.22 | agrees |
| commits | 4745 | 4677 | 0.99 | agrees |
| requests | 21337 | 22051 | 1.03 | agrees |
| requests refused with 503 | 1280 | 2564 | 2.00 |  |
| time to the last ack | 56.7 s | 56.6 s | 1.00 |  |

