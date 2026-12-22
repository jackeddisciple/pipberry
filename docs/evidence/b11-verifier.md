# B-11: verifier throughput and cost

How fast `pipberry-verify` audits a bucket on MinIO, and what the same requests cost at S3 list
prices, by mode and reads in flight. The target is a standard audit of 1,000,000 commit records in
at most 10 minutes with 64 reads in flight.

Real writers filled 16 groups with 625 appends each. Every append has a segment of its own, which
is the most objects a log can have per record: 20,018 objects, 12 MB. Each row is the median of
three audits. The last two columns scale the row to a million records. `make verify-bench` runs it
again.

Laptop: Apple M1, 8 cores, darwin/arm64, Go 1.27.5, 22 December 2026, in light use, with MinIO in
a Docker VM on the same machine.

| Mode | In flight | Records | Objects read | Seconds | Objects/s | LIST | GET | S3 $ per 1M records | 1M records take |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| quick | 4 | 16 | 18 | 0.80 | 23 | 52 | 34 |  |  |
| quick | 16 | 16 | 18 | 0.65 | 28 | 52 | 34 |  |  |
| quick | 64 | 16 | 18 | 0.65 | 28 | 52 | 34 |  |  |
| quick | 256 | 16 | 18 | 0.65 | 28 | 52 | 34 |  |  |
| standard | 4 | 10016 | 10018 | 6.29 | 1593 | 26 | 10018 | 0.41 | 10m27s |
| standard | 16 | 10016 | 10018 | 4.21 | 2381 | 26 | 10018 | 0.41 | 7m0s |
| standard | 64 | 10016 | 10018 | 3.64 | 2749 | 26 | 10018 | 0.41 | 6m3s |
| standard | 256 | 10016 | 10018 | 3.71 | 2699 | 26 | 10018 | 0.41 | 6m10s |
| deep | 4 | 10016 | 20018 | 11.12 | 1800 | 26 | 20018 | 0.81 | 18m30s |
| deep | 16 | 10016 | 20018 | 7.78 | 2573 | 26 | 20018 | 0.81 | 12m56s |
| deep | 64 | 10016 | 20018 | 6.98 | 2867 | 26 | 20018 | 0.81 | 11m36s |
| deep | 256 | 10016 | 20018 | 7.33 | 2730 | 26 | 20018 | 0.81 | 12m12s |
| deep, a tar | 64 | 10016 | 20018 | 0.10 | 194350 | 0 | 0 | 0.00 | 10s |

- The target is met: about 6 minutes for a million records with 64 reads in flight, the default.
  More than 64 does not help here, probably because MinIO shares the cores with the verifier.
- The verifier itself is not the limit. From a tar, without a store, it checks about 190,000 objects
  per second, and a tar ten times this size (200,114 objects) took 1.85 s, about 108,000 per second.
- Deep mode reads one more object per record here. With segments shared by many appends it reads
  fewer.
- Quick mode reads 18 objects however long the chains are. Its time goes to listings.
- MinIO is free. At S3 list prices ($5 per million LISTs, $0.40 per million GETs) a million records
  cost $0.41 in standard mode and $0.81 in deep mode, before traffic. No paid provider was used, and
  how fast one is has not been measured.
