# B-16: what garbage collection frees and costs

What one `pipberry gc run` deletes on MinIO and how many requests that takes, by how much of the
bucket is orphaned and trimmed, and what it costs to have several runs at once.

Real writers filled 8 groups with 1,000 appends each. Every append has two 1 KiB records and a
segment of its own, the most segments a log can have. The orphans carry the headers of appends that
lost their slot. Each row is the median of three runs, each on a fresh bucket. After every run
`pipberry-verify --deep` audited what was left, and found nothing wrong. `make gc-bench` runs it again.

Laptop: Apple M1, 8 cores, darwin/arm64, Go 1.27.5, 24 December 2026, in light use, with MinIO in a
Docker VM on the same machine.

## One run

| Orphans per 100 appends | Trimmed | Segments | Deleted | MiB freed | Seconds | LIST | GET | DELETE | S3 $ per 1M deleted |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 0% | 8000 | 0 | 0.0 | 0.49 | 16 | 200 | 0 |  |
| 1 | 0% | 8080 | 80 | 0.2 | 0.60 | 17 | 371 | 80 | 2.92 |
| 10 | 0% | 8800 | 800 | 1.7 | 1.05 | 17 | 1808 | 800 | 1.01 |
| 0 | 50% | 8000 | 4000 | 8.6 | 3.34 | 16 | 8136 | 4000 | 0.83 |
| 1 | 50% | 8080 | 4080 | 8.8 | 3.92 | 17 | 8296 | 4080 | 0.83 |
| 10 | 50% | 8800 | 4800 | 10.3 | 4.97 | 17 | 9736 | 4800 | 0.83 |
| 0 | 90% | 8000 | 7200 | 15.4 | 6.78 | 16 | 14536 | 7200 | 0.82 |
| 1 | 90% | 8080 | 7280 | 15.6 | 6.96 | 17 | 14696 | 7280 | 0.82 |
| 10 | 90% | 8800 | 8000 | 17.2 | 8.22 | 17 | 16136 | 8000 | 0.82 |

- Every orphan and every segment that was trimmed whole went, and nothing else did.
- One that goes costs two GETs, its header and the record in its slot, and a DELETE, which S3 does
  not charge for: $0.80 per million at list prices ($5 per million LISTs, $0.40 per million GETs).
  Each further slot in a header adds a GET.
- One that stays costs its share of a LIST, a thousandth. Finding out that all 8,000 are live took 16
  LISTs, and 200 GETs for the checkpoints and the records after them.
- Storing 35 KB for a month costs about as much as those two GETs, at $0.023 per GB and month. So a
  segment of 2 KB like these pays for its collection only after more than a year, and one of a
  megabyte within a day or two. Batching appends saves far more than collecting less often.

## Several runs at once

On the last bucket above, 8,800 segments of which 8,000 can go, and on its commit records:

| What | Runs at once | Deleted | Seconds | LIST | GET | DELETE | S3 $ |
|---|---:|---:|---:|---:|---:|---:|---:|
| segments | 1 | 8000 | 8.12 | 17 | 16136 | 8000 | 0.0065 |
| segments | 2 | 8000 | 12.41 | 34 | 31909 | 15637 | 0.0129 |
| segments | 4 | 8000 | 21.83 | 68 | 62824 | 30280 | 0.0255 |
| old records | 1 | 6112 | 5.02 | 33 | 8104 | 6112 | 0.0034 |
| old records | 2 | 6112 | 8.12 | 66 | 16208 | 12224 | 0.0068 |
| old records | 4 | 6112 | 14.82 | 132 | 32416 | 24448 | 0.0136 |

- Nobody elects a collector, so this is the price: each run more sends about as many requests again.
  Four at once cost 3.9 times one for segments and 4 times for old records. That is two cents more
  for 8,000 segments, and it happens only when schedules overlap.
- They delete the same objects as one run does, and the audit is as clean.
- They also take longer here, because MinIO shares the cores with all of them.
- Old records cost a GET each whether they go or stay, since the log is replayed before any of it is
  deleted.

MinIO is free, and no paid provider was used. How fast one is has not been measured.
