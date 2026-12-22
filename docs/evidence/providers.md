# What object stores really do

Generated from the raw results in `docs/evidence/providers/` by `make provider-evidence`. Do not edit by hand.
The number behind a result is how many trials it stands on, over all runs. "not tested" means
that: nothing is claimed.

| Capability | MinIO | MinIO, four nodes | MinIO, versioned | AWS S3 | Cloudflare R2 |
|---|---|---|---|---|---|
| C1 create-if-absent (PL-01, PL-02) | pass (2,400) | pass (240) | pass (1,200) | not tested | not tested |
| C1 below quorum (PL-01Q) | not tested | pass (10) | not tested | not tested | not tested |
| C2 read after create (PL-04, PL-05) | pass (2,400) | pass (240) | pass (1,200) | not tested | not tested |
| C4 list after create (PL-06) | pass (400) | not tested | pass (200) | not tested | not tested |
| C5 If-Match (PL-03) | pass (2,000) | not tested | pass (1,000) | not tested | not tested |
| C6 checksum enforced (PL-12) | pass (40) | not tested | pass (20) | not tested | not tested |
| Lost reply resolved (PL-07) | pass (400) | not tested | pass (200) | not tested | not tested |
| Late write harmless (PL-08) | pass (600) | not tested | pass (300) | not tested | not tested |
| Conditional multipart (PL-09) | pass (100) | not tested | pass (50) | not tested | not tested |
| Delete against create (PL-10) | pass (200) | not tested | pass (100) | not tested | not tested |
| Stable ETags (PL-13) | pass (100) | not tested | pass (50) | not tested | not tested |
| Whole log under chaos (PL-15) | pass (331) | not tested | pass (28) | not tested | not tested |

## Verdicts for authoritative mode

| Provider | Verdict | Why |
|---|---|---|
| AWS S3 | not tested | no results |
| Cloudflare R2 | not tested | no results |
| MinIO | supported | 3 runs agree |

## What else came out

| Store | Suite | What | Seen |
|---|---|---|---|
| MinIO | PL-11 | threshold | none seen up to 1600 PUT/s on one prefix |
| MinIO | PL-12 | wrong checksum | rejected: 400 XAmzContentChecksumMismatch |
| MinIO | PL-13 | multipart | a hash with the number of parts |
| MinIO | PL-13 | same bytes again | same ETag |
| MinIO | PL-13 | single part | MD5 of the body |
| MinIO, four nodes | PL-01Q | creates below quorum | 0 accepted, 0 refused, 90 without an answer after 3s |
| MinIO, versioned | PL-11 | threshold | none seen up to 1600 PUT/s on one prefix |
| MinIO, versioned | PL-12 | wrong checksum | rejected: 400 XAmzContentChecksumMismatch |
| MinIO, versioned | PL-13 | multipart | a hash with the number of parts |
| MinIO, versioned | PL-13 | same bytes again | same ETag |
| MinIO, versioned | PL-13 | single part | MD5 of the body |

## Late writes

Creates held on the wire past their client's timeout, by what the client did as it gave up.

| Store | Client | Never landed | Landed late | 412 after the key was taken | No answer seen |
|---|---|---|---|---|---|
| MinIO | hung up | 91 | 9 | 0 | 200 |
| MinIO | left open | 0 | 100 | 200 | 0 |
| MinIO, versioned | hung up | 31 | 19 | 0 | 100 |
| MinIO, versioned | left open | 0 | 50 | 100 | 0 |

## The log under chaos

Three agents behind a fault proxy, killed and restarted while writers and readers go on.

| Run | Minutes | Faults | Kills | Acknowledged | Lost or doubled | Longest wait for a write | Commits audited | Verifier errors |
|---|---|---|---|---|---|---|---|---|
| 20261222T193833Z-f760c0ec | 1 | 28 | 13 | 1,975 | 0 | 13s | 166 | 0 |
| 20261222T194038Z-a4ebf10f | 1 | 29 | 13 | 2,130 | 0 | 11.3s | 187 | 0 |
| 20261222T194501Z-42f56f40 | 10 | 274 | 128 | 20,995 | 0 | 19.3s | 1,769 | 0 |
| 20261222T194246Z-7100852f | 1 | 28 | 13 | 2,035 | 0 | 13s | 168 | 0 |

## Latency

Milliseconds as one client sees them, from where the lab ran. Small is 1 KiB, large 1 MiB.

| Store | Request | Samples | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|---|---|
| MinIO | get large | 100 | 5.27 | 5.83 | 6.33 | 6.33 |
| MinIO | get missing | 1,000 | 1.23 | 1.47 | 2.33 | 2.82 |
| MinIO | get small | 1,000 | 1.35 | 1.67 | 2.43 | 2.77 |
| MinIO | list | 1,000 | 3.52 | 4.31 | 5.68 | 8.99 |
| MinIO | put if match | 1,000 | 3.03 | 4.00 | 5.76 | 9.75 |
| MinIO | put large | 100 | 10.48 | 11.70 | 12.34 | 12.34 |
| MinIO | put small | 1,000 | 2.29 | 3.16 | 4.40 | 6.47 |
| MinIO, versioned | get large | 50 | 4.52 | 5.10 | 5.64 | 5.64 |
| MinIO, versioned | get missing | 500 | 0.99 | 1.15 | 1.94 | 2.36 |
| MinIO, versioned | get small | 500 | 1.09 | 1.31 | 2.04 | 2.64 |
| MinIO, versioned | list | 500 | 3.19 | 3.74 | 5.09 | 8.96 |
| MinIO, versioned | put if match | 500 | 2.12 | 2.92 | 4.85 | 7.38 |
| MinIO, versioned | put large | 50 | 9.50 | 10.26 | 10.56 | 10.56 |
| MinIO, versioned | put small | 500 | 1.85 | 2.53 | 3.65 | 4.22 |

## Runs

| Run | Store | Trials, writers | Projected A, B | Used A, B | Result | Note |
|---|---|---|---|---|---|---|
| [20261222T193833Z-f760c0ec](providers/minio-1.json) | MinIO | 1,000, 8 | 28,260, 13,141 | 26,219, 9,174 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |
| [20261222T194038Z-a4ebf10f](providers/minio-2.json) | MinIO | 1,000, 8 | 28,260, 13,141 | 26,298, 9,963 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |
| [20261222T194501Z-42f56f40](providers/minio-chaos.json) | MinIO | 1,000, 8 | 21,080, 139,500 | 6,593, 86,641 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |
| [20261222T194501Z-f72af06f](providers/minio-four-nodes.json) | MinIO, four nodes | 200, 8 | 2,021, 540 | 2,029, 540 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |
| [20261222T194246Z-7100852f](providers/minio-versioned.json) | MinIO, versioned | 1,000, 8 | 28,260, 13,141 | 26,227, 9,261 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |

Suites ae3e39c, engine v0.1.3-11-gcb2d337. A is PUT and LIST, B is GET and HEAD. Used counts everything a run sent,
cleaning up and the verifier included. The chaos run is projected at most, the others exactly.
