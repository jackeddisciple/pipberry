# What object stores really do

Generated from the raw results in `docs/evidence/providers/` by `make provider-evidence`. Do not edit by hand.
The number behind a result is how many trials it stands on, over all runs. "not tested" means
that: nothing is claimed.

| Capability | Cloudflare R2 | MinIO | MinIO, four nodes | MinIO, versioned | AWS S3 |
|---|---|---|---|---|---|
| C1 create-if-absent (PL-01, PL-02) | pass (2,400) | pass (2,400) | pass (240) | pass (1,200) | not tested |
| C1 below quorum (PL-01Q) | not tested | not tested | pass (10) | not tested | not tested |
| C2 read after create (PL-04, PL-05) | pass (2,400) | pass (2,400) | pass (240) | pass (1,200) | not tested |
| C4 list after create (PL-06) | pass (400) | pass (400) | not tested | pass (200) | not tested |
| C5 If-Match (PL-03) | pass (2,000) | pass (2,000) | not tested | pass (1,000) | not tested |
| C6 checksum enforced (PL-12) | pass (40) | pass (40) | not tested | pass (20) | not tested |
| Lost reply resolved (PL-07) | pass (400) | pass (400) | not tested | pass (200) | not tested |
| Late write harmless (PL-08) | pass (600) | pass (600) | not tested | pass (300) | not tested |
| Conditional multipart (PL-09) | pass (100) | pass (100) | not tested | pass (50) | not tested |
| Delete against create (PL-10) | pass (200) | pass (200) | not tested | pass (100) | not tested |
| Stable ETags (PL-13) | pass (100) | pass (100) | not tested | pass (50) | not tested |
| Whole log under chaos (PL-15) | pass (252) | pass (331) | not tested | pass (28) | not tested |

## Verdicts for authoritative mode

| Provider | Verdict | Why |
|---|---|---|
| AWS S3 | not tested | no results |
| Cloudflare R2 | supported | 3 runs agree |
| MinIO | supported | 3 runs agree |

## What else came out

| Store | Suite | What | Seen |
|---|---|---|---|
| Cloudflare R2 | PL-11 | threshold | none seen: 400 PUT/s asked for, 197 reached; none seen: 400 PUT/s asked for, 235 reached |
| Cloudflare R2 | PL-12 | wrong checksum | rejected: 400 BadDigest |
| Cloudflare R2 | PL-13 | multipart | a hash with the number of parts |
| Cloudflare R2 | PL-13 | same bytes again | same ETag |
| Cloudflare R2 | PL-13 | single part | MD5 of the body |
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
| Cloudflare R2 | hung up | 0 | 100 | 0 | 200 |
| Cloudflare R2 | left open | 0 | 100 | 200 | 0 |
| MinIO | hung up | 65 | 35 | 0 | 200 |
| MinIO | left open | 0 | 100 | 200 | 0 |
| MinIO, versioned | hung up | 25 | 25 | 0 | 100 |
| MinIO, versioned | left open | 0 | 50 | 100 | 0 |

## The log under chaos

Three agents behind a fault proxy, killed and restarted while writers and readers go on.

| Run | Minutes | Faults | Kills | Acknowledged | Lost or doubled | Longest wait for a write | Commits audited | Verifier errors |
|---|---|---|---|---|---|---|---|---|
| 20261223T065626Z-ecd1f4f5 | 1 | 24 | 11 | 270 | 0 | 46s | 32 | 0 |
| 20261223T073902Z-fbcff905 | 10 | 203 | 95 | 5,075 | 0 | 1m24.4s | 515 | 0 |
| 20261223T075010Z-6761b347 | 1 | 25 | 10 | 435 | 0 | 35s | 53 | 0 |
| 20261223T064957Z-5c285204 | 1 | 28 | 13 | 1,975 | 0 | 13s | 166 | 0 |
| 20261223T065203Z-2284847e | 1 | 29 | 13 | 2,155 | 0 | 11.3s | 195 | 0 |
| 20261223T065626Z-dca8298e | 10 | 274 | 128 | 21,035 | 0 | 18.2s | 1,796 | 0 |
| 20261223T065411Z-f73f4134 | 1 | 28 | 13 | 1,960 | 0 | 13.4s | 164 | 0 |

## Latency

Milliseconds as one client sees them, from where the lab ran. Small is 1 KiB, large 1 MiB.

| Store | Request | Samples | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|---|---|
| Cloudflare R2 | get large | 100 | 308.16 | 700.97 | 1002.07 | 1002.07 |
| Cloudflare R2 | get missing | 1,000 | 169.11 | 190.57 | 269.84 | 420.84 |
| Cloudflare R2 | get small | 1,000 | 219.82 | 320.53 | 511.97 | 539.00 |
| Cloudflare R2 | list | 1,000 | 259.20 | 403.22 | 641.14 | 712.33 |
| Cloudflare R2 | put if match | 1,000 | 461.36 | 590.73 | 857.62 | 1093.30 |
| Cloudflare R2 | put large | 100 | 559.98 | 740.51 | 981.88 | 981.88 |
| Cloudflare R2 | put small | 1,000 | 446.08 | 590.03 | 822.61 | 1075.08 |
| MinIO | get large | 100 | 5.30 | 5.94 | 6.49 | 6.49 |
| MinIO | get missing | 1,000 | 1.20 | 1.49 | 2.43 | 3.13 |
| MinIO | get small | 1,000 | 1.29 | 1.64 | 2.66 | 2.89 |
| MinIO | list | 1,000 | 3.45 | 4.18 | 6.35 | 9.89 |
| MinIO | put if match | 1,000 | 2.94 | 3.89 | 6.57 | 9.69 |
| MinIO | put large | 100 | 10.91 | 12.51 | 14.63 | 14.63 |
| MinIO | put small | 1,000 | 2.21 | 3.00 | 4.98 | 10.09 |
| MinIO, versioned | get large | 50 | 4.54 | 4.97 | 5.39 | 5.39 |
| MinIO, versioned | get missing | 500 | 1.00 | 1.22 | 1.95 | 2.08 |
| MinIO, versioned | get small | 500 | 1.10 | 1.39 | 1.91 | 2.35 |
| MinIO, versioned | list | 500 | 3.34 | 3.94 | 4.93 | 7.51 |
| MinIO, versioned | put if match | 500 | 2.11 | 2.98 | 4.35 | 5.07 |
| MinIO, versioned | put large | 50 | 11.11 | 13.43 | 17.32 | 17.32 |
| MinIO, versioned | put small | 500 | 1.88 | 2.80 | 4.10 | 5.84 |

## Runs

| Run | Store | Trials, writers | Projected A, B | Used A, B | Result | Note |
|---|---|---|---|---|---|---|
| [20261223T065626Z-ecd1f4f5](providers/cloudflare-r2-1.json) | Cloudflare R2 | 1,000, 8 | 25,860, 13,141 | 23,504, 6,917 | pass |  |
| [20261223T073902Z-fbcff905](providers/cloudflare-r2-chaos.json) | Cloudflare R2 | 1,000, 8 | 21,080, 139,500 | 3,614, 42,947 | pass |  |
| [20261223T075010Z-6761b347](providers/cloudflare-r2-2.json) | Cloudflare R2 | 1,000, 8 | 25,860, 13,141 | 23,642, 7,309 | pass |  |
| [20261223T064957Z-5c285204](providers/minio-1.json) | MinIO | 1,000, 8 | 28,260, 13,141 | 26,223, 9,263 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |
| [20261223T065203Z-2284847e](providers/minio-2.json) | MinIO | 1,000, 8 | 28,260, 13,141 | 26,316, 9,890 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |
| [20261223T065626Z-dca8298e](providers/minio-chaos.json) | MinIO | 1,000, 8 | 21,080, 139,500 | 6,647, 89,415 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |
| [20261223T065626Z-3ec9cd11](providers/minio-four-nodes.json) | MinIO, four nodes | 200, 8 | 2,021, 540 | 2,029, 540 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |
| [20261223T065411Z-f73f4134](providers/minio-versioned.json) | MinIO, versioned | 1,000, 8 | 28,260, 13,141 | 26,220, 9,122 | pass | pgsty/minio:RELEASE.2026-08-04T00-00-00Z |

Suites ed484cd, engine v0.1.4-1-g7329866. A is PUT and LIST, B is GET and HEAD. Used counts everything a run sent,
cleaning up and the verifier included. The chaos run is projected at most, the others exactly.
