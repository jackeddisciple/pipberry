# Benchmarks

Generated from the raw results in `bench/results/` by `make bench-report`. Do not edit by hand.

## B-00 The targets, over five minutes a run

What the design has to show, at default settings but for the topic: appends of 1 KiB, a takeover
each minute, and recovery of a log of a million commits. The other plans take shorter runs of more
points. The model knows no crashes: after each, agents read what was committed since the last
checkpoints again, about 9,000 records here.

2026-12-25, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.416 ms. 3 runs of 5m0s a point after 1m0s of warmup, the median and the range. A run is at most 1.3% off the median p50.

| what                                | committed | p50                 | p99                    | slowest                      | counted against model     | at most for                  |
| ----------------------------------- | --------- | ------------------- | ---------------------- | ---------------------------- | ------------------------- | ---------------------------- |
| 1,000 appends a second              | 100.00%   | 139 ms              | 262 ms                 | 393 ms (379 to 403)          | -0.0% (-0.1% to -0.0%)    | -                            |
| an agent of three dies every minute | 100.00%   | 154 ms (154 to 156) | 9568 ms (9044 to 9961) | 12,567 ms (12,014 to 12,601) | 154.8% (154.3% to 155.8%) | 10,928 ms (10,383 to 11,076) |
| recovery after 1,000,000 commits    | 100.00%   | 463 ms              | 496 ms (492 to 500)    | 517 ms (517 to 535)          | -                         | -                            |

## B-01 Append latency by flush interval and record size

An append waits for the flush that takes it along, then for the segment and the commit record
to be stored. The flush interval decides most of it.

![Append latency of 1 KiB records by flush interval](benchmarks/b01-1.svg)

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.377 ms. 3 runs of 1m0s a point after 10s of warmup, the median and the range. A run is at most 1.5% off the median p50.

| max_batch_delay | bytes | p50                    | p95                    | p99                    | p99.9                  | commits/s per group | counted against model  |
| --------------- | ----- | ---------------------- | ---------------------- | ---------------------- | ---------------------- | ------------------- | ---------------------- |
| 50ms            | 100   | 33.8 ms (33.3 to 33.8) | 56.3 ms (56.3 to 56.8) | 58.4 ms (58.4 to 58.9) | 113 ms (111 to 114)    | 18.5 (18.4 to 18.5) | -0.2% (-0.4% to -0.2%) |
| 50ms            | 1KiB  | 32.8 ms                | 55.8 ms                | 57.9 ms (57.3 to 57.9) | 147 ms (135 to 201)    | 18.4                | -0.5% (-0.5% to -0.4%) |
| 50ms            | 10KiB | 34.3 ms (33.8 to 34.3) | 56.8 ms                | 59.9 ms (59.4 to 60.4) | 195 ms (130 to 287)    | 18.4 (18.4 to 18.5) | -0.5% (-0.6% to -0.3%) |
| 250ms           | 100   | 143 ms (143 to 145)    | 258 ms (258 to 260)    | 270 ms                 | 332 ms (324 to 356)    | 3.92 (3.92 to 3.93) | -0.5% (-0.5% to -0.4%) |
| 250ms           | 1KiB  | 143 ms (141 to 143)    | 258 ms (256 to 258)    | 266 ms (266 to 270)    | 352 ms (344 to 356)    | 3.93 (3.92 to 3.93) | -0.4% (-0.5% to -0.3%) |
| 250ms           | 10KiB | 145 ms (145 to 147)    | 260 ms (260 to 262)    | 270 ms (270 to 274)    | 319 ms (315 to 324)    | 3.92 (3.92 to 3.93) | -0.7% (-0.7% to -0.3%) |
| 1s              | 100   | 532 ms                 | 983 ms                 | 1024 ms (1016 to 1024) | 1114 ms (1081 to 1114) | 1.00                | -0.3% (-0.3% to -0.1%) |
| 1s              | 1KiB  | 541 ms                 | 991 ms                 | 1032 ms (1024 to 1032) | 1098 ms                | 1.00                | -0.3%                  |
| 1s              | 10KiB | 573 ms                 | 1024 ms (1024 to 1032) | 1065 ms (1065 to 1081) | 1163 ms (1130 to 1196) | 1.00                | -0.3% (-0.3% to -0.1%) |

## B-01 Append latency with small batches in the commit record

A batch of up to `write.inline_threshold` travels in the commit record itself, so an append
waits for one PUT instead of two. The same thin load with and without. At one flush a second
a batch is close to the threshold, and one in ten goes past it into a segment after all. The
model goes by the average batch.

![Median append latency by where small batches go](benchmarks/b01-inline-1.svg)

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.391 ms. 3 runs of 1m0s a point after 10s of warmup, the median and the range. A run is at most 1.3% off the median p50.

| max_batch_delay | records go to | p50                    | p95                    | p99                    | p99.9                  | PUT per GiB                  | counted against model  |
| --------------- | ------------- | ---------------------- | ---------------------- | ---------------------- | ---------------------- | ---------------------------- | ---------------------- |
| 50ms            | a segment     | 44.5 ms                | 62.0 ms (62.0 to 62.5) | 66.6 ms (66.6 to 67.6) | 73.7 ms (73.7 to 78.8) | 601,869 (601,090 to 602,907) | 0.2% (0.0% to 0.3%)    |
| 50ms            | the commit    | 44.5 ms (44.5 to 45.1) | 62.0 ms                | 65.5 ms (65.5 to 66.6) | 72.7 ms (70.7 to 74.8) | 308,706 (308,669 to 309,121) | -0.5% (-0.5% to -0.3%) |
| 250ms           | a segment     | 154 ms (152 to 154)    | 270 ms (266 to 270)    | 274 ms                 | 279 ms (279 to 283)    | 159,317 (159,061 to 159,412) | -0.4% (-0.7% to -0.4%) |
| 250ms           | the commit    | 152 ms                 | 266 ms                 | 270 ms                 | 279 ms (274 to 340)    | 82,778 (82,715 to 82,822)    | -0.8% (-0.9% to -0.8%) |
| 1s              | a segment     | 541 ms                 | 999 ms                 | 1024 ms                | 1032 ms (1032 to 1040) | 44,836 (44,825 to 44,907)    | -0.4% (-0.6% to -0.4%) |
| 1s              | the commit    | 532 ms                 | 991 ms                 | 1024 ms                | 1032 ms                | 26,878 (26,716 to 26,891)    | 6.6% (6.3% to 7.3%)    |

## B-02 Throughput by agents and offered load

Load arrives at a fixed rate whether the log keeps up or not. One agent keeps up with all of it, and
what it takes at most is in a table of its own. Agents, load and MinIO share one laptop. MiB/s per
core counts the agents alone.

![MiB/s committed by agents and offered load](benchmarks/b02-1.svg)

2026-12-25, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.326 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 5.9% off the median p50.

| agents | offered load | MiB/s               | committed | p50                 | p99                 | MiB/s per core   | cores used             | memory of an agent      |
| ------ | ------------ | ------------------- | --------- | ------------------- | ------------------- | ---------------- | ---------------------- | ----------------------- |
| 1      | 50 MiB/s     | 50.6 (50.6 to 50.8) | 100.00%   | 207 ms              | 295 ms (291 to 295) | 168 (161 to 171) | 0.300 (0.297 to 0.314) | 97.4 MiB (95.7 to 107)  |
| 1      | 100 MiB/s    | 98.9 (98.9 to 99.0) | 100.00%   | 176 ms (176 to 184) | 283 ms (283 to 315) | 179 (178 to 186) | 0.554 (0.532 to 0.555) | 136 MiB (135 to 159)    |
| 1      | 200 MiB/s    | 201 (198 to 202)    | 100.00%   | 190 ms (186 to 197) | 360 ms (348 to 500) | 197 (191 to 199) | 1.03 (1.01 to 1.04)    | 323 MiB (292 to 369)    |
| 2      | 50 MiB/s     | 49.8                | 100.00%   | 203 ms (201 to 205) | 274 ms (274 to 283) | 144 (144 to 149) | 0.346 (0.334 to 0.347) | 74.2 MiB (74.2 to 75.8) |
| 2      | 100 MiB/s    | 101 (99.6 to 101)   | 100.00%   | 178 ms (178 to 186) | 283 ms (283 to 311) | 167 (166 to 172) | 0.603 (0.578 to 0.606) | 123 MiB (114 to 129)    |
| 2      | 200 MiB/s    | 200                 | 100.00%   | 174 ms (172 to 184) | 311 ms (303 to 352) | 177 (173 to 178) | 1.12 (1.12 to 1.16)    | 287 MiB (184 to 290)    |
| 4      | 50 MiB/s     | 50.3                | 100.00%   | 205 ms (205 to 207) | 287 ms (279 to 291) | 139 (138 to 139) | 0.363 (0.361 to 0.365) | 82.9 MiB (72.4 to 85.9) |
| 4      | 100 MiB/s    | 99.8                | 100.00%   | 178 ms (176 to 182) | 283 ms (279 to 303) | 158 (156 to 158) | 0.634 (0.630 to 0.639) | 103 MiB (92.9 to 109)   |
| 4      | 200 MiB/s    | 198                 | 100.00%   | 176 ms (174 to 180) | 303 ms (299 to 336) | 162 (161 to 163) | 1.22 (1.21 to 1.23)    | 302 MiB (271 to 341)    |
| 8      | 50 MiB/s     | 50.9                | 100.00%   | 199 ms (199 to 201) | 274 ms (274 to 291) | 130 (129 to 136) | 0.391 (0.375 to 0.394) | 66.9 MiB (66.6 to 67.9) |
| 8      | 100 MiB/s    | 98.6 (98.6 to 98.7) | 100.00%   | 178 ms              | 279 ms (279 to 283) | 150 (146 to 150) | 0.660 (0.657 to 0.675) | 106 MiB (99.6 to 113)   |
| 8      | 200 MiB/s    | 202 (202 to 203)    | 100.00%   | 176 ms (176 to 178) | 307 ms (303 to 311) | 151 (150 to 153) | 1.34 (1.33 to 1.35)    | 276 MiB (248 to 322)    |

## B-02 Throughput by size of an append

The same 16 MiB/s of 1 KiB records in appends of one record and of many. What costs an agent
is the request, not the byte.

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.413 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 9.9% off the median p50.

| records | MiB/s               | p50                 | p99                    | MiB/s per core      | cores used             |
| ------- | ------------------- | ------------------- | ---------------------- | ------------------- | ---------------------- |
| 1       | 15.9 (15.9 to 16.0) | 227 ms (205 to 227) | 1278 ms (1081 to 1294) | 5.97 (5.89 to 6.08) | 2.68 (2.62 to 2.71)    |
| 16      | 15.9                | 141 ms              | 266 ms (262 to 266)    | 63.9 (63.4 to 65.1) | 0.249 (0.245 to 0.251) |
| 256     | 15.7                | 215 ms              | 295 ms (291 to 295)    | 76.5 (76.3 to 78.6) | 0.205 (0.200 to 0.206) |
| 1024    | 16.3                | 283 ms              | 319 ms                 | 88.6 (85.1 to 90.5) | 0.184 (0.180 to 0.191) |

## B-02 Commits per group

A group commits one record after the other, so how long a PUT takes bounds its rate. More
groups commit more, until the store is busy.

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.323 ms. 3 runs of 1m0s a point after 10s of warmup, the median and the range. A run is at most 25.0% off the median p50.

| partitions | max_batch_delay | commits/s per group | p50                    | p99                    | counted against model     |
| ---------- | --------------- | ------------------- | ---------------------- | ---------------------- | ------------------------- |
| 1          | 1ms             | 424 (417 to 456)    | 5.95 ms (5.63 to 6.08) | 44.0 ms (32.3 to 45.1) | -36.3% (-37.5% to -31.5%) |
| 1          | 5ms             | 170                 | 7.55 ms (7.49 to 7.62) | 46.1 ms (43.5 to 49.2) | -6.7% (-6.7% to -6.4%)    |
| 1          | 20ms            | 47.5 (47.4 to 47.5) | 18.2 ms (18.2 to 18.4) | 96.3 ms (77.8 to 100)  | -2.7% (-2.8% to -2.7%)    |
| 8          | 1ms             | 116 (108 to 119)    | 19.5 ms (18.2 to 21.2) | 67.6 ms (64.0 to 67.6) | -42.1% (-46.1% to -40.6%) |
| 8          | 5ms             | 92.6 (88.5 to 98.1) | 17.4 ms (13.1 to 20.0) | 76.8 ms (59.4 to 87.0) | -16.6% (-20.3% to -11.7%) |
| 8          | 20ms            | 41.2 (40.6 to 41.4) | 18.9 ms (17.4 to 20.2) | 52.7 ms (31.5 to 154)  | -1.0% (-2.6% to -0.6%)    |

## B-02 The most that one agent and one group take

One agent under more and more load. Once 128 MiB of appends are without an answer no more are sent,
and those due then count as not committed: below 100% this is the most there is, with so much under
way. A group uploads one segment at a time, so a single PUT bounds it. It also holds no more than
64 MiB and refuses the rest, which the client sends again later. That is where the seconds come from.

2026-12-25, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.373 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 7.1% off the median p50.

| what                 | MiB/s            | committed                 | p50                    | p99                    | commits/s per group | MiB/s per core   | cores used             | memory of an agent      |
| -------------------- | ---------------- | ------------------------- | ---------------------- | ---------------------- | ------------------- | ---------------- | ---------------------- | ----------------------- |
| one group, 100 MiB/s | 100              | 100.00%                   | 52.2 ms (51.7 to 52.2) | 94.2 ms (93.2 to 99.3) | 24.7 (24.6 to 24.7) | 214 (212 to 217) | 0.470 (0.463 to 0.472) | 95.6 MiB (95.4 to 97.1) |
| one group, 200 MiB/s | 174 (172 to 175) | 87.34% (86.40% to 88.01%) | 401 ms (401 to 410)    | 5636 ms (5505 to 5702) | 5.53 (5.53 to 5.60) | 153 (147 to 156) | 1.14 (1.12 to 1.17)    | 415 MiB (415 to 432)    |
| one group, 300 MiB/s | 174 (160 to 176) | 57.75% (52.96% to 58.01%) | 360 ms (352 to 373)    | 6160 ms (5964 to 6685) | 5.53 (5.07 to 5.60) | 162 (158 to 164) | 1.09 (0.973 to 1.10)   | 404 MiB (400 to 454)    |
| 24 groups, 200 MiB/s | 198              | 100.00%                   | 178 ms (174 to 178)    | 311 ms (311 to 315)    | 3.56 (3.56 to 3.57) | 198 (196 to 199) | 1.00 (0.996 to 1.01)   | 260 MiB (249 to 265)    |
| 24 groups, 300 MiB/s | 296 (296 to 298) | 97.73% (97.57% to 99.31%) | 231 ms (215 to 244)    | 631 ms (557 to 655)    | 3.79 (3.76 to 3.79) | 182 (180 to 188) | 1.62 (1.59 to 1.65)    | 598 MiB (563 to 622)    |
| 24 groups, 400 MiB/s | 339 (335 to 342) | 85.00% (84.20% to 85.71%) | 336 ms (328 to 352)    | 565 ms (557 to 631)    | 3.93 (3.92 to 3.98) | 169 (168 to 170) | 2.00 (1.99 to 2.03)    | 764 MiB (712 to 780)    |

## B-03 Requests and cost per GiB

1,200 records of 100 bytes a second on 16 partitions, with a consumer on each that reads them as
they come: a thin load that flushes by the clock, and so pays by the flush. Requests are counted,
the prices are list prices without a free tier.

![PUTs per GiB by partitions in a group with a flush every 250 ms](benchmarks/b03-1.svg)

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.360 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 2.6% off the median p50.

| max_batch_delay | cg_size | segments      | PUT per GiB                        | GET per GiB                        | counted against model  | $ per GiB on aws-s3       | $ per GiB on cloudflare-r2 | p50                    |
| --------------- | ------- | ------------- | ---------------------------------- | ---------------------------------- | ---------------------- | ------------------------- | -------------------------- | ---------------------- |
| 50ms            | 1       | one per group | 4,523,334 (4,518,076 to 4,524,367) | 5,920,299 (5,917,859 to 5,925,262) | -0.4% (-0.4% to -0.3%) | $25.0                     | $22.5                      | 37.4 ms                |
| 50ms            | 1       | one per agent | 3,064,230 (3,059,080 to 3,070,408) | 7,093,411 (7,088,991 to 7,097,819) | 0.4% (0.3% to 0.4%)    | $18.2 ($18.1 to $18.2)    | $16.4 ($16.3 to $16.4)     | 42.0 ms                |
| 50ms            | 1       | none, inline  | 2,286,793 (2,285,820 to 2,287,085) | 3,677,157 (3,675,718 to 3,678,703) | -0.1% (-0.1% to -0.0%) | $12.9                     | $11.6                      | 35.3 ms                |
| 50ms            | 4       | one per group | 1,356,312 (1,352,948 to 1,356,324) | 3,665,369 (3,651,345 to 3,680,050) | -0.4% (-0.7% to -0.0%) | $8.26 ($8.23 to $8.26)    | $7.43 ($7.41 to $7.44)     | 32.8 ms (32.8 to 33.3) |
| 50ms            | 4       | one per agent | 905,452 (903,291 to 905,750)       | 3,841,325 (3,826,153 to 3,850,087) | 0.4% (0.0% to 0.6%)    | $6.07 ($6.06 to $6.07)    | $5.47 ($5.45 to $5.47)     | 39.9 ms                |
| 50ms            | 4       | none, inline  | 687,075 (686,998 to 687,382)       | 1,032,709 (1,025,406 to 1,035,567) | -0.2% (-0.6% to -0.0%) | $3.86                     | $3.47 ($3.47 to $3.48)     | 32.0 ms (31.7 to 32.3) |
| 50ms            | 16      | one per group | 353,643 (353,456 to 353,903)       | 2,961,965 (2,950,178 to 2,964,528) | -0.7% (-1.2% to -0.7%) | $2.96                     | $2.66 ($2.66 to $2.67)     | 35.3 ms (34.8 to 35.8) |
| 50ms            | 16      | one per agent | 369,176 (368,532 to 369,528)       | 3,072,909 (3,071,447 to 3,083,421) | -0.6% (-0.7% to -0.4%) | $3.08 ($3.08 to $3.09)    | $2.78 ($2.77 to $2.78)     | 40.4 ms                |
| 50ms            | 16      | none, inline  | 185,275 (184,542 to 185,956)       | 266,493 (266,172 to 267,281)       | -1.2% (-1.4% to -1.1%) | $1.04 ($1.04 to $1.05)    | $0.938 ($0.935 to $0.941)  | 34.8 ms (34.8 to 35.3) |
| 250ms           | 1       | one per group | 1,107,118 (1,106,123 to 1,107,648) | 2,530,676 (2,520,813 to 2,531,156) | -0.3% (-0.4% to -0.0%) | $6.56 ($6.55 to $6.56)    | $5.90                      | 139 ms                 |
| 250ms           | 1       | one per agent | 618,680 (618,292 to 619,239)       | 2,550,826 (2,550,433 to 2,552,944) | -0.5% (-0.5% to -0.4%) | $4.12                     | $3.71                      | 160 ms                 |
| 250ms           | 1       | none, inline  | 560,494 (560,374 to 560,968)       | 1,971,311 (1,968,786 to 1,984,641) | -0.6% (-0.6% to -0.1%) | $3.60                     | $3.24                      | 137 ms (137 to 139)    |
| 250ms           | 4       | one per group | 289,714 (289,520 to 290,087)       | 1,064,571 (1,062,258 to 1,065,284) | -0.6% (-0.6% to -0.5%) | $1.88                     | $1.70 ($1.69 to $1.70)     | 143 ms (141 to 145)    |
| 250ms           | 4       | one per agent | 183,430 (183,399 to 184,009)       | 1,059,292 (1,059,233 to 1,061,476) | -0.3% (-0.3% to -0.2%) | $1.35                     | $1.22 ($1.21 to $1.22)     | 160 ms (160 to 164)    |
| 250ms           | 4       | none, inline  | 148,189 (148,164 to 148,338)       | 499,080 (497,364 to 499,666)       | -0.9% (-1.1% to -0.9%) | $0.949 ($0.949 to $0.951) | $0.855 ($0.854 to $0.856)  | 145 ms (143 to 145)    |
| 250ms           | 16      | one per group | 75,275 (75,189 to 75,283)          | 672,219 (672,036 to 672,292)       | -1.2% (-1.2% to -1.1%) | $0.654                    | $0.589 ($0.588 to $0.589)  | 166 ms (164 to 166)    |
| 250ms           | 16      | one per agent | 76,511 (76,509 to 77,188)          | 693,330 (688,009 to 694,097)       | -0.2% (-0.2% to -0.1%) | $0.667 ($0.666 to $0.670) | $0.600 ($0.599 to $0.603)  | 168 ms                 |
| 250ms           | 16      | none, inline  | 40,244 (40,204 to 40,604)          | 122,507 (122,386 to 123,604)       | -1.7% (-2.0% to -1.7%) | $0.259 ($0.256 to $0.261) | $0.233 ($0.230 to $0.235)  | 158 ms (158 to 160)    |

## B-04 Appends while agents crash

Every so often the agent with the most groups is killed, and starts again two seconds later. Its
groups go without a commit until it is back and has recovered them.

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.293 ms. 3 runs of 1m0s a point after 5s of warmup, the median and the range. A run is at most 1.4% off the median p50.

| crash_every | committed | p50                 | p99                    | p99.9                  | slowest                | crashes | no commits for         | at most for            |
| ----------- | --------- | ------------------- | ---------------------- | ---------------------- | ---------------------- | ------- | ---------------------- | ---------------------- |
| 0s          | 100.00%   | 143 ms (143 to 145) | 260 ms (260 to 262)    | 270 ms (266 to 279)    | 324 ms (279 to 373)    | 0       | -                      | -                      |
| 30s         | 100.00%   | 147 ms              | 1475 ms (1458 to 1475) | 2884 ms (2851 to 2884) | 3834 ms (3347 to 3878) | 2.00    | 2130 ms (2097 to 2130) | 2318 ms (2312 to 2323) |
| 10s         | 100.00%   | 154 ms              | 2589 ms (2589 to 2621) | 3015 ms (2982 to 3015) | 3527 ms (3342 to 3812) | 6.00    | 2097 ms (2097 to 2130) | 2318 ms (2298 to 2326) |

## B-05 Fetch latency by what is cached

400 fetches a second, each for one block of 64 records of 1 KiB from a log of 64 MiB. They start
anywhere in it, or at the last append. In fresh mode an agent first looks for a newer commit.

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.283 ms. 3 runs of 1m0s a point after 10s of warmup, the median and the range. A run is at most 2.6% off the median p50.

| fetches              | p50                    | p95                    | p99                    | cache hits                | bytes read per byte asked for | GETs each | memory of an agent      |
| -------------------- | ---------------------- | ---------------------- | ---------------------- | ------------------------- | ----------------------------- | --------- | ----------------------- |
| nothing cached       | 2.75 ms (2.72 to 2.75) | 4.54 ms (4.54 to 4.61) | 6.46 ms (6.40 to 6.53) | 0.00%                     | 1.98                          | 1.10      | 70.3 MiB (67.6 to 73.2) |
| half of it cached    | 2.46 ms (2.40 to 2.53) | 5.18 ms (5.05 to 5.25) | 7.04 ms (6.59 to 7.10) | 54.32% (54.31% to 54.34%) | 0.905 (0.904 to 0.905)        | 0.561     | 137 MiB (136 to 138)    |
| all of it cached     | 2.46 ms (2.40 to 2.46) | 4.74 ms (4.61 to 4.74) | 6.91 ms (6.78 to 6.91) | 99.93%                    | 0.00150                       | 0.105     | 210 MiB (208 to 211)    |
| the end, cached mode | 2.69 ms (2.62 to 2.69) | 4.80 ms (4.67 to 4.86) | 6.91 ms (6.59 to 6.97) | 100.00%                   | 0                             | 0.105     | 71.6 MiB (69.5 to 76.6) |
| the end, fresh mode  | 2.72 ms (2.72 to 2.75) | 4.93 ms (4.80 to 4.93) | 7.29 ms (7.10 to 7.42) | 100.00%                   | 0                             | 1.09      | 70.8 MiB (68.0 to 74.3) |

## B-06 Recovery by checkpoint interval

From the start of the process to the first commit of an agent that owns a log of 20,000 commits,
killed right before the next checkpoint: it has as many records to read as there ever are.

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.284 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 1.2% off the median p50.

| every_generations | p50                    | slowest                | GETs each |
| ----------------- | ---------------------- | ---------------------- | --------- |
| 100               | 344 ms (344 to 348)    | 354 ms (351 to 364)    | 110       |
| 1000              | 467 ms (463 to 467)    | 484 ms (480 to 489)    | 1010      |
| 10000             | 1491 ms (1475 to 1491) | 1559 ms (1547 to 1621) | 10,010    |

## B-06 Recovery by length of the log

The same with a checkpoint every 1,000 commits, on logs of any length. Old records are pruned,
but for the last row: an agent starts at the newest checkpoint and does not look at them.

2026-12-25, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.320 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 1.7% off the median p50.

| commits           | p50                 | slowest             | GETs each |
| ----------------- | ------------------- | ------------------- | --------- |
| 1,000             | 467 ms (467 to 471) | 480 ms (477 to 495) | 1010      |
| 10,000            | 483 ms (475 to 483) | 497 ms (488 to 501) | 1010      |
| 100,000           | 463 ms (463 to 467) | 480 ms (476 to 481) | 1010      |
| 1,000,000         | 463 ms              | 549 ms (495 to 588) | 1010      |
| 100,000, all kept | 463 ms (459 to 467) | 493 ms (483 to 494) | 1008      |

## B-07 Takeover by lease timeout

The agent with the most groups is killed and stays away. Others take its groups over once it has
not been heard of for the lease timeout, and the first append that arrives after the crash and is
committed ends the gap, as a client sees it.

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.387 ms. 3 runs of 1m10s a point after 5s of warmup, the median and the range. A run is at most 1.3% off the median p50.

| lease timeout | committed | crashes | no commits for               | at most for                  | p99                          |
| ------------- | --------- | ------- | ---------------------------- | ---------------------------- | ---------------------------- |
| 5s            | 100.00%   | 2.00    | 4850 ms (4456 to 5833)       | 5682 ms (5017 to 6113)       | 5112 ms (4522 to 5702)       |
| 10s           | 100.00%   | 2.00    | 10,748 ms (10,093 to 11,077) | 11,149 ms (11,077 to 11,554) | 10,879 ms (10,355 to 11,010) |
| 20s           | 100.00%   | 2.00    | 20,447 ms (19,923 to 20,972) | 20,860 ms (20,494 to 21,650) | 20,447 ms (20,185 to 21,234) |

## B-08 Appends when the store's replies get lost

A proxy lets every request through to the store and drops a share of the replies, so the agent
cannot know what became of them. It sends the same bytes again, and reads the record back when
something is there already. A flush every 50 ms, so that the flush does not hide the delay.

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.293 ms. 3 runs of 1m0s a point after 10s of warmup, the median and the range. A run is at most 1.4% off the median p50.

| lose_replies | committed | commits without an answer | commits read back         | p50                    | p99                    | p99.9                  |
| ------------ | --------- | ------------------------- | ------------------------- | ---------------------- | ---------------------- | ---------------------- |
| 0            | 100.00%   | 0.00%                     | 0.00%                     | 37.9 ms (37.4 to 37.9) | 61.4 ms (60.9 to 61.4) | 70.7 ms (67.6 to 85.0) |
| 0.01         | 100.00%   | 1.07% (0.94% to 1.12%)    | 1.07% (0.94% to 1.12%)    | 38.4 ms                | 64.0 ms (63.5 to 64.5) | 81.9 ms (81.9 to 87.0) |
| 0.05         | 100.00%   | 5.10% (5.08% to 5.39%)    | 4.99% (4.72% to 5.11%)    | 39.4 ms (38.9 to 39.9) | 78.8 ms (78.8 to 79.9) | 115 ms (110 to 117)    |
| 0.2          | 100.00%   | 20.58% (20.15% to 20.98%) | 17.33% (17.18% to 17.74%) | 47.6 ms (47.1 to 48.1) | 180 ms (164 to 195)    | 410 ms (319 to 414)    |

## B-10 The same load on every provider

400 appends of 1 KiB a second on a group of four partitions. A group has one commit on its way at a
time. Where the store takes longer for one than a flush interval, a shorter interval gains nothing,
and there are fewer requests than the model expects.

2026-12-24, pipberry 0.1.7 on cloudflare-r2 (over the internet, from a home connection). Load on Apple M1, 8 cores, 8.00 GiB, round trip 156 ms. 3 runs of 5m0s a point after 1m0s of warmup, the median and the range. A run is at most 21.0% off the median p50.

| max_batch_delay | committed | p50                    | p95                    | p99                    | p99.9                  | counted against model     | $ per GiB on aws-s3          | $ per GiB on cloudflare-r2   |
| --------------- | --------- | ---------------------- | ---------------------- | ---------------------- | ---------------------- | ------------------------- | ---------------------------- | ---------------------------- |
| 250ms           | 100.00%   | 1802 ms (1688 to 1835) | 3015 ms (2884 to 3768) | 3703 ms (3441 to 4719) | 5505 ms (3867 to 5767) | -59.7% (-61.1% to -58.3%) | $0.0463 ($0.0449 to $0.0480) | $0.0417 ($0.0404 to $0.0432) |
| 500ms           | 100.00%   | 1950 ms (1868 to 2359) | 5374 ms (3015 to 5964) | 7143 ms (3473 to 8192) | 7864 ms (4096 to 9044) | -35.8% (-41.7% to -29.4%) | $0.0414 ($0.0367 to $0.0444) | $0.0372 ($0.0330 to $0.0400) |
| 1s              | 100.00%   | 1917 ms (1786 to 1982) | 3277 ms (2851 to 4129) | 4522 ms (3408 to 6226) | 5243 ms (4260 to 7602) | -5.5% (-8.1% to -3.3%)    | $0.0349 ($0.0340 to $0.0359) | $0.0314 ($0.0306 to $0.0323) |

2026-12-25, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.338 ms. 3 runs of 5m0s a point after 1m0s of warmup, the median and the range. A run is at most 1.5% off the median p50.

| max_batch_delay | committed | p50                 | p95                 | p99     | p99.9                  | counted against model  | $ per GiB on aws-s3          | $ per GiB on cloudflare-r2   |
| --------------- | --------- | ------------------- | ------------------- | ------- | ---------------------- | ---------------------- | ---------------------------- | ---------------------------- |
| 250ms           | 100.00%   | 150 ms              | 262 ms              | 274 ms  | 356 ms (336 to 365)    | -0.1% (-0.3% to -0.1%) | $0.115                       | $0.103                       |
| 500ms           | 100.00%   | 283 ms              | 508 ms              | 532 ms  | 606 ms (590 to 614)    | -0.2%                  | $0.0629 ($0.0628 to $0.0629) | $0.0566                      |
| 1s              | 100.00%   | 541 ms (541 to 549) | 991 ms (991 to 999) | 1032 ms | 1114 ms (1114 to 1130) | 0.1% (0.0% to 0.1%)    | $0.0370 ($0.0369 to $0.0370) | $0.0333 ($0.0332 to $0.0333) |

## B-13 The same load on Kafka

Appends of 1 KiB records to eight partitions, on three pipberry agents with MinIO behind them and
on three Kafka brokers with three copies of every partition and `acks=all`. A Kafka append is
acknowledged once at least two brokers have it in memory; they write it to disk later. Pipberry
runs at its defaults, so an append first waits for a flush every 250 ms, and is acknowledged once
the object store has the commit. MinIO here has one drive. Neither says what a cluster on real
machines does: all of it runs on one laptop.

What a month of it costs in three zones of AWS, with a day of retention and everything read once,
by [the model](../cost.md#next-to-kafka): $1,204 for pipberry and $348 for Kafka at the first load,
$1,428 and $1,936 at the second, $2,605 and $7,217 at the third.

![Median append latency under the same load](benchmarks/b13-1.svg)

![Slowest 1% of appends under the same load](benchmarks/b13-2.svg)

2026-12-24, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.285 ms. 3 runs of 1m0s a point after 10s of warmup, the median and the range. A run is at most 1.5% off the median p50.

| load                     | MiB/s                  | committed | p50                 | p99                 | p99.9               | slowest             |
| ------------------------ | ---------------------- | --------- | ------------------- | ------------------- | ------------------- | ------------------- |
| 1,000 appends/s of 1 KiB | 0.982 (0.982 to 0.983) | 100.00%   | 139 ms (137 to 139) | 262 ms (260 to 262) | 266 ms (266 to 270) | 291 ms (274 to 320) |
| 10 MiB/s, 64 KiB each    | 9.87                   | 100.00%   | 168 ms              | 279 ms              | 287 ms (283 to 356) | 292 ms (289 to 458) |
| 40 MiB/s, 256 KiB each   | 40.0                   | 100.00%   | 172 ms (172 to 174) | 283 ms              | 377 ms (291 to 442) | 482 ms (310 to 498) |

2026-12-25, Kafka 4.4.0 on 3 brokers (three copies, acks=all, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.584 ms. 3 runs of 1m0s a point after 10s of warmup, the median and the range. A run is at most 5.3% off the median p50.

| load                     | MiB/s | committed | p50                       | p99                    | p99.9                  | slowest                |
| ------------------------ | ----- | --------- | ------------------------- | ---------------------- | ---------------------- | ---------------------- |
| 1,000 appends/s of 1 KiB | 0.981 | 100.00%   | 0.903 ms (0.903 to 0.951) | 1.95 ms (1.95 to 2.21) | 4.22 ms (3.81 to 8.96) | 10.0 ms (9.63 to 16.4) |
| 10 MiB/s, 64 KiB each    | 9.88  | 100.00%   | 2.56 ms (2.53 to 2.59)    | 8.13 ms (7.68 to 8.45) | 13.3 ms (12.9 to 17.2) | 19.5 ms (16.4 to 20.6) |
| 40 MiB/s, 256 KiB each   | 40.0  | 100.00%   | 2.81 ms (2.78 to 2.88)    | 10.8 ms (10.5 to 12.9) | 23.6 ms (15.4 to 31.0) | 57.4 ms (29.1 to 58.3) |

## B-14 Cold reads of old data

Consumers read a log of 256 MiB from the start, 64 MiB of it for the smallest appends, each some
partitions of its own, with the cache of the agent off. One GET brings the appends of a partition
that were stored together, up to what the consumer asks for at a time. The others are for commit
records.

2026-12-25, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.297 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 25.4% off the median MiB/s.

| appends of | readers | MiB/s               | MiB/s per core      | GET per GiB                  | bytes read per byte asked for |
| ---------- | ------- | ------------------- | ------------------- | ---------------------------- | ----------------------------- |
| 1 KiB      | 1       | 33.9 (33.5 to 33.9) | 14.5 (14.3 to 14.6) | 134,320 (134,304 to 134,320) | 1.33                          |
| 1 KiB      | 4       | 51.9 (51.4 to 53.2) | 14.8 (14.4 to 16.0) | 133,856 (133,824 to 133,984) | 1.33                          |
| 1 KiB      | 16      | 58.7 (57.0 to 59.6) | 16.8 (16.2 to 16.9) | 133,696 (133,696 to 133,712) | 1.33                          |
| 64 KiB     | 1       | 97.7 (94.7 to 99.5) | 82.1 (78.0 to 84.0) | 3828 (3824 to 3828)          | 1.01                          |
| 64 KiB     | 4       | 266 (259 to 304)    | 82.3 (79.2 to 89.4) | 3560 (3520 to 3572)          | 1.01                          |
| 64 KiB     | 16      | 357 (355 to 378)    | 87.5 (84.9 to 90.0) | 3600 (3584 to 3624)          | 1.01                          |
| 1 MiB      | 1       | 96.3 (90.0 to 97.6) | 101 (97.6 to 105)   | 2056 (2044 to 2072)          | 1.01                          |
| 1 MiB      | 4       | 280 (260 to 305)    | 98.5 (89.6 to 104)  | 1792 (1728 to 1804)          | 1.01                          |
| 1 MiB      | 16      | 381 (284 to 384)    | 90.6 (74.8 to 90.9) | 1820 (1816 to 1924)          | 1.01                          |
| 4 MiB      | 1       | 91.0 (89.4 to 94.6) | 100 (95.1 to 100)   | 1164 (1156 to 1176)          | 1.01                          |
| 4 MiB      | 4       | 249 (227 to 276)    | 82.6 (76.5 to 92.3) | 904 (892 to 948)             | 1.01                          |
| 4 MiB      | 16      | 261 (260 to 292)    | 61.0 (57.1 to 64.8) | 1124 (1032 to 1132)          | 1.01                          |

## B-14 Cold reads on every provider

The same with 64 MiB in appends of 1 MiB and one look at the head a second, little enough for a store
that is far away and bills.

2026-12-24, pipberry 0.1.7 on cloudflare-r2 (over the internet, from a home connection). Load on Apple M1, 8 cores, 8.00 GiB, round trip 157 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 12.3% off the median MiB/s.

| readers | MiB/s               | GET per GiB         | bytes read per byte asked for |
| ------- | ------------------- | ------------------- | ----------------------------- |
| 1       | 1.71 (1.67 to 1.74) | 6688 (6624 to 6768) | 1.01                          |
| 4       | 4.05 (3.55 to 4.06) | 4080 (4064 to 4288) | 1.01                          |
| 16      | 3.95 (3.94 to 4.09) | 3936 (3888 to 3984) | 1.01                          |

2026-12-25, pipberry 0.1.7 on minio (pgsty/minio:RELEASE.2026-08-04T00-00-00Z, Linux VM on an Apple M1 laptop). Load on Apple Virtualization Generic Platform, 8 cores, 3.81 GiB, round trip 0.313 ms. 3 runs of 15s a point after 5s of warmup, the median and the range. A run is at most 15.3% off the median MiB/s.

| readers | MiB/s               | GET per GiB | bytes read per byte asked for |
| ------- | ------------------- | ----------- | ----------------------------- |
| 1       | 92.1 (85.9 to 96.1) | 1792        | 1.01                          |
| 4       | 303 (298 to 310)    | 1792        | 1.01                          |
| 16      | 341 (289 to 356)    | 1792        | 1.01                          |
