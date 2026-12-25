# What it costs

A log on object storage pays per request, so the bill follows from a few knobs.
`pipberry bench cost` works it out before anything runs, from the model below and the list prices in
[`profiles/`](../profiles). Benchmarks are held against the same model.

## The model

```
commits/s    busy groups / (flush interval + mean gap between the appends of a group),
             or more if write.max_batch_bytes fills up first
             shared: busy groups x the share of ticks in which a group got an append / flush interval
segments/s   as many (separate), none (inline)
             shared: agents x the share of ticks in which an agent got an append / flush interval
PUT/s        commits + segments + heartbeats + hints + checkpoints
LIST/s       one per agent every 5 s, billed like a PUT
GET/s        an idle owner's probe every 2 s
             + readers x (one look at the head every 100 ms + every commit record
                          + one for each partition in a commit, unless it is inline)
             + blocks no cache had + one per lost answer + the heartbeats of the other agents
storage      bytes/s x retention
```

A month is 30 days. One PUT a second costs $12.96 a month on S3 and one GET $1.04.

This is the most it can be. A group has one commit on its way at a time, so where the store takes
longer for one than a flush interval, there are fewer flushes and larger ones. On R2 over a home
connection a group got a commit through every 0.75 s. With a flush every 250 ms it sent
[60% fewer requests](evidence/benchmarks.md) than the model has for it, with one a second 6% fewer.

## Flushes and groups decide it

64 partitions with records in every flush, on S3 Standard in us-east-1:

```
$ pipberry bench cost --table --partitions 64 --layout shared --provider aws-s3
a month of commits and shared segments on aws-s3, 64 busy partitions of one agent

flush      64 groups  16 groups   4 groups    1 group
25ms         $33,696     $8,813     $2,592     $1,037
50ms         $16,848     $4,406     $1,296       $518
100ms         $8,424     $2,203       $648       $259
250ms         $3,370       $881       $259       $104
500ms         $1,685       $441       $130        $52
1s              $842       $220        $65        $26
```

A partition without records costs nothing, so this is the worst case. `--appends` says how many
arrive a second when that is too few to fill every flush.

- A reader that looks at the head ten times a second costs about $10 a month for each group. With
  `read.head_refresh: 1s` it is $1, and records take up to a second longer to get to consumers.
  All consumers of a group on one agent share what it reads.
- `write.inline_threshold` puts flushes of up to 64 KiB into the commit record
  ([ADR-016](adr/016-inline-commits.md)): half the PUTs of separate segments, for a third more bytes.
  Set it once every agent runs 0.1.7, and create the cluster with `gc.prune_chain` if retention is
  to free that data again.
- `write.shared_segments` has all groups of an agent flush together into one segment
  ([ADR-040](adr/040-groups-share-segments.md)). With 16 busy groups that is 17 PUTs a flush
  instead of 32. One group alone gains nothing, and groups with an append or two per flush commit
  up to 30% more often.
- An idle group costs its owner $0.52 a month in probes.
- 10 MiB/s kept for 7 days is about 6 TB, or $140 a month.

## Next to Kafka

`--kafka` adds what else a log needs, for pipberry on S3 and for Kafka with three copies. Both run on
the same machines in three zones of us-east-1, at the on-demand prices of December 2026: $0.0816 an
hour for an m7g.large, $0.08 a month for a GB on a gp3 disk, and $0.02 for a GB from one zone to
another.

```
$ pipberry bench cost --kafka --agents 3 --partitions 64 --cg-size 16 --layout shared --flush 250ms --rate 10MiB --retention 24h --readers 1
...
a month in 3 zones    m7g.large     storage     network    requests       total
pipberry on aws-s3      $176.26      $20.84     $362.39     $720.21      $1,280
Kafka                   $176.26     $310.62      $1,450       $0.00      $1,936
```

- Kafka keeps three copies on disks that are 70% full, and sends two of them to other zones. S3 has
  copies in three zones in its price.
- In both, two of three appends go to an owner or leader in another zone, and consumers read in their
  own. `--readers 1` is for the GETs of those: $323 of the $720.
- A request costs the same however little is in it. At 1 MiB/s Kafka is the cheaper one, $352 against
  $935, or $451 with flushes a second apart.

What an append has when it is acknowledged differs too: the [benchmarks](benchmarks.md#against-kafka)
say how.

## The bill while it runs

`/metrics` of an agent has the running bill for the Prometheus text format:

| Metric | Labels | |
|---|---|---|
| `pipberry_estimated_cost_usd_total` | `op`, `provider` | what the requests so far cost at the list prices of each provider, before any free tier |
| `pipberry_store_requests_total` | `op`, `outcome`, `prefix_class`, `billing_class` | what was sent, SDK retries included |
| `pipberry_store_bytes_total` | `op`, `prefix_class` | the size of the objects sent and received |
| `pipberry_budget_used_ratio` | `provider`, `billing_class`, `window` | how much of the caps of the run and the limit of the month is gone, if there are any |
| `pipberry_cache_hits_total`, `pipberry_cache_misses_total` | | blocks that fetches found in the [read cache](protocols/read.md#serving-a-fetch), and those that took a GET |
| `pipberry_cache_bytes`, `pipberry_cache_limit_bytes`, `pipberry_cache_evictions_total` | | the memory it takes and may take, and the blocks it let go of |

An agent on MinIO shows what it would cost elsewhere. `prefix_class` says what a request was for:
`commit`, `segment`, `checkpoint`, `hint`, `heartbeat`, `topic`, `offset` or `cluster`.

## R2 gives away a million writes

That is 0.39 writes or lists a second. One idle agent sends 0.7 with its heartbeats and listings,
so it is past the free tier before the first record. Agents that run all the time belong on MinIO.
