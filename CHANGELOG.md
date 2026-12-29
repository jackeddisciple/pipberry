# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/). Everything before 1.0.0 is experimental.

## [0.2.0] - 2026-12-29

Pipberry can be used from TypeScript now, a failed run opens as a page to step through, and a cluster can
be shared with people who do not know each other. The new SDK gives the same results as the one for Go, a
lost reply included, and 29 shared test vectors hold both to that. A token can be held to its topics and to
so much a second or a day, and on that stands a playground that two commands start. The engine, the formats
and the protocols did not change, so nothing has to be migrated. Total spend: $0.

### Added

**A TypeScript SDK** ([guide](docs/sdk-typescript.md))
- `@pipberry/client` has producers, consumers, groups, topics and takeovers, for Node 22 and later, browsers,
  Bun, Deno and Workers. A batch without an answer goes out again with the same bytes under the same
  sequence, so it is written once. Every error has a `code`, and only `unknown_result` means that something
  may have been written.
- It finds its way between agents by itself, follows the owner of a partition, and never takes a token from
  `https` to `http` or from another machine to `localhost`.
- [The vectors](sdk/conformance) that hold the Go SDK hold this one as well, judged by the same Go code.
  `sdk/conformance/cmd/agents` runs those simulated agents as a program for SDKs in any language, and real
  ones that can be killed.
- `make client-use` packs the client and uses that very package in Node 22, 24 and 26, Bun, Deno, workerd and
  browsers: all vectors, and a producer and a group that lose their agent halfway. A release does that and
  then publishes the package with provenance (`.github/workflows/npm.yml`).
- Its API code is made from the same proto files as the one for Go, and CI fails if it is stale.

**A run to step through** ([how](docs/simulation.md#from-a-failure-to-its-cause))
- `pipberry sim inspect --html` writes one file with the timeline of a run, every entry, what led to it and
  what it led to, with filters and a search. It opens at the violation with all that led to it lit. It loads
  nothing from anywhere, and building Pipberry still takes no Node.
- Every line of a trace knows what it could not have happened without: the write behind an answer, the commit
  behind an epoch, the acknowledgement behind a violation. That comes from the trace alone, so old bundles
  have it too.
- `pipberry sim diff --without-plant` runs a bundle again without its planted bug, and `--html` puts the two
  runs side by side. [All 28 planted bugs](docs/evidence/bug-zoo.md) are on the site like that.
- [ADR-028](docs/adr/028-one-page-to-look-at-a-run.md) has the reasons.

**Tokens with limits** ([how](docs/operations/security.md#limits))
- `pipberry token new ada --allow produce,consume --topics 'ada.*' --open 16 --calls 20/s --write 1MiB/s,1GiB/day`
  makes a token for some topics and for so much. It sees no other topic, not even in a list.
- Whoever goes over a limit gets HTTP 429 with a `Retry-After`, which says that nothing was written. Both SDKs
  wait and send the same bytes again, or fail with `ErrOverLimit` and `over_limit` if that takes too long.
  Four new vectors hold them to it.
- A call that is over a limit already is refused before its body is read
  ([ADR-046](docs/adr/046-each-agent-counts-for-itself.md)).

**A playground** ([how](docs/playground.md))
- `docker compose -f deploy/playground/docker-compose.yml up -d --build` starts a Pipberry for strangers.
  Whoever asks gets a topic and a token until midnight UTC, when all of it begins anew. A tunnel lets others in.
- One visitor cannot use up what is another's. While three take all they can get on 64 connections each, a
  fourth is not refused once.
- It takes no store but a MinIO next to it, so it cannot run up a bill, and no code of Pipberry deletes what
  visitors wrote: the store does ([ADR-047](docs/adr/047-a-day-is-a-cluster.md)).
- `GET /status` says how many tokens are left, and [its page](https://jackeddisciple.github.io/pipberry/playground/)
  on the site shows that once one is open to everybody.

**From a web page** ([how](docs/api.md#from-a-browser))
- Agents answer pages of the origins in `server.allow_origins`, and none by default. `pipberry dev` lets in
  those of your own machine, and others with `--allow-origin`.

### Changed
- A page of `sim inspect --html` takes JavaScript now. Without it the page names the commands that print the
  same in a terminal.
- Go SDK: records that no agent had taken in when a producer was closed report `ErrClosed` and no longer
  `ErrUnknownResult`, as nothing about them is in doubt.
- `pipberry_refused_calls_total` has a reason more, `resource_exhausted`, and the log says once a minute which
  token is over which limit.

### Fixed
- Go SDK: after two commits in a row whose outcome nobody could say, a member of a group could be told that
  somebody else had committed first, about a commit of its own (since 0.1.2). Nothing was lost by that.

### Known limits
- No playground is open to everybody yet.
- Each agent counts for itself what a token has used up, and from zero after a restart.
- Agents up to 0.1.9 call a tokens file with limits no good and keep the lines they have. Upgrade all of them
  before you give a token limits.
- [The others](docs/limitations.md) are as they were. AWS S3 is still not tested.

## [0.1.9] - 2026-12-28

Pipberry can now be installed, looked at and checked by people who have never seen it. Releases are signed
archives, bottles for Homebrew and an image, all made from a tag by a workflow and never on a laptop. The
documentation has [a site](https://jackeddisciple.github.io/pipberry/), with a front page that shows how
the log works and leads from each result to what measured it. What is claimed has something behind it that
anybody can run: every guarantee leads to its tests, every planted bug has the smallest run that shows it,
and the commands of the README are run by CI in a fresh clone and on machines without Pipberry. The formats
and protocols are version 1.0 and did not change, so nothing has to be migrated. Total spend: $0.

### Added

**Install it** ([how](docs/install.md))
- Archives for macOS and Linux on amd64 and arm64 with both programs, a formula with bottles in
  `jackeddisciple/tap`, and an image on ghcr.io, a download of 17 MB, without a shell and with a user
  without rights.
- Checksums and images are signed with cosign, without a key that could leak: the signature says which
  workflow of which repository made them, for which tag. Each archive has an SBOM, and the same commit
  gives the same bytes on any machine.
- A tag is refused if it does not match the programs and this file, or if CI did not pass on its commit.
- The commands of the README run as they stand on four kinds of machines that never saw Pipberry, from an
  archive, a bottle and the image.

**Read it** ([the site](https://jackeddisciple.github.io/pipberry/))
- All of `docs` as a site, read from the files when it is built, with search, a Markdown twin of every page
  and an `llms.txt`. Each link is followed when it is built, down to the heading, and CI goes through it in
  Chrome with a pointer, a keyboard and a finger.
- [The notes of every release](https://jackeddisciple.github.io/pipberry/releases/) next to this changelog.
  They are files in `docs/releases`, and GitHub gets the same text from them.
- A front page: events on their way from some services through the bucket to others, an append, a takeover
  and a fenced writer to step through, two agents that reach the store 0.278 ms apart in a simulated run
  that anybody can repeat, the 28 planted bugs with what is left of each, what a month costs by flush
  interval and groups, and the known limits right there. Nothing moves until you point at it, and nothing at
  all if your system asks for less motion.
- [A demo](https://jackeddisciple.github.io/pipberry/#demo) in two minutes, recorded from
  `scripts/demo.sh`: a check goes missing from the garbage collector, and the bug is found, replayed, cut
  down, read, seen in the bucket and fixed.
- [Known limits](docs/limitations.md) on a page of their own, and
  [a post](docs/blog/two-of-a-million.md) on a bug that takes a million seeds to show itself twice.

**Check it**
- [Traceability](docs/evidence/traceability.md): from every guarantee to its invariants, scenarios, planted
  bugs, verifier checks and tests. It is made from the code, and `make check` fails if one has nothing
  behind it.
- [Campaigns](docs/evidence/campaigns.md): which faults a million seeds had, how often each struck, and the
  digest to run them again. `pipberry sim report` makes such a page from the reports of `sim campaign`.
- [The smallest counterexample](docs/evidence/bug-zoo.md) of every planted bug is kept, replayed by
  `make check` and drawn, next to [the six bugs](docs/evidence/found-bugs.md) that nobody planted.
- The [contract](docs/correctness.md), the [formats](docs/formats.md) and the protocols carry version 1.0
  ([ADR-045](docs/adr/045-version-one-of-the-specification.md)). A page cannot change under the version it
  had, and its numbers have to be those of the code.
- Numbers in the README, the limits and the post have to be in a page they link to, or `make check` fails.
- `make bench-quick` measures the first of the targets in half a minute.
- [CONTRIBUTING](CONTRIBUTING.md), a [security policy](SECURITY.md) and forms for bugs and for runs on other
  stores.

### Changed
- `pipberry produce` and `consume` wait three seconds for an agent on the same machine that is still
  starting. Pasted at once, a quarter of the quickstarts had failed.
- `pipberry sim inspect` opens a bundle that any other build has written, not only its own. Pages from
  `--html` are black on a screen now, whatever the system prefers, and still light on paper.
- `pipberry produce` says `1 record at offset 0` when it wrote one record.
- The nightly campaign covers every scenario, with one, four and sixteen partitions in a group, and not
  the swarm alone.

### Fixed
- A run that broke INV-11 or INV-12 had another trace hash in the next process, so its bundle did not
  replay as the same run (since 0.1.0). The words for what differed came from a library that changes them
  with the second it was started in.
- Six sentences of the contract and the protocols said what the code had done some releases ago. They were
  found by reading both next to each other.

### Known limits
- AWS S3 is still not tested, and no store has throttled Pipberry yet.
- Homebrew no longer builds for Intel Macs. The bottle for them works as long as Homebrew lets it, and the
  archive does not depend on that.
- [The others](docs/limitations.md) have a page now.

## [0.1.8] - 2026-12-27

You can now see what a cluster does, say who may do what in it, and read what 24 hours of trouble did to
one. Agents say where the time of every append goes, who owns which group and what went wrong, in
metrics, traces and logs, with a dashboard, tested alerts and a runbook for each. They speak TLS and know
tokens by name and scope, and the store itself holds each part of Pipberry to its role where it can. In a
soak on one laptop something broke 287 times under a steady load, from agents that were killed to a store
that was gone: 7,856,531 appends, all of them acknowledged, every record read back and checked, nothing
lost, doubled or changed, and 2.2% more memory in the last hour than in the second. Total spend: $0.
Cloudflare R2 got 5,312 requests, all of them free.

### Added

**See what it does** ([operations](docs/operations/README.md))
- [Metrics](docs/operations/metrics.md) for every stage of an append, how each commit ended, who has
  which group and how often that changed, how long fetches and store requests take, and what the
  collector deleted or left behind. `pipberry gc run --every 1h --listen :9091` keeps a collector up
  and serves its own.
- [Traces](docs/operations/traces.md) over OpenTelemetry (`telemetry.otlp_endpoint`): a span for each
  stage of an append, for a tenth of those that go well and for all that do not.
- [Logs](docs/operations/logs.md) in JSON. The attempt ID in a client's error leads to the commit and
  to each of its store requests. No level ever has keys, values or headers of records.
- Fourteen alerts, tested with promtool, and a [runbook](docs/operations/runbooks.md) for each kind.
  A Grafana dashboard answers four questions: is every group owned and committing, how fast are
  appends, what do they cost, and was anything ambiguous or fenced. `make observe-up` starts
  Prometheus, Grafana and Jaeger with all of it in Docker.

**Say who may do what** ([security](docs/operations/security.md))
- TLS for the API, the metrics and between agents, with client certificates if you like. Renewed
  files are picked up without a restart.
- Tokens have a name and scopes: `produce`, `consume`, `admin`, `metrics`. `pipberry token new` makes
  one, `server.tokens_file` keeps only hashes, and deleting a line takes it back at once.
- Roles in the bucket. An agent cannot delete, a collector and a verifier cannot write. `pipberry
  storage policy` prints the policies for MinIO and AWS, `storage credentials` signs temporary ones
  for R2 on the spot, and `storage rights` tries what the credentials at hand are good for. Each
  profile says what its store enforces and what only our own code does
  ([ADR-043](docs/adr/043-stores-hold-roles-where-they-can.md)). MinIO and R2 were tried, AWS was not.

**Know that it holds**
- `make soak` runs a cluster for a day while something goes wrong every five minutes, checks every
  single record and audits the bucket in the end ([how](docs/benchmarks.md#a-soak),
  [result](docs/evidence/b15-soak.md)). The integration tests run one of a minute, and one on a store
  with stale reads that has to fail.
- The API in all its protocols and the tokens file are fuzzed along with every decoder, 24 targets,
  half an hour a night on each of four machines. CI fails on known vulnerabilities.

### Changed
- Agents log JSON. `telemetry.log_format: text` brings the old lines back.
- The policy files moved from `deploy/policies/` to `deploy/policies/minio/`, next to new ones for
  AWS. They now keep listings to the prefix too.
- A bare token in `server.tokens_file` still works and is good for everything. `pipberry token new`
  makes better ones.
- The index an agent keeps of a log takes 128 bytes of memory for each batch a producer sent, down
  from 213 to 314.
- An agent loads a log in half the time before it serves reads from it, and allocates less than a third
  of the memory, as reading a checkpoint no longer builds a tree of its JSON. Writing one takes a
  quarter of the time.
- Answers under a kilobyte are not compressed anymore, which made most of them larger.
- Go 1.27.5 is the oldest that builds it, as 1.27.4 has two known holes in `net/http`.

### Fixed
- With the standard `AWS_CA_BUNDLE` set, neither agents nor the verifier started.
- Temporary credentials that were renewed under the same access key ID, as those of R2 are, were used
  with the old secret and refused until midnight UTC. Now they are also renewed five minutes early, and
  no group halts because they ran out: it goes on as soon as there are new ones.
- MinIO lists some objects twice in a row while others are written. The verifier could take that for
  missing records and topic revisions, and pruning could keep a checkpoint less than it should.
- An agent kept the index of every log it ever served or read in memory until it was restarted. It now
  forgets those that another agent serves once nobody has read them there for five minutes.
- The read cache outgrew its limit after some hours of use: the map that finds its blocks took more
  memory with every one that came and went, until 64 MiB were 85. Every block takes the same now.
- Two collectors at work on the same log could raise a false `corrupt_chain` if one of them had a
  smaller `--parallel`: it took what the other had not deleted yet for the remains of a damaged log.
- A call whose caller ran out of time or hung up was answered with a 500 and logged as `unknown`, as if
  the agent had failed. It says `deadline_exceeded` or `canceled` now. `DescribeCluster` on an agent
  that shuts down says `unavailable`, like every other call, and no longer a 500 either.
- A client never found an agent that came back at another address under its old ID. It asks for the
  addresses every 30 s now.
- An alert in the log could carry the records of an inline commit (since 0.1.7).
- Requests for credentials counted as store requests, on the bill as well.

### Known limits
- Scopes are for a whole cluster, not for single topics.
- On MinIO and R2 nothing but our own code keeps an agent from overwriting a record. The verifier
  finds it if one was.
- The offsets a consumer group commits are a chain that nothing prunes yet: 130,166 small objects after a
  day in the soak.
- An agent's memory follows the batches that are kept in the logs it serves or that are read from it
  ([how much it needs](docs/operations/README.md#how-much-memory-an-agent-needs)).
- The soak ran on one laptop, with MinIO on a single disk.

## [0.1.7] - 2026-12-25

What it costs is now something you can look up, bound and measure. A cost model prices a workload
before it runs, a ledger keeps paid stores inside their free tier, and a benchmark harness counts
every request against the model. Three new knobs cut the bill: many partitions in one commit group,
small batches inside the commit, and one segment for all groups of an agent. On one laptop, with the
load and MinIO on it too, a 1 KiB append takes 139 ms at the defaults and 33 ms with a flush every
50 ms, one agent takes up to 339 MiB/s with two cores, and none of 1,134,624 appends failed through
57 crashes. On Cloudflare R2, over a home connection, the median is 1.8 s, and all 1,078,458 appends
were committed. The benchmarks also found an old bug that made a busy agent run out of memory. Total
spend: $0. R2 got 29,526 requests, all of them free.

### Added

**Fewer requests**
- Commit groups above one partition. `pipberry topic create --cg-size 16` has sixteen partitions share
  a chain, an owner and one commit per flush, and keeps their offsets apart
  ([ADR-006](docs/adr/006-commit-groups.md)).
- `write.inline_threshold` puts flushes of up to 64 KiB into the commit record itself: one PUT and one
  round trip instead of two ([ADR-016](docs/adr/016-inline-commits.md)). Off by default. **Set it once
  every agent runs 0.1.7**, older ones cannot read such records (commit format 2, checkpoint format 3).
- `write.shared_segments` has all groups of an agent flush together into one segment: n + 1 PUTs for n
  groups, not 2n ([ADR-040](docs/adr/040-groups-share-segments.md)). Off by default, no format change.

**Cost and budget** ([cost](docs/cost.md))
- `pipberry bench cost` works out what a workload sends and what a month of it costs on S3 and R2,
  consumers included. `--table` compares flush intervals with group sizes, `--kafka` adds machines,
  disks and network next to what Kafka needs for the same data.
- `pipberry budget show|set|reset`: a ledger for the month that is written before paid requests go out.
  No run starts on a paid store without room for it, and one that runs out settles its commits before
  it stops ([ADR-027](docs/adr/027-zero-cost-plan.md)).
- `/metrics` on every agent: requests by what they were for and how they are billed, what the bill
  would be at each provider so far, the budget, the read cache with its hit ratio, CPU and memory.

**Benchmarks** ([how](docs/benchmarks.md), [results](docs/evidence/benchmarks.md))
- `pipberry bench run` starts agents of its own, puts them under open loop load from a plan in
  `bench/plans` and writes raw results. Appends with consumers behind them, fetches, cold reads and
  recoveries, with agents that crash and stores that lose replies if the plan says so.
  `pipberry bench report` makes tables and charts of them, and says how far runs are apart.
- `make bench-kafka` puts the same load on three Kafka brokers in Docker.
- The first results from Cloudflare R2: append latency at three flush intervals, and cold reads.

**Simulator and verifier**
- `--cg-size`: CI runs every scenario with 1, 4 and 16 partitions a group.
- 28 planted bugs, two of them in the new commits. The verifier knows both new formats and names 71
  kinds of damage.
- `sim minimize` starts over another way when it gets stuck with more than a tenth of the run left.

### Changed
- **Agents flush every 250 ms by default, not every 50.** A fifth of the requests, for about 110 ms
  more on a median append. `write.max_batch_delay: 50ms` brings the old one back
  ([ADR-041](docs/adr/041-a-flush-every-250-ms.md)). `pipberry dev` keeps flushing every 5 ms.
- **Consumers pay a GET per flush, not one per append.** What a flush stored of a partition lies side
  by side in the segment and now comes with one ranged GET ([how](docs/protocols/read.md#serving-a-fetch)).
  Behind 1,000 appends of 1 KiB a second that is a fifteenth of the GETs, and old data in such small
  appends is read four times as fast.
- A crash is noticed within two seconds of the lease timeout. It took up to 18 s at the default of
  10 ([ADR-035](docs/adr/035-heartbeats-suggest-the-chain-decides.md)).
- The budget only bounds stores that can bill (`budget.enabled: auto`), local ones run without caps. A
  store with no free tier, such as AWS S3, needs `budget.max_spend_usd` above 0 besides
  `--allow-spend`, and one that no profile has prices for is refused.
- `read.cache` is for the whole agent, not for each group, counts the memory that blocks take, and 0
  turns it off.
- Commit records decode up to three times faster, and a request to R2 or MinIO takes an agent about
  half the CPU: for the region `auto` the AWS SDK compiled a list of regular expressions every time.
- The Go SDK keeps its connections. A client with more than 64 requests under way opened new ones for
  every flush.
- MinIO from `make minio-up` lets go of deleted data within seconds once it has been up for five
  minutes. It kept everything for five, which at full speed is 60 GB.

### Fixed
- **An agent kept everything it wrote for a minute.** Each batch stayed in memory until its commit
  deadline, long after the commit. At 100 MiB/s that is gigabytes, now it is about 140 MiB.
- **Checkpoints grew with the number of appends.** They came every 1,000 commits or five minutes, so
  400 small appends a second made one of 34 MB, which a slow line never got through. Now 16,384
  appends are enough for one, which keeps it below 5 MB and also bounds what a recovery has to replay.
- After a refused listing, a pruned log was taken for a corrupt one, and the group halted on that
  agent. The nightly run of 0.1.6 found this one.
- Pruning took another run that got ahead of it for damage.
- A checkpoint that was pruned before a slow read-back raised a false alarm about the store.
- A read-back that came back damaged raised one about the checkpoint, and the next ones no longer
  covered what it would have.
- `sim campaign` printed a rerun command without `--file` and `--latency` when only the verifier had
  found something.
- `pipberry provider` told Toxiproxy to use a port that the system could give to another program first.
- `sim campaign --verify` reported a pruned log as wrong when the delete of an old record got lost. The
  next collection removes such a record, and nobody reads it. One in a million swarm seeds showed it.

### Known limits
- All benchmarks ran on one laptop, Kafka's too. They compare settings and say little about a cluster.
  Only the targets and the providers got five minutes a run, the rest 15 to 70 seconds.
- R2 was measured over a home connection, not from a machine next to it. AWS S3 is still "not tested".
- An agent that starts opens all groups it is asked for at once. Each whose newest checkpoint is full
  takes about 30 MiB for a moment: with 12 of them an agent peaked at 373 MiB.
- An agent that reads a group, for a consumer or to apply retention, keeps 328 bytes in memory for
  every append that is not trimmed yet.
- The groups of a new topic all start on the agent that created it and spread out after half a minute.

## [0.1.6] - 2026-12-24

Old data goes away now. Owners trim what a topic's retention lets go of, `pipberry gc run` deletes
the segments nobody can read or ever name again, and a cluster can opt into pruning old commit
records too. A reader no longer replays a log from its first record. Simulation and a server test
under load found nine bugs in the new code, all fixed before this release. Total spend: $0. Only the
in-memory store and MinIO were touched.

### Added

**Retention**
- The owner of a group trims its partitions by `retention_ms` and `retention_bytes` every
  `retention.check_interval` (5 minutes), whole commits only, by the topic's newest revision
  ([ADR-038](docs/adr/038-owners-enforce-retention.md)).
- Go SDK: a consumer chooses to skip or to fail when retention gets ahead of it, and `Skipped`
  counts what it missed. Three new conformance vectors.

**Garbage collection**
- `pipberry gc run` collects orphans and trimmed segments. A segment goes only when it is a day old,
  holds nothing live and every slot its header names is taken
  ([ADR-010](docs/adr/010-slot-filled-garbage-collection.md)). `--dry-run` says what would go and
  why, on a snapshot too. Runs may overlap and may die at any point.
- Keys of its own, `PIPBERRY_GC_ACCESS_KEY` and `PIPBERRY_GC_SECRET_KEY`: the collector cannot write
  and agents cannot delete. Policies for both, tested on MinIO, are in `deploy/policies`.
- Multipart uploads nobody finished are aborted after a day.
- `make gc-bench` measures it on MinIO ([results](docs/evidence/b16-gc.md)).

**Pruned chains** ([ADR-039](docs/adr/039-pruned-chains-keep-milestones.md)), off by default
- With `gc.prune_chain: true` when the cluster is created, the collector also deletes commit records
  and checkpoints far enough below the newest ones. Genesis, every change of owner and every 256th
  record stay, so an agent that slept through it finds out, without any clock.
- It replays the log and compares it with every checkpoint on the way before it deletes a thing.
- `pipberry-verify` knows what a pruned chain has to keep, and names ten new kinds of damage, 65
  in all.

**Simulator**
- SC-15 prunes logs close behind their checkpoints while owners freeze and takeovers land late.
  Three planted bugs go with it, 26 in all, each caught within a median of 14 seeds.
- Simulations run the collector and the pruner that ship. INV-02 holds trims against the policy,
  what stays as well as what goes, INV-08 pruned records against the rules, and INV-11 every
  recovery against the log as it was when it began.

### Changed
- **Check `retention_ms` and `retention_bytes` of your topics before you upgrade.** Until now they were
  stored and nothing acted on them. Now records past them are trimmed within minutes and cannot be
  read any more. A topic without limits keeps everything.
- Readers start from checkpoints. A new one costs a LIST, a GET per checkpoint back to the log start
  and a few records, not a GET per commit ever made
  ([ADR-037](docs/adr/037-manifests-stand-in-for-the-log.md)).
- Checkpoint manifests say when each commit was made, which makes them format 2. Agents read both
  formats. An older agent skips a newer checkpoint and falls back to an older one or to genesis.
- A read whose segment is collected under it answers `OFFSET_OUT_OF_RANGE` if the offset was trimmed,
  instead of raising an alert about a store that lost data.
- CI runs the race tests in three shards.

## [0.1.5] - 2026-12-23

Cloudflare R2 is `supported`. Two full runs of the lab agree, and ten minutes of chaos lost
nothing. The lab sent 73,175 class A and 63,530 class B requests, inside the monthly free tier.
Three rare bugs are fixed, in the Go SDK, the heartbeats and the writer, and the 100,000 nightly
seeds that had five failures pass.

### Added
- Raw results of three R2 runs: 2,000 create races with one winner each, 400 creates over an
  existing key all refused, 2,400 reads after a create and none stale, 400 lost replies resolved.
  5,780 records were acknowledged through 252 faults and 116 kills, none lost, no verifier errors.
- `--latency cloudflare-r2` for `sim run` and `sim campaign`, measured by the lab. 14,000 seeds are
  clean at that speed, 1,400 of their buckets audited.

### Fixed
- PL-08 held late writes for 2 s, too short to decide their keys on a store half a second away, so
  the first R2 run was inconclusive. It now holds them for as long as the link needs.
- PL-11 took the way of the last answer for a store that falls behind and stopped at 50 PUT/s. It
  now goes by the pace of the answers. The suites changed, so MinIO was run again: same verdict.
- Go SDK: a connection that broke while a request was being written looked like a canceled call,
  and fetches, offset commits and admin calls gave up instead of asking the next agent. Producers
  were not affected.
- A group could be left without an owner until its first request: an old heartbeat that landed late
  erased the last one, which named the group its agent gave up. Heartbeats are now written with
  `If-Match`, and an agent that is refused reads back what is there. Stores without `If-Match`
  still get them unconditionally. SC-14 seed 8000125 is in the corpus.
- A writer whose slot was taken could halt as if the store had broken read after write, when the
  answers to its uploads were lost and its segment was collected twice. No data was at risk. It
  now uploads again. SC-14 seed 2026122367364 is in the corpus.
- Simulator: a group member with two requests in flight to a dead agent changed agent twice and
  could end up where it was, which failed four nightly seeds. INV-15 no longer excuses a group
  whose last heartbeat was replaced.

### Changed
- A suite may send more than projected only by the retries it recorded, and all suites of a run
  together not at all. Until now published results allowed no retries, and the report excused any
  excess once there was one. PL-08 needed 10 and 4 more reads on R2, out of 600.

### Known limits
- R2 was run before the heartbeat and writer fixes went in, and not again since. MinIO was.
- Recovery is slow on R2. In ten minutes of chaos one write waited 84 s, against 18 s on MinIO.
- R2 did not throttle. It answered 200 PUT/s on one prefix and no more than 235 when asked for 400,
  from one laptop far away, so this is not its limit.
- AWS S3 is still "not tested".

## [0.1.4] - 2026-12-23

A lab for object stores. `pipberry provider test` runs sixteen suites on a bucket, from races between
writers to the whole log under chaos, and support is now decided by committed results. MinIO is
the first store with a verdict: supported, on a plain bucket, a versioned one and four nodes that
lose their quorum. Cloudflare R2 and AWS S3 are ready to run and still "not tested". The simulator
can be as fast as a measured store. Total spend: $0. Only the in-memory store and MinIO were
touched.

### Added

**Provider lab (`internal/providerlab`)**
- PL-01 to PL-15 and PL-01Q: create and `If-Match` races, reads and lists right after a create,
  lost and late replies, multipart completion, deletes against creates, throttling, checksums,
  ETags, latency, and creates while replicas are gone.
- PL-15 runs three agents with producers and consumers while agents are cut off and replies go
  missing. Every acknowledged record must still be there, once and at its offset, and the
  independent verifier audits the bucket in depth.
- Lost and late replies come from Toxiproxy, run as a program between client and store. It is not
  a dependency of the module.
- A suite that was interrupted or got too few answers is inconclusive, never a pass.
- Every broken profile of the in-memory store fails the suites it should, on every push.

**Spending**
- A run prints its requests by class before it sends any, and counted requests stay within that.
- A store that is not local needs `--allow-spend <usd>`. The hard request caps are set so that the
  worst case fits the amount, after the free tier in the provider's profile.
- One request budget shared by every client of a run, the verifier included.

**CLI**
- `provider suites`, `provider test` and `provider report`, which turns raw results into the
  [matrix](docs/evidence/providers.md), the profiles and the simulator's latency.
- `sim run` and `sim campaign` take `--latency minio`, or a calibration file. The numbers become
  part of the scenario, so a bundle replays after the provider was measured again.

**Tests and evidence**
- `make lab` runs every suite on MinIO, also in CI. `make quorum-up` starts four nodes that can
  lose their quorum.
- Raw results of five MinIO runs in `docs/evidence/providers/`, ten minutes of chaos among them. A
  test fails if the matrix, a profile or a calibration says anything else.
- `make sim-real` runs SC-01 and SC-09 on the simulator and on MinIO. Median and p99 waits, commits
  and requests [agree within 1.3 times](docs/evidence/sim-real.md).
- `make sim-calibrated`, 2,000 seeds on a store as fast as MinIO, on every push.
- [Provider lab page](docs/provider-lab.md), and ADR-015 (profiles backed by the lab) is accepted.

### Changed
- `profiles/minio.yaml` says `supported` where it said `not_tested`.
- Profiles may carry dated prices, and the R2 and AWS ones do. The AWS price table could not be
  read and has to be confirmed before a paid run.
- `supported` takes two runs that agree. A single one is `experimental`.

### Known limits
- R2 and AWS S3 were not run, for want of credentials. Their profiles hold documentation only.
- PL-15 cuts agents off inside one process. Real `kill -9` is covered by `make acceptance`.
- The lab showed what a restart costs: readers of a restarted agent go through their groups' whole
  chains again, however long these are. Writers start from a checkpoint, readers do not yet.
- MinIO ran on one laptop. Its latency says nothing about a store across a network, and no
  throttling was seen, so the simulator's rates are still made up.
- An old gap, not closed here: if an older heartbeat of an agent lands late over the last one before
  it stops, a group it gave up may have no owner until the first request for it. No data is at risk.
  `pipberry sim run --scenario SC-14 --seed 8000125` shows it, in 0.1.3 as well.

## [0.1.3] - 2026-12-22

A second opinion. `pipberry-verify` audits a bucket from storage alone. It is a module of its own,
written from the format document, and shares no line with the engine, so a mistake in the engine's
own formats can no longer hide itself. Damage of 55 kinds is each reported by its own code, and a
thousand simulated histories without damage by none. Every end-to-end test, in memory and on
MinIO, now ends with an audit, and so does a share of every simulation campaign. Total spend: $0.
Only the in-memory store and MinIO were touched.

### Added

**Verifier (`verifier/`)**
- Its own reader for everything in a bucket: canonical JSON, keys, commit records, checkpoints,
  topics, offset chains, hints, heartbeats and segments down to the record. Six fuzz targets. The
  AWS SDK is its only dependency, and a test fails if it ever imports the engine.
- Twenty-two checks with stable codes, V-01 to V-22: chain links, epochs, seals, offsets, trims,
  producer sequences, checkpoints against replay, consumer offsets, segment hashes, framing and
  intents, missing and leftover objects. `pipberry-verify checks` lists them.
- One broken object is one finding. Replay goes on from the best state known, and a code is listed
  at most 20 times per group and counted in full.
- Quick, standard and deep audits, and `--deep-sample 1%` for a share of the segments that is the
  same on every run.
- Targets: a snapshot directory, a `.tar` or `.tar.gz`, a tar on standard input, or any S3
  endpoint. The S3 client refuses to send anything but a GET.
- Agents may write during an audit. What a write in between could explain is read again first.
- `--state` keeps what was checked in a local file: the next audit reads only new records, a
  stopped one goes on where it was, and a chain that got shorter or changed since is reported.
- Every request is counted by class, retries included, and priced. A paid endpoint needs
  `--allow-spend`, and `--max-class-a` and `--max-class-b` end an audit before it goes past them.
- Reports for people and as JSON. Exit status 0 clean, 1 errors, 2 warnings with `--strict`,
  3 could not finish.

**CLI**
- `pipberry verify <target>` runs it, and `--config pipberry.yaml` audits the bucket an agent uses.
  The quickstart ends with one.
- `sim campaign --verify n` audits the bucket of every n-th seed of each scenario. What only the
  verifier finds comes with the commands that show it again.

**Tests and evidence**
- A corruption corpus: 55 kinds of damage applied to simulated buckets, 2,456 in all. Each must be
  reported with the codes it should and no others. `make verify-fixtures` runs it in CI, and
  `make detection-matrix` writes the [detection matrix](docs/evidence/detection-matrix.md).
- 1,000 of the 2,000 histories of `make sim-smoke` are audited on every push, a tenth of the
  larger campaign, and one in 20 every night.
- The end-to-end suites, the server and SDK tests on MinIO and the CLI scripts audit what they
  leave behind. Objects damaged or deleted on MinIO are found, named, and fine again once put back.
- `make verify-bench` measures audits on MinIO by mode and reads in flight
  ([B-11](docs/evidence/b11-verifier.md)): a million records take about 6 minutes in standard
  mode with 64 reads in flight, for $0.41 at S3 list prices.
- [Verifier page](docs/verifier.md) and ADR-011 (an independent verifier).

### Changed
- `sim run --dump` writes a whole bucket, with `cluster.json` and the topics a scenario starts with.
- `make fuzz` covers both modules, and `make sim-smoke`, `sim-campaign` and `sim-nightly` build the
  verifier too.

### Fixed
Nothing in the engine: no audit of an undamaged history found a fault in it. In the verifier,
before it shipped:
- A gzip archive cut in its last bytes passed as whole.
- A segment that vanished between being listed and being read was skipped without a word.
- A request budget given for a local endpoint was ignored.

## [0.1.2] - 2026-12-22

The cluster looks after itself. Agents watch each other's heartbeats in the bucket, take over
from the dead, share out the groups and hand them over when they stop. Consumer groups have
durable offsets in the API, the SDK and the CLI. One stuck group no longer slows the others. And
the bug zoo is complete: twelve classic protocol mistakes, planted on purpose, are each caught
within a median of 13 seeds and shrink to at most 229 events. Tests and the simulator found six
bugs in the new code before it shipped. Total spend: $0. Only the in-memory store and MinIO
were touched. There was no 0.1.1.

### Added

**Failover (`internal/liveness`)**
- Heartbeats: every agent overwrites `agents/<id>.json` every 2 s with its incarnation, endpoint
  and the groups it serves. Others judge it by change on their own monotonic clock, never by time
  stamps, so skew cannot kill an agent and a paused observer does not declare everyone dead.
- Rendezvous hashing picks the agent each group belongs to. Everyone computes the same answer,
  and an agent that leaves moves only its own groups.
- A dead agent's groups are taken over 10 to 15 s after its last heartbeat. If the chain already
  names a live agent the takeover is dropped, so a lost race costs no epoch.
- Groups move to a better owner only after a 30 s dwell, in a quiet cluster, a tenth at a time.
- An agent that is stopped marks itself as leaving and seals each group for its successor.
- A heartbeat also names the groups nobody claims, so every agent learns of them. When the agent
  a group belongs to does not take it, the others do in turn, in the order of the hashes.
- `DescribeCluster` and `pipberry status` show every agent, its state and its groups. `NOT_OWNER`
  carries the owner's endpoint and never names an agent known to be dead.
- The SDK needs one endpoint: it learns the others, asks again every 30 s, and takes no `http`
  address from an `https` endpoint nor a loopback one from a remote endpoint.
- `server.forward_to_owner` passes a produce on to the owner, for clients that can reach only
  some agents. `server.advertise_url` says where others reach an agent.

**Consumer groups (`internal/core/offsets`)**
- A group's offset in a partition is a hash-linked chain of its own, written by any agent with
  create-if-absent. A commit names the generation it builds on, so a repeated one lands once and
  a second member on the partition gets `OFFSET_CONFLICT` with the commit that beat it.
- An offset can never point past the end of the log. Lost replies are settled with the identical
  bytes or a read back, like every other commit.
- `CommitOffset` and `FetchOffset` in the API, `Group`, `Commit` and `CommitWith` in the Go SDK,
  `consume --group`, `group show` and `group commit` in the CLI.

**Bug zoo (`internal/zoo`)**
- Six more planted protocol bugs complete BZ-01 to BZ-12: committing again after a timeout,
  reusing offsets, writing before the epoch change, reading from a listing, trimming past the end
  and taking an epoch from memory. `skips-failover` covers liveness. 23 bugs in all.
- `pipberry sim zoo` measures the median seeds to catch each bug and minimizes the first failure.
  `make zoo` writes the [results](docs/evidence/bug-zoo.md). `make test-planted` runs a short one.

**Simulator**
- SC-05, SC-06 and SC-07 run five agents that fail over by themselves. Up to four die for good.
- Once faults stop, every group that an agent knows of or gave up must find an owner unasked
  (INV-15).
- Consumer groups commit through the real offsets machine. Members crash, race, retry through
  other agents, and every answer they hear is held against the chain (INV-14).
- The operator trims partitions in SC-11 and SC-14, sometimes past their end, and checks what the
  owner says it did. Consumers go on at the new log start.

**Core**
- The writer can trim a partition with a `trim` record. Nothing in the server asks for it yet.
- ADR-035 (heartbeats suggest, the chain decides) and ADR-036 (consumer offsets are chains), and
  protocol pages for [liveness](docs/protocols/liveness.md) and
  [consumer offsets](docs/protocols/offsets.md).

### Changed
- Agents on one bucket and cluster name now form a cluster and move groups on their own. Give
  each its own `server.agent_id`.
- Heartbeats and listings are requests too: about 60,000 class A a day for each agent. The default
  `budget.per_run_class_a` of 100,000 lasts a day and a half, so raise it for an agent that runs
  longer on MinIO.
- Store calls take turns between groups. None holds more than three quarters of a pool, and a
  call that runs past 1 s gives its place away. Each topic and each consumer group has its own
  line, so one that hangs does not hold up the rest.
- One seed of SC-05 to SC-07, SC-11, SC-13 or SC-14 draws another run than it did in 0.1.0.
- `docs/evidence/planted-bugs.md` is now part of the bug zoo page.

### Fixed
All in code new to this release, found before it shipped:
- An agent that handed everything over and came back before anybody looked left its old groups
  without an owner until a client asked for one.
- So did one that left before any other agent had read a heartbeat claiming its groups. A server
  test hit it under load. The simulator had looked away, as it only expected an owner for groups
  some agent knew of. It is stricter now, finds this in 3 of 100 SC-05 seeds, and found two more:
- An agent that could not read the heartbeat it had left behind overwrote it, and with it the only
  mention of the groups in it. It now keeps trying to read it first.
- A group could be handed over while the heartbeat that names it was still stuck on its way, and be
  forgotten if the agent then died. It now waits until a heartbeat naming the group has landed.
- An owner that had been replaced and did not know it answered a trim that moved nothing with OK.
  It now reads the slot past its head first.
- A handoff that arrived while a trim was being written was forgotten, and never answered.

## [0.1.0] - 2026-12-22

From a failing seed to a page you can read. The simulator now checks all sixteen invariants
at the moment each could break, and judges every run a second time from what its clients saw,
with Porcupine. Every invariant has a bug planted against it that the checks must catch. A
failing run always leaves a bundle, `sim minimize` shrinks it to a few dozen events that still
break the same invariant, `sim inspect` draws it as a timeline and `sim diff` shows what a fix
changed. The nightly swarm found a real reader bug, fixed here with the new tools. Total spend:
$0. Only the in-memory store and MinIO were touched.

### Added

**Checks**
- Every invariant is checked online, at the record, delete, recovery, acknowledgement or fetch
  that could break it, so a violation names its event. The end of a run checks only what holds
  at rest.
- INV-15 is stronger: when faults stop, a probe writes to every group, each must find an owner
  and acknowledge it, and no machine may still owe an answer.
- INV-16: agents refuse a store whose profile breaks C1 or C2 in the simulator as `server start`
  does, and an acknowledgement on one is a violation. Scenarios can set `allow_unsafe`.
- Client histories: every append and read with when it was asked and answered. INV-03 checks
  each partition for linearizability with Porcupine, with calls that never returned free to
  take effect later or never. Cached reads must be a prefix, and their staleness is measured.
- An answer that one other answer contradicts is found without a search, however many appends
  went unanswered. A search has a budget of 2,000 operations and 10 s. One that runs out is
  inconclusive, which fails the command: it is not a pass.
- Sixteen planted bugs, one per invariant. Thirteen live in the core behind the `planted` build
  tag, so release builds hold none of them. `make test-planted`, part of `make check`, requires
  each to break its own invariant. `sim run --plant` turns one on, as `sim campaign` could.

**Minimizer (`internal/minimize`)**
- `pipberry sim minimize <bundle>` shrinks a failure by delta debugging: fewer faults, a smaller
  scenario, shorter delays and outages, faults moved to earlier requests, and a cut right after
  the violation. When no single change helps it tries small random combinations.
- The result is the same whatever `--parallel` is, takes at most 2,000 reruns, prints a before
  and after summary, and is a normal bundle with a scenario of fixed values.
- Every planted bug shrinks by at least 90%, held by a test. Sizes are in
  [evidence](docs/evidence/bug-zoo.md).

**Inspector (`internal/inspect`)**
- `pipberry sim inspect <bundle>` prints a timeline with a lane per agent, client and the store:
  writes and their outcomes, new epochs, acknowledgements, faults and the violation. `--all`,
  `--lane`, `--from` and `--until` choose what to show.
- `--html` writes the timeline as one page with no scripts and nothing to fetch, in light and
  dark, with marks that differ in shape as well as color.
- `pipberry sim diff` aligns two runs with Myers' algorithm in linear space, ignoring times and
  random IDs. With one bundle it compares the recorded run with a replay by this build.

**Traces and bundles**
- Each trace event has one shape, with a JSON Schema in `docs/schemas/trace.schema.json`. Every
  chain record that lands is traced with its kind, epoch and owner.
- `sim run` writes a bundle for a failing run too, under `sim-out/bundles` by default.
- The corpus gains a minimized bundle for each bug every build can plant.
- Scenario windows can start `at` a fixed time.
- ADR-032 (judging runs from both sides), ADR-033 (one shape per trace event) and ADR-034
  (minimizing failures).

### Changed
- `sim run` prints a `history` line, and campaign reports count operations, inconclusive checks
  and stale reads.
- Traces gained events and fields, so every trace hash changed. Seeds still draw the same runs.
- A minimized bundle must replay to its recorded trace hash on the same build, like any other.
- CI runs the race tests in a job of their own, and the nightly minimizes what it finds.
- One new dependency, github.com/anishathalye/porcupine: a proven linearizability checker, used
  only to judge simulated histories.

### Fixed
- A reader called a partition `TOPIC_NOT_FOUND` while its group had no chain yet, or when one
  read of the first record missed it. Clients take that as final and stop. It now answers
  `UNAVAILABLE` until a chain begins, so they try again. Found by the nightly swarm, twice in
  200,000 seeds: the request budget ran out before a new group's first record was written. The
  nightly's bundle is in the corpus.
- The read protocol did not say that a fresh read cut short by `max_bytes` may report a high
  watermark older than the call. Writing the history model showed the gap, and the contract
  now states it.

## [0.0.9] - 2026-12-14

Workloads, campaigns and replayable failures. Scenarios are YAML files now, and there are
fourteen of them, covering split brain, paused owners, clock chaos, slow and throttled
stores, outages, GC, checkpoint churn, consumer offsets and a swarm of everything. Campaigns
spread seeds over cores and machines, and every failure becomes a bundle that replays by
seed or by its decision log, on this machine or another. Determinism is enforced by lint,
by double runs and by trace hashes checked on Linux. The new scenarios found three real bugs,
all fixed here. Total spend: $0. Only the in-memory store and MinIO were touched.

### Added

**Scenarios as YAML**
- One embedded file per scenario in `scenarios/`. Each value is fixed or a `[low, high]`
  range drawn per seed, each section from its own stream, so turning a fault on leaves the
  workload as it was. Percentages are parsed to parts per million without floats. Unknown
  keys, bad ranges, unknown fault kinds, buggify sites or plants are errors.
- Sections for the cluster, workload, store faults, windows, throttle and budget, network,
  buggify, chaos, operator, writer overrides and a planted bug. `on: <pct>` switches a
  feature on for that share of seeds.
- `--file` runs your own scenario with `sim run` and `sim campaign`.

**Workloads**
- Producers switch between steady, burst and slow sending.
- Consumer groups share a partition, commit offsets by create-if-absent on their own chain,
  race each other, crash and resume from the chain. INV-14 checks offset chains for holes,
  going back and every acknowledged commit.
- An admin creates, grows and alters topics through crashing agents, which host the real
  topic catalog. New partitions get producers. Topic chains must end where the admin was told.
- An operator rolls restarts that hand groups off first, starts agents late and retires
  others early.
- A simulated GC deletes segments by the slot-filled rule, with INV-10 checked the moment
  each delete lands. `gc.eager` runs an extra pass with no grace. A planted GC bug,
  `gc-skips-slot-check`, is caught.

**Chaos**
- Split brain: the cluster cut in two with each client on one side and an operator taking
  groups over on each, while every agent still reaches the store.
- Owners paused 5 to 60 s right after sending a commit create, often taken over meanwhile.
- Clock skew up to ±10 minutes, drift up to ±10% and wall jumps.
- Slow agents, latency spikes up to 50 times and 503 bursts per prefix.
- Request budgets that run out mid run, lifted when the world goes quiet, with the agents
  they stopped restarted.

**Scenarios**
- SC-02 concurrent-producers, SC-06 split-brain, SC-07 paused-owner, SC-08 clock-chaos,
  SC-09 slow-and-throttled-store, SC-10 store-outage, SC-11 retention-and-gc, SC-12
  checkpoint-churn, SC-13 consumer-offsets and SC-14 swarm, beside SC-01, 03, 04 and 05.
  A test checks each one does what its file says.

**Campaigns, bundles and replay**
- `pipberry sim campaign` spreads seeds round robin over scenarios on every core, with
  `--shard i/n` across machines, `--plant`, `--bundles` and `--report`. Reports record the
  build, the machine, seeds per minute per core, events per second, the fault mixes that
  failed and a digest over every trace hash.
- Traces are JSON lines, and a run's hash is their SHA-256.
- Decisions are keyed by stream, site and call number, chaos actions included. A run can be
  driven from a decision log, where a missing decision means no fault.
- Failure bundles: a manifest, the scenario file, the decision log and the trace, compressed
  with zstd, with the build identity and what a replay must show. Strict schema checks and
  tamper detection. See [formats](docs/formats.md#failure-bundles) and ADR-031.
- `pipberry sim replay --bundle` by seed or by decisions. It refuses another build unless
  `--allow-build-mismatch`, and on the same build a different trace hash is a failure.
  `--corpus` replays a directory of bundles.
- `testdata/corpus` with two planted GC bundles and the fixed writer bug below, replayed by
  `go test`, `make corpus` and CI.

**Determinism guardrails**
- pipberrylint rejects goroutines, channels, select, sync, os, net, syscall and unsafe in
  deterministic packages, and any map range whose order could leak unless its keys are
  sorted, it only deletes, or it is marked `//pipberry:orderless` with a reason.
- `sim campaign --double` runs seeds under GOMAXPROCS 1 and every core and fails on any
  difference; `--expect-digest` compares across processes and machines.
- `testdata/sim/hashes.txt`: 100 trace hashes that must match on every machine.
- B-12: `BenchmarkSimulator`, seeds per minute and events per second per scenario on one
  core, in [evidence](docs/evidence/b12-simulator.md).
- Fuzz targets for scenario files, bundle manifests and decision logs.

**Make and CI**
- `make sim-smoke` (2,000 seeds), `sim-campaign SHARD=i/4` (1,000 per scenario),
  `sim-nightly` (100,000 swarm seeds), `sim-double`, `sim-bench` and `corpus`.
- CI runs the smoke campaign, the corpus and a four-shard campaign on every pull request.
  The nightly runs the swarm in four shards, double runs, the hash goldens, the corpus and
  B-12 on the runner. Its `seeds` input runs a release campaign.

### Changed
- `AlterTopic` takes `if_revision`: the change goes in the revision right after it or
  nowhere. The SDK has `TopicChange.IfRevision` and the CLI `topic alter --if-revision`.
- Traces are JSON lines, so every trace hash changed. `--trace` still prints text.
- A run fails INV-15 at 50,000 events or 10 virtual minutes; the worst scenario seed uses a
  third of each.
- `go test` runs 300 seeds per scenario; the thousand per scenario run as a CI campaign.
- `make golden` also rewrites the trace hash goldens.

### Fixed
- The topic catalog answered conflict to an alter whose change was already in the revision
  that beat it. It now settles it as a repeated create is. Found by the admin workload.
- An alter delivered late, after its retry and a newer alter had landed, rolled the topic
  back. Alters based on a revision now go in the slot after it or nowhere. Found by SC-14.
- A writer fenced mid upload read its segment back after the GC had collected it and halted
  on `store_refused`. A 404 after our own 412 now means the segment was collected: it goes
  up once more and the commit finds out. A second 404 still halts. Found by SC-14.

## [0.0.8] - 2026-12-14

The deterministic simulator. A whole cluster (agents running the real writer and reader
machines, producers, consumers, an operator, the store, the network and every clock) now runs
on one goroutine under virtual time, driven by one seed. A seed replays bit for bit. Four
scenarios run clean on 20,000 seeds each, and the sweeps found a writer bug that is fixed
here. Total spend: $0. Only the in-memory store and MinIO were touched.

### Added

**Simulator core (`internal/sim`)**
- Entropy tree: splitmix64 streams named off one seed (`store/latency`, `net/<node>`,
  `<agent>/<incarnation>/<machine>`, ...). Adding a stream never shifts another. An optional
  decision log records each (site, value). Probabilities are integer parts per million, so
  runs agree across platforms.
- Discrete event scheduler on virtual time with a seeded tie break for equal times, and event
  and time caps.
- Trace: one line per step, folded into a running SHA-256. The trace hash names a run.
- Node clocks with drift up to ±10%, wall jumps and reboots. Timers fire on the node's own
  clock and never early. A paused node fires them late.
- Processes host core machines unchanged and handle one event at a time from a FIFO, so a
  machine is never re-entered. They can crash (writes already sent still land), restart and
  recover, pause and run slow. The production budget guard refuses requests.

**Simulated store and network**
- The store is a scheduled component over the memory store's semantics: latency per operation
  and size, a caller timeout, and requests that apply after their caller gave up or crashed.
- Store faults: lost replies, delayed apply up to 120 s past the timeout, 500s and 409s applied
  or not, hangs, bit flips on reads, throttling per prefix, outage windows that fail or hang,
  and quorum loss. Each one is traced.
- Network: FIFO links with delay, drops, duplicates and reorders; one and two way partitions
  that fail fast; half-open links that swallow messages.

**Agents, clients and checks**
- Simulated agents use the server agent's glue: groups open lazily, a halted open is dropped,
  a commit wakes the local reader before the reply, a newer epoch seen by a read nudges the
  writer, and there is a byte cap per group.
- Producers retry identical bytes at the same sequence, follow owner hints and rotate agents
  on timeouts. Consumers check contiguity in cached and fresh modes. An operator sends
  takeovers and handoffs.
- Runs have an active phase and a quiet one: faults stop, links heal, agents restart, and the
  run ends when every client is done, the store is idle and every group has a genesis.
- Checks while running: INV-04, INV-05 and INV-06, and a liveness bound once quiet (INV-15).
- Checks at the end: each chain is replayed through the reference model, rule 4 included.
  Every block is read and checked against its hash. Every acked batch must be at its acked
  offsets with its bytes, and every read record must be in the log. Live writers and stored
  checkpoints must equal replay at their heads. No two agents may commit at one epoch, and
  any alert that signals a bug fails the run. The checks catch planted damage and a store
  without atomic creates.

**Scenarios**
- SC-01 single-writer-happy-path, SC-03 ambiguous-commit, SC-04 delayed-apply and SC-05
  takeover-storm. Each draws its workload, fault mix and buggify sites per seed, swarm style.

**Buggify**
- Sites in `internal/env`: `writer.tiny_batches`, `writer.delay_commit`, `hint.fail`,
  `ckpt.now` (even mid-takeover), `owner.idle_probe`, `runtime.small_mailbox`, and
  `gc.eager`, which is reserved. Production's env always answers false.
- The simulator enables sites per seed, at a rate each, and traces every firing.

**CLI and tooling**
- `pipberry sim scenarios` and `pipberry sim run`: one seed with its summary and trace hash,
  `--trace` and `--dump <dir>` (a snapshot for `debug chain --dir`), or `--seeds` sweeps in
  parallel and prints each failing seed.
- `make sim-smoke` runs 500 seeds per scenario plus 1,000 replayed twice, and is a CI job.
  `make sim-nightly` runs 25,000 new seeds per scenario, nightly in CI.
- [Simulation docs](docs/simulation.md) and ADR-030.

### Changed
- pipberrylint checks `internal/sim` too.
- `pipberry sim` is no longer "not yet implemented". The README quickstart ends with a
  simulated run and its dump.
- A gap behind a batch still in flight is refused with `OUT_OF_ORDER_SEQUENCE` once the slot
  past the head confirms the writer's view, no longer at once.

### Fixed
- A stale owner with a batch of a producer queued behind a commit in flight refused that
  producer's later sequence as `OUT_OF_ORDER_SEQUENCE` from its queue. It now checks the
  chain first, so a client that moved on at the new owner hears `NOT_OWNER`. Found by SC-04.

## [0.0.7] - 2026-12-13

Ownership, checkpoints and the boundary fault matrix. Agents can now share a bucket, ownership
moves by restart, takeover or handoff, and an owner that lost its group always finds out.
Recovery starts from a checkpoint. Every fault at a store boundary has its own test. Total
spend: $0. Only MinIO and the in-memory store were touched.

### Added

**Ownership and fencing**
- `internal/core/ownership`: one decision table for serve, take over or defer, plus the epoch
  change and seal records. A writer serves only the epoch it created.
- A restarted agent fences its earlier incarnation with an epoch change, so the two can never
  commit at the same epoch.
- Takeover: `TakeOver` claims a group from a live or dead owner. Dueling claims are settled by
  create-if-absent; a claim that loses its slot reads what won and tries again or defers.
- Step down on any higher epoch, found by a 412 on the next commit, an idle probe of the slot
  past the head every 2 s, or a read through any agent that saw the newer epoch.
- Graceful handoff: the owner commits what it accepted, holds what comes after and seals the
  group for a successor, which takes over on its next request. Inside the 30 s minimum dwell
  it needs `force`.
- A writer reads a head it did not write a second time, and the two reads must agree before
  anything links to it.
- A serving writer checks the slot past its head before refusing a sequence. A client that
  moved its sequence on at a new owner hears `NOT_OWNER`, never `OUT_OF_ORDER_SEQUENCE`.
- Multi-agent mode:
  - `TakeOverPartition` and `HandOffPartition` RPCs;
  - `DescribePartition` reports the successor and the newest checkpoint;
  - Go SDK `TakeOverPartition`, `HandOffPartition`, `Ownership` and `ErrNotOwner`;
  - CLI `partition takeover` and `partition handoff`.
- ADR-004 (epoch fencing) accepted, with a fencing property under 15 kinds of store fault.

**Checkpoints and hint**
- Checkpoint format v1 with inverted keys, a manifest delta, the producer table and a self
  digest. It has goldens, a fuzz target and ADR-012.
- The owner writes checkpoints in the background every 1,000 commits or 5 minutes, and they
  never hold up a commit. A checkpoint key that is already taken is read back and linked only
  if it describes the same state.
- Recovery starts from the newest checkpoint whose record `G` hashes as the checkpoint says.
  It falls back to up to 3 older ones, then to genesis, and raises `corrupt_checkpoint`. A
  checkpoint that the next record does not continue is distrusted, and recovery replays from
  genesis.
- `debug recover` starts from a checkpoint and reports rejected ones. `--from-genesis` replays
  everything.
- The owner rewrites `hint.json` with If-Match every 64 commits or 10 s. A 412 is read once:
  the newer hint is left alone and an older one is replaced. A failed hint write is only
  dropped.

**Request budget**
- `store.Limit` caps class A and class B requests per run, and keeps a reserve for reads that
  decide a write already sent. Refusals use a new `budget_exhausted` outcome and alert.
- A refused commit retry is read back from the reserve, and the group stops taking new work.
  A refused first attempt answers `UNAVAILABLE`.
- `server start` applies `budget.per_run_class_a` and the new `per_run_class_b` to real stores.
- ADR-027 (zero required spend) accepted.

**Boundary fault matrix**
- One test per fault point at a store boundary, 15 in all, from a crash before the segment
  PUT to GC racing an open intent slot.
- `docs/evidence/boundary-matrix.md` is generated from the tests by `make evidence`, and
  `make check` fails when it is stale.
- `gc.SlotsFilled`: the rule that keeps an unreferenced segment while any of its intent slots
  is open.
- End to end: two agents move a group back and forth under producer load. This runs on
  memory, faulty memory and MinIO, and a CLI script runs two agent processes on MinIO.

### Changed
- `DescribeAgent` reports mode `multi-agent`. It was `single-agent`.
- After a restart the chain shows an `epoch_change` before the next append.
- `partition describe` prints `checkpoint`, and `successor` once the group is sealed.
- A fenced writer refreshes its view on a produce once that view is older than the base
  retry delay (20 ms), not 2 s, so a handoff redirect settles at once.
- `make fuzz` caps minimizing each new input at 5 s. With Go's 60 s default, a one-minute run
  could spend most of its time minimizing one input.

### Fixed
- A writer could link its next record to a head whose bytes were damaged on the way back from
  the store, which broke the chain. The fencing property found it under bit flips on read.

## [0.0.6] - 2026-12-12

Bug fixes and improvements to group recovery, the commit deadline and the debug tools. Each fix
comes with a test that failed before it. Total spend: $0. Only MinIO and the in-memory store
were touched.

### Fixed
- Writer: a genesis create that finds a genesis this agent wrote in an earlier, stopped attempt
  now adopts it. Before, the writer fenced itself and answered `NOT_OWNER` naming its own agent
  until the agent restarted.
- Writer: a halted writer whose commit is still ambiguous at the deadline now answers that
  commit's clients with `UNKNOWN_RESULT`. Before, they got no answer at all.
- Agent: a group whose recovery outlives the open timeout and then halts is now reopened by the
  next request, like one that halts in time. Before, it stayed halted until a restart, even
  once the bucket was repaired.
- CLI: `debug recover` against a store that keeps failing gave up only when interrupted, and
  then said just "context deadline exceeded".
- CLI: `debug chain --dir` reads a snapshot that has no `cluster.json` again. This was a
  regression in 0.0.5; only `debug recover` needs the cluster ID.

### Improved
- CLI: `debug recover --timeout` (default 1m) bounds the wait and says why recovery did not
  finish.
- API: the `state` field of `DescribePartition` documents every writer phase:
  `bootstrapping`, `recovering`, `serving`, `uncertain`, `fenced` and `halted`.
- Tests:
  - writer tests for its own earlier genesis, one that does not fit, and a halt with an
    ambiguous commit at the deadline;
  - an agent test for a recovery that halts after the open timeout;
  - CLI tests for a failing store and a snapshot without a cluster record;
  - the end to end crash test reports a failed restart from its own goroutine instead of
    calling `t.Fatal` there.

## [0.0.5] - 2026-12-12

Recovery and ambiguity. A group now opens by rebuilding its state from the bucket alone. Every
ambiguous commit is either settled by its own bytes or reported as unknown by a deadline, and
every writer halt raises an alert carrying the evidence. Total spend: $0. Only MinIO and the
in-memory store were touched.

### Added

**Recovery (`internal/core/recovery`)**
- Hint record `cg/<cg>/hint.json` in canonical JSON, with goldens, a fuzz target and
  ADR-013. The hint only chooses what to read; it never supplies an epoch, an owner or an
  offset.
- A sans-I/O recovery run:
  - reads the hint, lists the newest checkpoint, and discovers the head by LIST when the hint
    is unusable;
  - fetches up to 32 records in parallel, applies them in generation order, and probes until
    a 404 confirms the head;
  - replays every record through the chain rules.
- Recovery halts instead of skipping anything:
  - `corrupt_chain` on an unreadable record, a broken rule, a foreign record 1, or a hole
    (found by reading a generation a LIST named past the probe's 404);
  - `store_refused` on a refused GET.
  - Timeouts, 5xx and throttling are retried with jittered backoff.
- A `Machine` that answers `Recover` requests. A request never gets a head older than itself.
- `docs/protocols/recovery.md` covers the steps, halting, request costs and equivalence.

**Writer (`internal/core/writer`)**
- `writer.Recover` opens a group through recovery. An empty chain gets a genesis; otherwise
  the writer continues from the validated state, producer table included. `Describe` waits
  until opening settles.
- Commit deadline (`storage.commit_deadline`, default 60s):
  - A sealed batch whose segment is not stored by the deadline answers `UNAVAILABLE`.
  - A commit still ambiguous at the deadline answers `UNKNOWN_RESULT` to its requests and
    joiners, and `UNAVAILABLE` to queued work. The writer then turns uncertain.
- Uncertain state:
  - Produces are refused with `UNAVAILABLE`.
  - The chain is reread with a warm recovery run on a backoff from 1s to 30s.
  - An empty slot gets the identical bytes again. A filled slot is adopted: ours means
    serving, a higher epoch means fenced, anything else is a halt.
  - A late 200, or a read-back that finds our bytes, settles it at once.
- An `Alert` effect with a code, a reason and objects. Every halt raises one:
  - codes `impossible`, `read_after_write`, `store_refused`, `corrupt_chain` and `uncertain`;
  - the objects are the records involved, our own attempt (`writer/attempt`) and a JSON state
    dump (`writer/state`).
- Commits check the uploaded segment's intents. A commit at `(cg, gen)` is built only after
  the segment header lists that slot; otherwise the requests get `UNAVAILABLE` and an
  `impossible` alert carries the segment.
- Producer window and expiry are decided again at the commit's created time. A sequence that
  expires while its batch waits is refused, exactly as a replay of the chain decides.

**Agent and runtime (`internal/server`, `internal/runtime`)**
- Groups open through writer recovery, so a restarted agent continues every chain from the
  bucket.
- A group whose recovery halts is stopped and its requests fail with the reason. The next
  request reopens it, so a repaired bucket is picked up without a restart.
- Alerts are logged at error level. Each object is logged with its key, size and sha256, plus
  its body when that is text under 4 KiB.
- `DescribePartition` and `status` show a group that is uncertain or recovering until its
  slot is decided.
- `Runtime.Stop` ends one actor and frees its name, and an `OnAlert` hook receives alerts.

**CLI (`cmd/pipberry`)**
- `pipberry debug recover <cg>` runs a group's recovery on a bucket (`--config`) or a snapshot
  directory (`--dir`). It prints:
  - head, epoch, owner and seal status;
  - each partition's next offset and log start;
  - hint use, the checkpoint, and the LISTs, GETs and probes it took.
  - A halt prints what was rebuilt before it and exits 1. Nothing is written.
- `--dir` reads the cluster ID from the snapshot's `cluster.json`.

**Go SDK and conformance**
- `ErrOutOfOrderSequence` and `ErrUnknownProducer`, both wrapping `ErrSequence`. After an
  ambiguous attempt either one also wraps `ErrUnknownResult`, since the first attempt may
  have committed.
- Vector categories `out_of_order_sequence` and `unknown_producer` replace `sequence`.
- New vectors: `uncertain-then-duplicate`, `sequence-refused-after-ambiguity` and
  `unknown-producer-after-commits`, for 21 in all.

**Docs**
- ADR-009 (ambiguity is resolved by identical retry), ADR-013 (the hint is advisory) and
  ADR-017 (idempotent producers).
- The commit protocol covers the deadline, the Uncertain state, alerts and intent checks, and
  links each outcome row to its test. The correctness contract states the restart assumption.

### Changed
- Conformance: a `not_sent` error category, an `oversized-record` vector, and vector loading
  rejects unknown categories. The simulated agent measures records as the engine does.
  Vectors where a later record never left the client now expect `not_sent`.
- Reader: the `Snapshot` request is gone. Agents open groups through writer recovery instead
  of handing a reader's chain to the writer.
- `debug chain` and `debug recover` share one set of bucket flags.

### Fixed
- Altering a topic's record limit now applies to groups that are already open, from the next
  produce on, instead of only after a restart. Writers take a `Limits` request carrying the
  revision, and an older revision never undoes a newer one.
- Go SDK: records that never left the producer, because an earlier batch broke their
  partition, fail with the new `ErrNotSent` instead of `ErrUnknownResult`. Records queued
  when `Close` gives up fail with `ErrClosed`, as documented. Only the batch in flight is
  reported unknown.
- Go SDK: a record over 8 MiB, which no topic accepts, fails at once with `ErrInvalid`.
  Before, it went past the agent's request limit, was retried as ambiguous until the retry
  timeout and broke the partition. Batches are capped at 8 MiB for the same reason.
- Go SDK: `Result.Wait` returns a known outcome even when its own context has ended, so a
  committed record is never reported as canceled.
- CLI: `produce --partition` takes only partitions the topic has. Before, 4294967296 wrapped
  around to partition 0 and -5 was silently ignored. A partition named on a line is checked
  before anything is sent, so a bad line no longer leaves the lines around it written. A
  missing topic is reported once, not once per line.
- CLI: `--server` accepts spaces and a trailing comma in its list, and `consume --max` refuses
  a negative count.
- `debug chain` stops if it cannot read the topic's first revision instead of checking with
  guessed producer rules, and says so when the revision is missing.
- `partition describe` errors no longer repeat the result code in the message. The read-only
  directory store answers a directory key as not found, as `Head` does.

### Testing
- Commit outcome table: one test per row on the faulty memory store, 17 rows in all. Rows
  cover 200, 412 (ours, higher epoch, same epoch), 412 then 404, 409, timeouts, resets, 5xx,
  delayed applies before and after the retry, 403 before and after an ambiguous attempt, and
  ambiguity past the deadline.
- INV-06 over 10,000 random retry schedules (`PIPBERRY_RETRY_SCHEDULES`):
  - faults at every put boundary, commit deadlines, and writer crashes recovered from the
    bucket;
  - every sequence commits at most once, and every retry learns the original offsets.
- Recovery equals the reference model after a crash at every `Handle` call of 500 random
  workloads, about 12,000 crash points, with missing, honest, stale and too-high hints and
  lagging LISTs.
- Producer window and expiry edges are tested through the chain, plus a property that
  predicts every verdict from the reference model.
- The scripted driver's `Crash` keeps writes already sent and drops everything else.
- End to end on memory, faulty memory and MinIO:
  - producers retry through repeated writer crashes, and each sequence lands once at its
    acknowledged offsets;
  - a commit held past its deadline is decided by its own bytes.
- SDK producers ride out three agent restarts, also on a store that loses replies, fails
  after applying and throttles.
- API level: records are invisible to fresh and cached fetches, and the produce is
  unanswered, while their commit is held, though the segment is already in the bucket.
- Produces racing a series of alters never see an older record limit than the newest alter
  that returned before they started.

## [0.0.4] - 2026-12-12

Something you can run. An agent that serves a Connect API, a CLI with a one-command dev mode,
and a Go SDK that keeps its promises when replies are lost or the agent dies mid-batch. Total
spend: $0. Only MinIO and the in-memory store were touched.

### Added

**API (`api/proto`, `internal/server`)**
- `pipberry.v1.LogService` in protobuf, generated with Buf: `Produce`, `Fetch`, `CreateTopic`,
  `AlterTopic`, `DescribeTopic`, `ListTopics`, `DescribePartition`, `DescribeAgent`.
  - TypeScript generation configured in `buf.gen.ts.yaml`.
  - `make proto-check` runs `buf lint`, `buf format` and a generated code drift check.
  - `make proto-breaking` runs `buf breaking` against `main` with `WIRE_JSON` rules.
- Connect handlers served over HTTP/1.1 and cleartext HTTP/2, so Connect, gRPC and gRPC-Web
  all work in binary or JSON.
  - Produce and fetch outcomes go in a `result` field whose numbers match the core codes.
  - Admin calls use Connect error codes.
  - Every response carries `Pipberry-Agent`.
  - `GET /healthz` answers without authentication.
- Auth stub: static bearer tokens from a file or `PIPBERRY_SERVER_TOKENS`, compared in
  constant time.

**Topics (`internal/format`, `internal/core/topics`)**
- A hash-linked revision chain at `topics/<topic>/rev-<rev:010>.json`, created once and never
  modified.
- Partitions only grow. The producer window and expiry are fixed in revision 1, because they
  are chain rules.
- A catalog machine creates, alters, describes and lists topics.
  - Repeating a create with identical settings is harmless.
  - Concurrent alters cannot both win.
  - Ambiguous creates are retried with identical bytes and read back.
- `cluster.json` is created once and checked at start, so an agent never writes under another
  cluster's prefix.

**Single-agent mode**
- Creating a topic writes revision 1, then one genesis per group. A missing genesis is
  created on first use.
- Groups open lazily and are recovered on restart. A reader replays the chain from the
  bucket, and the writer continues from that validated state, producer dedup included.
- Writers enforce each topic's record limit and producer rules.
- An acknowledgement reaches the group's reader before the client hears it, so cached reads
  see the client's own writes.

**CLI (`cmd/pipberry`)**
- Built on cobra:
  - `dev` (in memory, or `--minio`);
  - `server start`;
  - `topic create|describe|list|alter`, `produce`, `consume` (`--follow`, `--fresh`,
    `--from`);
  - `partition describe`, `status`;
  - `storage check` (`--config` and built-in profiles);
  - `debug chain` (bucket or `--dir`);
  - `version`.
- `--json` everywhere. Exit code 2 on a usage error.
- `pipberry.yaml`:
  - unknown keys are errors;
  - sizes are written like `4MiB` and durations like `50ms`;
  - any key can be overridden with `PIPBERRY_<SECTION>_<KEY>`;
  - `examples/pipberry.yaml` is tested to match the defaults.
- `server start` and `debug chain` refuse non-local endpoints without `--allow-spend`, and
  unsupported providers without `--allow-unsafe`.
- `profiles/` embeds the MinIO, R2 and AWS S3 capability profiles.
- `internal/store/dir`: a read-only directory store for inspecting snapshots.

**Go SDK (`sdk/go`)**
- `Dial` takes several endpoints and learns agent IDs from `DescribeAgent` and the agent
  header.
- Producer:
  - batches per partition by bytes and delay, with one batch in flight per partition;
  - returns a future per record;
  - routes keys with FNV-1a, unkeyed records round robin.
- Producer retries:
  - every ambiguous outcome resends identical bytes with the same sequence until
    `RetryTimeout`;
  - `NOT_OWNER` hints route to the owner's endpoint;
  - a refusal after an ambiguous attempt reports `ErrUnknownResult` instead of reusing the
    sequence.
- Consumer: one partition from the beginning, an offset or the end, in cached or fresh mode,
  with long poll and retries across endpoints.
- Admin calls, `errors.Is` sentinels, and runnable examples in `examples/go`.

**Conformance (`sdk/conformance`)**
- 17 JSON vectors covering lost requests and replies, unknown results that did or did not
  commit, unavailable, owner hints with and without a named owner, refusals before and after
  an ambiguous attempt, refused sequences, unknown producers and retry timeouts.
- A simulated agent that decides sequences with the engine's producer table. The Go SDK
  passes all of them.

**Docs**
- `docs/api.md`, `docs/cli.md`, `docs/sdk.md`.
- ADR-014 (Connect API now, Kafka wire protocol deferred) and ADR-029 (topic revision chain).
- The read protocol describes the acknowledgement hint.

### Fixed
- Reader: a cached fetch on a stale head could answer `TOPIC_NOT_FOUND` for a partition
  created after that head. "Not found" now always waits for a current head.
- Reader: during a cold start that took more than one LIST page, a listed record that a GET
  could not see led to two head probes racing, and the reader halted on a valid chain. Late
  pages of an abandoned listing are now ignored, only one probe is ever in flight, and records
  already fetched are applied instead of read again.
- Reader: a halt failed the waiting fetches in map order, so the same events could produce
  different effects. They now fail in sorted block order.

### Changed
- `NOT_OWNER` from the writer names the owner the chain put in effect.
- The writer exposes `Describe` (committed state) and the reader `Snapshot` (validated chain
  state), which the agent uses to recover groups.
- A reader that rejects a record on a producer rule says that the producer window and expiry
  may differ from the writers'. The commit and read protocols state that these are chain rules
  every writer, reader and verifier must share.
- `pipberry` and `pipberry-verify` report version 0.0.4.
- New dependencies: `connectrpc.com/connect` and `google.golang.org/protobuf` (the API),
  `github.com/spf13/cobra` (the CLI) and `github.com/rogpeppe/go-internal` (testscript).
- `make test-int` also runs the API, SDK and CLI suites on MinIO. `make acceptance` runs the
  kill -9 acceptance script alone.

### Testing
- Testscript goldens for every command, including the README quickstart run verbatim.
- Acceptance on MinIO through the CLI: create, produce 12 orders, consume, `kill -KILL` the
  agent, restart, consume the same bytes, produce again with continued offsets, then check
  the chain link by link.
- SDK end to end: 600 records keep flowing while the agent restarts on the same address, on
  memory and on MinIO. Every acknowledged record is in the log exactly once at its offset.
- API integration on MinIO: concurrent producers, fetch, restart, fetch, with dedup across
  the restart.
- Mutation checks: dropping transport ambiguity, re-numbering on retry (fails 11 vectors),
  ignoring owner hints and skipping the acknowledgement hint are each caught.
- Command-level pipberrylint tests, and a 300-seed cold-start property test with records that
  vanish for one GET.

## [0.0.3] - 2026-12-12

The first moving parts. A writer that commits batches to the chain and a reader that serves
them, both written as sans-I/O state machines and run by a scripted driver in tests and a real
runtime in production. Total spend: $0. Only MinIO and the in-memory store were touched.

### Added

**Core (`internal/core`)**
- `Machine` interface: `Handle(event, env) []Effect`. No machine performs I/O, reads a clock or
  draws global randomness.
  - Events: `Start`, `Request`, `StoreResult`, `TimerFired`.
  - Effects: `StorePut`, `StoreGet`, `StoreList`, `SetTimer`, `Reply`.
  - Every store effect and timer carries an ID that comes back with its result. Completion
    order is never assumed, and timers are never canceled.
- Closed result codes (`OK`, `COMMITTED`, `DUPLICATE`, `NOT_OWNER`, `UNKNOWN_RESULT`,
  `UNAVAILABLE`, `OUT_OF_ORDER_SEQUENCE`, `UNKNOWN_PRODUCER`, `INVALID_REQUEST`,
  `TOPIC_NOT_FOUND`, `OFFSET_OUT_OF_RANGE`). The zero value is invalid.
- Sorted-key helpers, so no output ever depends on map order.

**Drivers**
- Scripted driver (`internal/core/coretest`):
  - runs many machines against one store on a manual clock;
  - completes effects in FIFO or seeded random order;
  - records every call, intercepts store effects and runs for virtual time;
  - panics on double or unknown replies.
- Runtime (`internal/runtime`):
  - one actor per machine, handling events in arrival order;
  - fixed worker pools per op class (segment PUT 8, PUT 16, GET 32, LIST 4);
  - real timers;
  - byte backpressure per group (64 MiB) and per agent (512 MiB) that fails fast with
    `ErrUnavailable`;
  - a trace hook.

**pipberrylint v0 (`tools/pipberrylint`)**
- A `go/analysis` checker for `internal/core/...` and `internal/check/refmodel`. It rejects
  `time.Now`, `Sleep`, `After`, timers and tickers, package-level `math/rand` and `crypto/rand`
  functions, and imports of `crypto/rand`.
- Runs in `make check` (`make pipberrylint`) and CI.

**Producer table (`internal/core/producer`)**
- Sequence verdicts: accept, duplicate in window with offsets, duplicate out of window, out of
  order, unknown producer.
- A five-batch window and seven-day expiry measured in commit time.
- Staged updates, so a whole commit applies or nothing does. Snapshots, clones and merges.

**Chain state (`internal/core/chain`)**
- The engine's own replay of every record kind: head and hash, epoch, owner, seal, partitions,
  producers.
- Rejects every rule break with the same errors as the reference model. A rejected record
  leaves the state unchanged.

**Writer (`internal/core/writer`)**
- Bootstraps genesis, or continues from a chain that names it as owner.
- Validates requests and answers producer verdicts against committed state plus everything in
  flight. A retry of an in-flight sequence joins it and gets its offsets.
- Batches until 4 MiB or 50 ms, orders blocks by partition, and uploads one segment per batch
  whose single intent is `(cg, gen)`.
- Pipelining: the next batch seals and uploads while a commit is outstanding. Its commit is
  built from the head once that commit resolves. Expiry and sequences are rechecked at sealing.
- Resolves every outcome:
  - identical-byte retries with jittered backoff from 20 ms to 2 s;
  - read-back on 412 and 409;
  - step down with `NOT_OWNER` on a higher epoch;
  - `UNKNOWN_RESULT` and halt on an impossible slot or a 412 followed by a 404;
  - `UNAVAILABLE` or `UNKNOWN_RESULT` on refusal, depending on whether an attempt could have
    landed.
- Segment key collisions move the same bytes to a fresh key.
- Acknowledges only after the commit that holds a request resolves.

**Reader (`internal/core/reader`)**
- Finds the head with one paged LIST on cold start (only the contiguous run after the head)
  and up to 32 parallel GETs, then probes `log/<head+1>` until 404.
- Validates every record with the chain rules and halts on a broken chain.
- A per-partition offset index of extents and blocks, with trims applied.
- Ranged block reads:
  - SHA-256 checked before decoding, then metadata checked against the commit entry;
  - a corrupt block is read two more times, then answers `UNAVAILABLE`;
  - reads are shared between fetches and kept in a 256 MiB LRU cache.
- Cached mode (default) answers from a head confirmed within 100 ms. Fresh mode needs a probe
  issued after the fetch arrived, ordered by a logical clock.
- Long poll up to 30 s, woken within one refresh interval of a new commit.
- Refreshes every 100 ms while active and goes silent after one idle second.
- `OFFSET_OUT_OF_RANGE` below the log start, `TOPIC_NOT_FOUND` for partitions not in the group.

**End to end (`internal/e2e`)**
- Writer and reader actors on the real runtime, against the memory store, the memory store with
  scheduled faults, and MinIO (`make test-int`).

**Docs**
- `docs/core.md`: machines, drivers, runtime and the linter.
- `docs/protocols/read.md`: the read protocol.
- Commit protocol 0.2 adds the writer's behavior.
- ADR-002 (sans-I/O core) accepted. ADR-018: readers never list segments (accepted).

### Changed
- `pipberry` and `pipberry-verify` report version 0.0.3.
- New dependency: golang.org/x/tools (the `go/analysis` framework for pipberrylint).
- `make check` runs pipberrylint. `make test-int` also runs the end to end suite.

### Testing
- A ledger machine that does writes, reads, lists and timers gives identical effect logs under
  the scripted driver and the runtime.
- Runtime tests: per-group ordering with interleaved senders, parallel groups, backpressure
  per group and per agent, canceled callers, pool bounds and segment pool isolation, close.
  All pass under `-race`.
- pipberrylint catches planted clock and randomness calls, and a planted `time.Now` in the
  core fails `make pipberrylint`.
- The writer outcome table is covered row by row:
  - lost replies, 500s before and after apply, 503, 409;
  - read-back of our own bytes;
  - higher epoch, same-epoch foreign record, 412 then 404, unreadable record;
  - refusal before and after an ambiguous attempt;
  - backoff bounds;
  - segment collisions and refusals;
  - genesis races;
  - late results and timers.
- Store faults at every put boundary never lose or duplicate a commit.
- Property test: 10,000 random produce streams match the reference model exactly. The streams
  mix accepts, duplicates, gaps, unknown producers and oversize batches, with random batching
  and shuffled completions. Every record passes rule 4, the writer's state equals the model's,
  and every answer matches the chain, record bytes included.
- Mutation checks: breaking read-back, epoch comparison, 409 handling, pipelining, joiners,
  partition order or sequence checks fails a test every time.
- Reader tests:
  - cold start request counts;
  - LIST paging and lag;
  - parallel bound and in-order apply;
  - gaps never fetched;
  - broken chain and foreign cluster halt;
  - golden snapshot boundaries and trimmed offsets;
  - bit flips retried, corrupt blocks never served, block metadata checks;
  - shared reads and cache hits;
  - read-your-acks with no time passing;
  - cached staleness bound and idle refresh;
  - a probe issued before a fresh fetch cannot answer it;
  - long poll wake-up, timeout and cap;
  - idle silence;
  - stale results of abandoned refreshes ignored.
- End to end, on memory, faulty memory and MinIO, all under `-race`:
  - six concurrent producers confirm every ack with a fresh read while tailers long poll, and
    every tailer sees the same gapless log, equal to what was acked;
  - planted orphan segments naming real slots, and a detached record past the head, are never
    served;
  - offset boundaries;
  - a corrupted block is rejected while other partitions serve;
  - a cold reader catches up on 160 batches from four concurrent producers.

## [0.0.2] - 2026-12-12

The storage layer: everything Pipberry asks of an object store, and the evidence that a given
store delivers it. There is still no agent. This release makes the bucket a component we can
test and trust. Total spend: $0. Only MinIO and the in-memory store were touched.

### Added

**Store contract (`internal/store`)**
- `Store` interface with five operations:
  - `Put` creates if absent by default (`If-None-Match: *`). `If-Match` and unconditional
    writes must be asked for explicitly.
  - `Get` supports byte ranges.
  - `Head`.
  - `List` supports start-after and pagination. `ListAll` rejects out-of-order or stuck pages.
  - `Delete`.
- Closed outcome taxonomy: `ok`, `precondition_failed`, `conflict`, `not_found`, `throttled`,
  `transient`, `ambiguous`, `fatal`.
  - Each outcome states what it proves about a write (applied, not applied, maybe applied) and
    whether it is retryable.
  - The zero value is invalid, so an unset result never reads as success.
  - `Classify(status, code)` is the single mapping from HTTP status and S3 error code to
    outcome.
- Keys, prefixes, ranges and conditions are validated before anything is sent.
- Billing classes per operation (A: PUT and LIST, B: GET and HEAD, free: DELETE).
  - An atomic, nil-safe request counter.
  - `Usage` reports class totals in text and JSON.
- Capability profiles (`profiles/*.yaml`) for MinIO, Cloudflare R2 and AWS S3, dated and all
  `not_tested`.
  - Strict YAML parsing and evidence rules: a C1 or C2 violation forces `unsupported`, and
    `supported` needs lab data.
  - A gate refuses unsupported providers without an explicit unsafe flag.
- A guard refuses any overwrite or delete of an authoritative key before it is sent. Only
  `agents/` and hint objects are mutable, and only the collector role may delete.

**Environment (`internal/env`)**
- `Env` bundles a clock (monotonic and wall time), a seeded random source and buggify sites.
- A real system implementation, and a manual one for tests that moves time only when told.

**In-memory store (`internal/store/memory`)**
- A deterministic S3 model: sorted key index, virtual clock, seeded randomness, MD5 ETags and
  SHA-256 verification.
- Five profiles: `s3-strong`, `list-lag`, `stale-get`, `nonatomic-create` and `quorum-skip`.
  The last three break C2, C1, and C1 with C5.
- Fault rules match by operation, key, prefix, call count and time window, plus a hook for
  arbitrary schedules. A rule can:
  - reject a request;
  - apply it and lose the reply;
  - delay its apply (the condition is evaluated when the write lands);
  - corrupt a read.

**Conformance (`internal/storetest`)**
- 44 cases over basic behavior and C1 to C7. They cover:
  - creation races with 8 writers over many trials;
  - quorum loss;
  - read-after-write;
  - guard refusals;
  - LIST order, start-after, pagination and convergence;
  - If-Match races;
  - checksum rejection;
  - every edge of ranged GET.
- `Suite.Run` gives per-case subtests. `Suite.Check` returns a report for tools.
- `Chain` is a protocol-level workload:
  - It writes real segments with intents and commit records, each created exactly once.
  - It retries ambiguous outcomes with identical bytes and settles 412s by reading back.
  - It replays the group from the store alone, using LIST only as a hint plus GET probes,
    with a ranged and SHA-256-checked read of every block.

**S3 adapter (`internal/store/s3`)**
- Built on aws-sdk-go-v2 for MinIO, R2 and AWS S3. Supports path-style addressing, a key
  prefix, static or default-chain credentials and a per-call timeout.
- Writes are always a single attempt, so the SDK can never turn a landed create into a
  misleading 412. Reads retry up to 3 attempts with capped backoff.
- An explicit `x-amz-checksum-sha256` on every PUT, with the SDK's own checksum logic off.
- Ranged GETs are checked against `Content-Range`. A server that ignores the range is sliced
  locally; a wrong range is `fatal`.
- Short bodies, resets, timeouts, cancels and unparseable 2xx responses are `ambiguous`,
  never `ok`.
- Every HTTP attempt is counted by billing class, retries included.
- `Local(endpoint)` lets tests and tools refuse anything that could be billed.
- `EnsureBucket` for local development.

**CLI**
- `pipberry storage check` probes C1 to C7 against a memory profile or a bucket.
  - It prints its projected requests first and removes everything it wrote.
  - It reports per-capability results, failures, a verdict and the requests used; `--json`
    gives the same as JSON.
  - It exits 1 for an incompatible store. A store whose only failures are LIST lag passes with
    a note.
  - Non-local endpoints need `--allow-spend`. Unsupported profiles need `--allow-unsafe`.
    `--dry-run` sends nothing.

**Tooling**
- MinIO in `deploy/docker-compose.yml`, bound to localhost. It pins a maintained community
  rebuild, since upstream MinIO images are no longer published.
- `make minio-up`, `make minio-down` and `make test-int`.
- A CI job runs the integration suite on MinIO on a standard runner.
- `make vet` and lint cover integration-tagged tests.

**Docs**
- `docs/storage.md`: interface, outcomes, memory profiles, adapter behavior and checking a store.
- ADR-015: provider support decided by lab-backed capability profiles (proposed).

### Changed
- `pipberry` and `pipberry-verify` report version 0.0.2.
- New dependencies: aws-sdk-go-v2 (S3 adapter) and go.yaml.in/yaml/v3 (profiles).

### Testing
- Every broken memory profile fails exactly its own conformance cases, and nothing else, across
  seeds. `s3-strong` passes all 44.
- The commit chain survives 200 random fault schedules on the memory store: lost replies, 500s
  before and after apply, 409s, throttling, delayed applies and outages, about 1,200 identical
  retries and 140 read-backs in all. Each schedule leaves exactly one stored copy of every
  record. The replay matches the writer before and after every late write lands.
- The chain catches what it should: stale reads, a corrupted segment read, foreign bytes in a
  slot, and a 412 followed by a 404.
- The adapter is tested against a scripted HTTP server for:
  - every status and error code;
  - connection resets, refused connections, timeouts and canceled contexts;
  - truncated and garbled bodies;
  - ignored, honored and wrong ranges;
  - retry budgets (writes never retried, every attempt counted);
  - conditional headers and checksums on the wire.
- On MinIO:
  - 41 of 44 cases pass; the other 3 need a store that can lose quorum on demand.
  - The adapter's request counter equals an independent count of HTTP requests on the wire.
  - Under a transport that drops a quarter of PUT responses after MinIO applied them, the chain
    stores exactly one copy of every record.
  - `storage check` sends exactly the requests it projected (242 PUT, 48 GET, 9 HEAD,
    62 LIST, 83 DELETE).
- CLI tests show that `storage check` catches every broken profile, refuses bad or billable
  invocations, sends nothing on a dry run and honors the profile gate.
- A property test: no object key is ever another key's directory.

### Found along the way
- MinIO accepts a key that is also another key's directory (`p` beside `p/a`), then silently
  drops keys from LIST. Pipberry's key layout never forms such pairs, and a test keeps it so.
- HEAD errors have no body, so the SDK reports codes like `NotFound` and `Forbidden`
  synthesized from the status.

## [0.0.1] - 2026-12-12

First tagged snapshot: the foundation everything else builds on. Nothing here talks to an
object store yet; this release pins down what correct means and the exact bytes Pipberry
will write.

### Added

**Repository and tooling**
- Go module `github.com/jackeddisciple/pipberry` (Go 1.27) with the full package layout:
  sans-I/O core (`writer`, `reader`, `ownership`, `recovery`, `producer`, `gc`), `format`,
  `env`, `store` (+ `s3`, `memory`), `storetest`, `runtime`, `liveness`, `server`, `sim`,
  `check`, `providerlab`, `bench`, the Go SDK and the `pipberrylint` analyzer.
- `pipberry` CLI entry point with `version` (`--json`) and the command surface stubbed.
- `verifier/` as a separate Go module with its own `pipberry-verify` binary and stable exit
  codes, plus tests that fail if it ever imports the engine or any dependency other than the
  standard library and the AWS SDK.
- Makefile as the single entry point: `check`, `test`, `lint`, `tidy-check`, `fuzz`, `golden`,
  `cover`, `build`, with placeholders for targets of later subsystems. Loops fail correctly
  under GNU Make 3.81 (macOS).
- golangci-lint v2 config (errorlint, exhaustive, gocritic, revive, unparam and more).
- GitHub Actions CI on standard runners: gofmt, vet, lint, tidy, race tests for both modules,
  build, and a fuzz smoke job over every fuzz target.

**Design documents**
- Correctness contract (`docs/correctness.md`): system model, store capabilities C1 to C7,
  guarantees G1 to G9, client-visible results, non-guarantees, safety versus liveness.
- Commit protocol v0.1 (`docs/protocols/commit.md`): key layout, record kinds and validity
  rules, append path, outcome resolution, ownership and fencing, idempotent producers, writer
  states.
- Format specification (`docs/formats.md`) with golden vectors kept in sync by tests.
- ADR template and decisions: ADR-001 Go engine, ADR-003 commit point, ADR-004 epoch fencing
  (proposed), ADR-005 single owner, ADR-007 encodings, ADR-008 offsets at commit,
  ADR-026 TypeScript at the edges, ADR-027 zero required spend (proposed).
- Working rules for contributors and a progress log.

**Formats (`internal/format`)**
- Canonical JSON encoder and parser: RFC 8785 restricted to integers, UTF-16 key ordering,
  minimal escaping, rejection of duplicate keys, floats, out-of-range integers, lone
  surrogates, invalid UTF-8 and excessive nesting. Strict decoding requires a byte-exact
  re-encode.
- Commit records for every kind (`genesis`, `append`, `epoch_change`, `seal`, `trim`) with a
  strict codec, structural validation and clear errors for unsupported versions.
- Segment format v1: header with intents, CRC32C-framed blocks, varint records (null keys,
  headers, timestamp deltas), footer index with per-block SHA-256 and trailing magic.
  Single-block reads verify SHA-256 before decoding. Decoded keys and values alias the input.
- SHA-256 and CRC32C helpers, object key layout (20-digit generations, inverted checkpoint
  keys via nines' complement, hourly segment prefixes) with parsers, ULID attempt IDs and
  UUID producer IDs.

**Reference model (`internal/check/refmodel`)**
- Pure, deterministic model of one commit group: head and hash, epoch, owner, seal state,
  per-partition next offset and log start.
- Enforces every chain validity rule with a specific error: hash links, generations, epochs,
  ownership, seal, unknown partitions, offset contiguity, segment intents and footer matches,
  producer sequences, trim bounds. Rejected records leave the state untouched.
- Producer table with a dedup window of 5 batches, DUPLICATE answers with original offsets,
  out-of-window duplicates, out-of-order and unknown-producer verdicts, and 7-day expiry
  measured in commit time.

### Testing
- Unit and table tests for every package, record kind and rejection path.
- Property tests (rapid): canonical JSON, key ordering, ULID ordering, commit and segment
  round trips, random valid chains checked against an independent shadow model, random
  single-rule violations rejected with their exact error, deterministic replay.
- Fuzz targets for every decoder: canonical JSON, commit records, segments, blocks, segment
  headers, record payloads and object keys. Each requires decode then re-encode to reproduce
  the input. All clean over 13 minutes and about 61 million executions.
- Exhaustive corruption tests: every truncation and every single-bit flip of a segment is
  detected.
- Golden snapshot under `testdata/formats/snapshot`: a six-record chain using every record
  kind plus the segment it references, laid out as bucket keys, checked byte for byte and
  against the vectors printed in the docs.
- End-to-end bucket replay: real segments and commit records written with create-if-absent,
  replayed from the bucket alone to the writer's exact state; orphaned segments can never be
  committed; corruption in the chain or in a referenced segment stops replay.

[0.2.0]: https://github.com/jackeddisciple/pipberry/compare/v0.1.9...v0.2.0
[0.1.9]: https://github.com/jackeddisciple/pipberry/compare/v0.1.8...v0.1.9
[0.1.8]: https://github.com/jackeddisciple/pipberry/compare/v0.1.7...v0.1.8
[0.1.7]: https://github.com/jackeddisciple/pipberry/compare/v0.1.6...v0.1.7
[0.1.6]: https://github.com/jackeddisciple/pipberry/compare/v0.1.5...v0.1.6
[0.1.5]: https://github.com/jackeddisciple/pipberry/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/jackeddisciple/pipberry/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/jackeddisciple/pipberry/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/jackeddisciple/pipberry/compare/v0.1.0...v0.1.2
[0.1.0]: https://github.com/jackeddisciple/pipberry/compare/v0.0.9...v0.1.0
[0.0.9]: https://github.com/jackeddisciple/pipberry/compare/v0.0.8...v0.0.9
[0.0.8]: https://github.com/jackeddisciple/pipberry/compare/v0.0.7...v0.0.8
[0.0.7]: https://github.com/jackeddisciple/pipberry/compare/v0.0.6...v0.0.7
[0.0.6]: https://github.com/jackeddisciple/pipberry/compare/v0.0.5...v0.0.6
[0.0.5]: https://github.com/jackeddisciple/pipberry/compare/v0.0.4...v0.0.5
[0.0.4]: https://github.com/jackeddisciple/pipberry/compare/v0.0.3...v0.0.4
[0.0.3]: https://github.com/jackeddisciple/pipberry/compare/v0.0.2...v0.0.3
[0.0.2]: https://github.com/jackeddisciple/pipberry/compare/v0.0.1...v0.0.2
[0.0.1]: https://github.com/jackeddisciple/pipberry/releases/tag/v0.0.1
