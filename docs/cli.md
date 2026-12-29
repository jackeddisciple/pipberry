# CLI

```
pipberry dev [--minio] [--listen 127.0.0.1:9090] [--allow-origin o]  one-process agent, in memory or on local MinIO
pipberry server start --config pipberry.yaml          run an agent
pipberry topic create|describe|list|alter             manage topics
pipberry produce <topic> --file events.jsonl          produce JSON lines
pipberry consume <topic> --partition 0 --from beginning [--fresh] [--follow]
pipberry consume <topic> --group g [--member m]       resume a consumer group and commit
pipberry group show <group> <topic> [p]               offsets, lag and who committed
pipberry group commit <group> <topic> <p> <offset|beginning|end> [--if-generation n]
pipberry partition describe <topic> <p>               owner, epoch, head, offsets, checkpoint
pipberry partition takeover <topic> <p> [--agent id]  claim the group with an epoch change
pipberry partition handoff <topic> <p> --to id [--force]  drain and seal for a successor
pipberry status                                       every agent and every partition
pipberry bench cost [--partitions n] [--cg-size n] [--flush d] [--table] [--kafka]  what a workload costs a month
pipberry bench run <plan>... [--config f] [--out d] [--only text] [--runs n] [--measure d] [--allow-spend]
pipberry bench report [<results>...] [--plans d] [--doc f] [--check]
pipberry bench soak [--duration 24h] [--config f] [--seed n] [--out f] [--logs d]  hours of load and trouble
pipberry bench soak report <result> [--doc f] [--check]
pipberry budget show|set|reset [--provider p] [--bucket b]  what paid stores were sent this month
pipberry storage check [--config f | --memory p]      probe C1 to C7 and print a verdict
pipberry storage policy <role> [--config f] [--collector arn]  what to tell MinIO or AWS a role may do
pipberry storage credentials <role> [--config f] [--ttl d]  the same for R2, signed on the spot
pipberry storage rights <role> [--config f] [--allow-spend]  what these credentials are good for
pipberry provider suites                              the lab's suites and what each one sends
pipberry provider test --profile p --bucket b [--dry-run] [--allow-spend usd] [--out f]
pipberry provider report <results>... [--doc f] [--profiles d] [--check]
pipberry debug chain <cg> [--from g] [--config f | --dir d]
pipberry debug recover <cg> [--parallel n] [--timeout d] [--config f | --dir d]
pipberry sim scenarios                                the simulation scenario catalog
pipberry sim run --scenario id | --file f [--seed n] [--latency p] [--cg-size n] [--trace] [--dump d]
pipberry sim run --scenario id|all --seeds n [--from n] [--parallel n]
pipberry sim campaign --scenario id|all | --file f --seeds n [--shard i/n] [--plant p]
                      [--latency p] [--cg-size n] [--bundles d] [--report f] [--verify n]
pipberry sim report <dir> [--doc f] [--check]
pipberry sim replay --bundle d [--mode seed|decisions] [--allow-build-mismatch] [--trace]
pipberry sim replay --corpus d
pipberry sim minimize <bundle> [--out d] [--runs n]
pipberry sim zoo [--bugs zoo|all|id,...] [--trials n] [--out d] [--doc f]
pipberry sim inspect <bundle> [--html] [--all] [--lane a,b]
pipberry sim diff <bundle> [<bundle or trace>] [--without-plant] [--html] [--all] [--lane a,b]
pipberry gc run [--dry-run] [--grace d] [--parallel n] [--every d [--listen a]] [--config f | --dir d]
pipberry token new <name> --allow produce,consume,admin,metrics [--topics a,b.*] [--open n]
    [--calls 20/s,10000/day] [--write 1MiB/s,1GiB/day] [--read 4MiB/s]
pipberry verify <target> | --config f [--quick|--deep|--deep-sample 1%] [--json]
pipberry version
```

Client commands find the agent through `--server` or `PIPBERRY_SERVER` (default
`http://localhost:9090`; several URLs may be comma separated) and send `--token` or
`PIPBERRY_TOKEN`. For `https` URLs `--ca-file` names the CA to trust, and `--cert-file` with
`--key-file` the certificate to show (`PIPBERRY_CA_FILE`, `PIPBERRY_CERT_FILE`,
`PIPBERRY_KEY_FILE`). `--json` gives machine-readable output everywhere. Exit status is 0 on
success, 1 on failure and 2 on a usage error. `verify` has [its own](#verify), and so does
[`provider test`](provider-lab.md#suites).

## Produce and consume

`produce` reads one JSON object per line and checks every line, including any partition it
names against the topic, before sending anything:

```json
{"key": "order-42", "value": {"qty": 1}, "headers": {"source": "web"}, "partition": 0}
```

A string value is sent as is, any other JSON as compact JSON. Keyed records go to
`fnv1a32(key) % partitions`, unkeyed ones round robin, unless the line or `--partition` names
one. `consume` prints `offset<TAB>key<TAB>value` per record (`--json` adds timestamps and
headers) and stops at the end unless `--follow` is set.

## Consumer groups

`consume --group` starts at the group's offset and commits what it printed every 5 s and when it
stops, also on an interrupt. `group show` prints each partition's offset, the end of the log, the
lag between them, how many commits the group made and by whom the last one was. `group commit`
sets an offset by hand, to replay or skip records: stop the group's members first, the next
commit of one that still runs is refused. With `--if-generation` it commits only on top of the
commit you saw.

## Several agents

Agents that share a bucket and a cluster name form a cluster; there is nothing else to set up.
Give each its own `server.agent_id`, and keep it over restarts. If others cannot reach an agent
at its listen address, set `server.advertise_url`. One that is stopped with an interrupt hands
its groups over before it exits, for up to 10 s. One that is killed is replaced once its
heartbeat has not changed for `liveness.lease_timeout`.

Heartbeats and listings are requests too: about 60,000 class A a day for each agent with the
defaults. On a store that bills, an agent stops once it has sent `budget.per_run_class_a`.

## Moving ownership

One agent in `--server` is enough, the others are found through it. `partition takeover` makes
the agent named by `--agent` (default: the first URL) claim the partition's commit group; the
old owner stops at its next commit or idle probe. `partition handoff` finds the owner, lets it
commit what it accepted and seal the group for `--to`, which takes over on its next request.
Within 30 s of becoming owner a handoff needs `--force`. Both move the whole commit group. If the
successor is not up, the group goes to whom it belongs among the agents that are, within 5 s.

## Configuration

`pipberry.yaml` ([example](../examples/pipberry.yaml)) sets the cluster, storage, server,
write, read and liveness settings. Unknown keys are errors. Sizes are written `4MiB` or `1GB`,
durations `50ms`. Any key can be overridden as `PIPBERRY_<SECTION>_<KEY>`, for example
`PIPBERRY_WRITE_MAX_BATCH_DELAY=10ms`. Credentials come from `PIPBERRY_S3_ACCESS_KEY` and
`PIPBERRY_S3_SECRET_KEY` or the AWS credential chain, never the file.

Everything that sends requests refuses a non-local endpoint unless `--allow-spend` is given, and
then keeps to the [budget](#budget). `server start` and `debug` also refuse a provider whose
capability profile says unsupported unless `--allow-unsafe` is given.
`storage.profile` names a built-in profile (`minio`, `cloudflare-r2`, `aws-s3`) or a file.

## debug chain

Reads a group's commit records straight from the bucket, replays them from generation 1 with
the readers' checks and prints one line per record. A broken link stops the listing at the
record that breaks it. `--dir` reads a snapshot directory, such as
`testdata/formats/snapshot`.

## debug recover

Runs the [recovery](protocols/recovery.md) an agent runs before it serves a group and prints
what it rebuilt: head, epoch, owner and each partition's next offset and log start. It also
prints whether the hint was used and how many LISTs, GETs and probes it took, which is what
a cold start costs. A record that breaks the chain halts it with exit status 1, after printing
what was rebuilt before it. It writes nothing. `--parallel` caps record GETs in flight
(default 32). Recovery retries a failing store for as long as it takes, so `--timeout`
(default 1m) bounds the wait. With `--dir` the cluster ID comes from the snapshot's
`cluster.json`.

```
$ pipberry debug recover orders.g0 --dir testdata/formats/snapshot
group       orders.g0
head        6
epoch       3
owner       agent-c
sealed      false
partition   orders/0 next 2, log start 1
hint        used, head at least 6
checkpoint  none
requests    1 lists, 7 gets, 1 probes
applied     6 records
```

## gc run

Runs one [garbage collection](protocols/retention.md) and prints a line for every segment that
goes or that stays without being live, and why, then a summary. In a cluster created with
`gc.prune_chain` it then [prunes](protocols/retention.md#pruning) old commit records and
checkpoints, with a line for every log that loses some or that has to stay whole. `--dry-run`
deletes nothing and also works on a snapshot with `--dir`. `--grace` replaces `gc.grace` (24 h) for one run,
`--parallel` caps requests at once (default 32) and the run keeps to the `budget` of the config.
`--json` prints one object per line, the report last. Exit status is 1 when the run ended early
or a delete failed; running it again is always safe. A bucket that holds another cluster than the
config names is refused.

With `--every 1h` it stays up and runs that often. `--listen` then serves its
[metrics](operations/metrics.md#garbage). A run that fails leaves its work to the next.

Its keys come from `PIPBERRY_GC_ACCESS_KEY` and `PIPBERRY_GC_SECRET_KEY`, or else from the
agents' variables.

```
$ pipberry gc run --config pipberry.yaml
deleted seg/2026/12/23/16/gc-1-1-01MAHTMRKA2SA1JM6KHZXJCAWZ.seg (909B), trimmed
deleted seg/2026/12/23/16/gc-1-1-01MAHTMRGA9KE3Z1MQ3M5F1PTR.seg (909B), trimmed
groups    1
kept      1 (909B) live, 0 (0) open slot, 0 (0) unreadable
deleted   0 (0) orphans, 2 (1818B) trimmed
uploads   0 abandoned, 0 younger than a day
requests  3 lists, 14 gets, 2 deletes
```

## bench cost

Works out what a workload sends and what a month of it costs, from the [cost model](cost.md) and the
prices in the provider profiles. It sends nothing. The knobs come from `--config` or the defaults,
`--provider` picks profiles, `--table` compares flush intervals with group sizes, and `--kafka` adds
machines, disks and network [next to what Kafka needs](cost.md#next-to-kafka).

```
$ pipberry bench cost --partitions 64 --cg-size 16 --flush 250ms --layout shared --rate 1MiB --retention 24h
workload    1 agent, 64 busy partitions in 4 groups, a flush every 250ms, shared segments
a second    20.9 PUT, 0.2 LIST, 0 GET
a month     54,732,672 class A and 0 class B requests, 90.6 GB stored

a month on          requests      storage        total      per GiB
aws-s3               $273.66        $2.08      $275.75      $0.1081
cloudflare-r2        $241.80        $1.49      $243.29      $0.0973
```

## budget

Requests to a store that is not local are counted by calendar month (UTC), provider and
bucket in `~/.pipberry/budget.json` (`PIPBERRY_BUDGET_FILE` names another file).

- `budget show [--provider p]` prints what was sent, the limit and what is left.
- `budget set --provider p --class-a n --class-b n` sets the monthly limit over all buckets
  of a provider. Without one it is the free tier in the provider's profile;
  `--from-profile` goes back to that.
- `budget set --provider p --bucket b --used-class-a n --used-class-b n` corrects what a
  bucket was sent. Do this for requests the ledger cannot know of: another machine, another
  program, or a version before this one.
- `budget reset --provider p [--bucket b]` forgets this month, `--all` starts the file over.

Every run on such a store prints its caps first, the least of these:

- `budget.per_run_class_a` and `budget.per_run_class_b`, 0 for no cap,
- what is left of the month,
- what `budget.max_spend_usd` pays for beyond the free tier. The default of 0 stays inside it.

`server start`, `storage check` and `provider test` also print what they expect to send, and refuse
to start if that does not fit. Local stores are not counted. `budget.enabled: true` gives them the
per-run caps, `false` turns the budget off everywhere. An agent that runs out accepts no more
appends, settles those it has and answers `UNAVAILABLE` with a reason that starts with
`BUDGET_EXHAUSTED`.

Requests are written down in blocks before they are sent, and what was not used is given
back at the end. A process that is killed leaves up to 100 class A and 1,000 class B
requests, plus its reserve, booked too many. A ledger that cannot be read stops everything
that would add to it.

## sim

Runs the [deterministic simulator](simulation.md): real writers and readers on simulated
agents, store, network and clocks, all driven by one seed. `sim run` on one seed prints what
happened and the trace hash that names the run; the same seed always gives the same hash.
`--trace` prints every line of it, and `--dump` writes the final bucket as a snapshot
directory for `verify`, `debug chain --dir` and `debug recover --dir`. `--seeds` sweeps a range in
parallel and prints each seed that broke an invariant, which `--seed` then replays exactly.
A failing run is written as a [bundle](formats.md#failure-bundles) under `--bundles`, which is
`sim-out/bundles` unless you say otherwise, and an empty value writes none. `--plant` turns on a
known bug. `--latency minio` makes the store as fast as the provider lab
[measured it](simulation.md#measured-latency), and `--cg-size 16` puts 16 partitions in every
[commit group](simulation.md#group-sizes). Exit status is 1 when any run broke an invariant or its
history could not be checked within budget.

```
$ pipberry sim run --scenario SC-01 --seed 7
scenario    SC-01 single-writer-happy-path
seed        7
trace       71bbf5ccf1243181f3092090ae4f51c0373f0e2634f12d832f6612417a0a5178
events      1077 over 14.459s virtual
batches     42 acked, 0 unknown of 42
reads       183 records
history     55 operations, 13 cached reads, 0 stale
store       122 requests, 0 faulted
takeovers   0
result      ok
```

`--file` runs a scenario YAML file of your own instead of the catalog.

`sim campaign` spreads `--seeds` round robin over the scenarios and runs them on every core.
`--shard i/n` runs every n-th seed, so n machines cover one campaign between them. The
summary gives throughput per core, a digest over every run's trace hash (equal digests mean
equal campaigns, whatever the parallelism) and the fault mixes that failed; `--report` writes
it all as JSON with the machine it ran on. `--bundles` and `--plant` work as for `sim run`,
with at most `--max-bundles` written (default 20). `--double` runs the seeds twice, under GOMAXPROCS 1 and every core, and fails
on any difference; `--expect-digest` fails unless the digest equals one from another run.
`--verify n` hands the bucket of every n-th seed of each scenario to a deep audit, and what it
finds fails the campaign with the commands that show it again.

```
$ pipberry sim campaign --scenario all --seeds 2000
SC-01 single-writer-happy-path      143 seeds, 0 failed, 218945 events, 0 faults, 0 takeovers
…
campaign    2000 seeds, shard 1/1, 0 failed in 16.8s on darwin/arm64 with 8 workers
throughput  893 seeds/min/core, 47338 events/s/core
digest      12ac195e9e87d1e3a8665a587525ef8806f3a25c10815928b3716a1dd65d5916
```

`sim report <dir>` makes a page of the reports in `<dir>/<version>/`: what each campaign ran, what it
went through and the commands that have to give the same digests again. That is
[evidence/campaigns.md](evidence/campaigns.md).

`sim replay --bundle` reruns a bundle by its seed or its decision log and checks it: the
same violation (or a clean run, for a fixed bug) and, on the same build, the same trace
hash. A bundle from another build is refused unless `--allow-build-mismatch`.
`--corpus` replays every bundle under a directory, as CI does with `testdata/corpus`.

`sim minimize <bundle>` shrinks the run a bundle holds while the same invariant still breaks,
and writes the small one as a bundle under `--out` (default `sim-out/bundles`). `--runs` caps
the reruns (default 2,000), and the result does not depend on `--parallel`. `--note` puts a note
in its manifest. Exit status is 1 when this build no longer shows the violation.

```
$ pipberry sim minimize testdata/corpus/sc11-0x35-340af9861e16
                before      after
events            4894         59
faults              13          1
nodes               12          2
virtual        18.426s      587ms
reruns      427 of 2000 in 125ms
violation   INV-10 at event 59: seg/2026/01/01/00/agent-a-1-01KDVDNA3Y0BP4CDH6T0EV7C8K.seg deleted while its intent (orders.g0, 2) was open
bundle      sim-out/bundles/sc11-0x35-dcd4312858ca
```

`sim zoo` turns on each of the twelve bugs of the [zoo](evidence/bug-zoo.md) in the scenario meant
to provoke it and counts the seeds until it is caught, `--trials` times over (default 25). It
prints the median and minimizes the first failure into `--out` (default `sim-out/zoo`), under the
name of the bug.
`--bugs all` adds the other planted bugs, and `--doc` writes the page. Most need a build with
`-tags planted`, as `make zoo` makes. Exit status is 1 when a median is above `--limit`.

`sim inspect <bundle>` prints a bundle's trace as a timeline with a lane per agent, client and
the store. `--all` adds reads of the store, messages and machine steps, `--lane a,b` keeps some
lanes, and `--from` and `--until` take virtual times such as `1.5s`.

`--html` writes a page to stdout that needs no network and no other file. It has the timeline and the
entries, what led to each and what it led to, filters and a search. Routine entries are in it too,
hidden until asked for unless `--all` was given. `?` shows its keys, and the address keeps the chosen
entry, so a link can point at one.

`sim diff <bundle> [<bundle or trace>]` aligns two runs and shows what only one of them has, with
the same filters, and with `--html` both of them side by side. With one bundle it compares the
recorded run with a replay by this build, or, with `--without-plant`, with the same schedule and none
of its planted bug. Exit status is 0 whether or not they differ.

## provider

`provider test` runs the [provider lab](provider-lab.md) on a bucket or an in-memory store, and
`provider report` turns its raw results into the matrix and the profiles.

```
$ pipberry provider test --memory s3-strong --suites PL-01,PL-04 --trials 200
$ pipberry provider report docs/evidence/providers
```

## verify

Audits a bucket or snapshot from storage alone by running [`pipberry-verify`](verifier.md), which
`make build` puts next to `pipberry`. The target is a snapshot directory, a `.tar` or `.tar.gz`,
`-` for a tar on standard input, `s3://bucket/prefix`, or whatever `--config` names. All flags are
the verifier's: `pipberry verify --help` lists them and `pipberry verify checks` the rules. Exit
status is 0 without errors, 1 with errors, 2 with warnings under `--strict`, and 3 when the audit
could not run or finish.

```
$ pipberry verify testdata/formats/snapshot --deep
target    testdata/formats/snapshot
mode      deep, cluster c-golden
checked   1 group, 6 records, 2 checkpoints, 1 topic, 1 consumer offset chain
segments  1 of 1 read, 5.265 KiB in all
took      3ms for 16 reads, 5333/s
result    ok
```
