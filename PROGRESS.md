# Progress

## Current
Version: 0.2.0
Since then, on the site: the top of the front page is centered with its picture below, and the berry of the logo
goes over the heading and into the bucket (`web/site/src/home/pip.ts`). What moves does so once when somebody
scrolls to it, and again for a pointer (`home/live.ts`). The numbers go by without end, with the berry walking
over them (`home/strip.ts`), and it plays along in the race for a slot, the shared upload, the restart and the
planted bugs, each time in another way. The two pictures below the heading take about a third more time.
Spend to date: $0
Next: a playground that is open to everybody, which needs a machine that stays up, and the provider lab on
AWS S3.

## 0.2.0 (2026-12-29)
Shipped: a TypeScript SDK (`sdk/ts`, the package `@pipberry/client`) with producers, consumers, groups,
topics and takeovers, made of web standards alone so that it runs in Node, browsers, Bun, Deno and Workers; the
simulated agents of the vectors as a program that SDKs in any language can talk to, and real ones with a kill
switch (`sdk/conformance/cmd/agents`); agents that let web pages in (`internal/server/cors.go`); what led to
each line of a trace (`internal/inspect/cause.go`), a page to step through a run and two runs side by side
(`web/inspector`, its bundle committed under `internal/inspect/web/dist`), `sim diff --without-plant`; limits
of a token by topic, calls and bytes (`internal/server/limits.go`), and SDKs that wait when an agent says so;
a playground for strangers (`deploy/playground`), whose days are clusters that MinIO throws away; the site
knows all of it, and says how full an open playground is once `docs/playground.md` names one. npm has the
client since the same day: `npm.yml` sent it there with provenance and without a token.
Fixed, found on the way: the Go SDK kept one commit in doubt per group, so after two unknown outcomes in a
row it took its own commit for somebody else's (`sdk/go/offsets.go`); it called records unknown that no agent
had taken in when a producer was closed; on Linux a test waited for a workerd that nobody owned any more; the
page of the playground gave up a token it had just got if the browser keeps nothing for it.
Decisions: ADR-028 (one page carries a run and its viewer, Go decides and the page shows), ADR-046 (each
agent counts for itself, and a refusal over a limit is an answer: nothing was written), ADR-047 (a day of the
playground is a cluster, and the store throws it away). What the simulator writes did not change, so every
bundle still replays by its hash.
New dependencies: `@bufbuild/protobuf`, `@connectrpc/connect` and `@connectrpc/connect-web` for the SDK, the
runtime of its generated code and the protocol of the agents. For building and testing alone
`@bufbuild/protoc-gen-es`, which makes that code, esbuild, which bundles the viewer and measures the SDK, and
playwright-core and axe-core, which the site had already. cloudflared, as a container, for whoever opens a
playground to others. Nothing new in Go.
Numbers: 1,175,000 new seeds on GitHub's runners, 8.3 billion events, 116 million store faults, 6.3 million
takeovers, no broken invariant, and nothing found in 61,843 audited buckets; 24 fuzz targets for ten minutes
each without a crash; 29 vectors in nine runtimes; the client writes 470,000 to 560,000 records of 100 bytes a
second to one agent in memory on this laptop and reads 1.1 to 1.28 million, and is 47 KB minified and gzipped;
a page of a minimized run is about 35 KB, that of the longest kept run with its 34,473 entries 0.8 MB; 15,514
links on 176 pages of the site, none broken.
Requests used: in-memory store and MinIO only.
Open issues: no playground is open to everybody; what a token has used up is counted by each agent for
itself and from zero after a restart; AWS S3 is still untested; `bench_reads` failed once on a laptop that
ran everything else at the same time (6.75 bytes read per byte asked for, 1.86 as a rule), not since, and
nothing it measures has changed since 0.1.9.

## 0.1.9 (2026-12-28)
Shipped: releases made by a workflow from a tag (`.goreleaser.yaml`, `.github/workflows/release.yml`):
archives for four platforms with both programs, SBOMs, checksums and an image signed without a key,
bottles and a formula for the tap (`scripts/formula.sh`), the same bytes for the same commit; the README's
commands run on machines that never saw Pipberry (`scripts/install-check.sh`, `install.yml`) and in a fresh
clone (`scripts/reproduce-check.sh`, `make bench-quick`); a site made of `docs` with a front page of its own
(`web/site`, Astro and Starlight, `make web`, `make web-use`), every link followed when it is built; a table
from each guarantee to its tests (`docs/evidence/traceability.md`); the specification at version 1.0, with a
lock on its pages and its numbers held to the code (`internal/evidence/spec_test.go`, `docs/spec.sum`);
campaign evidence with fault coverage (`pipberry sim report`, `make campaign-evidence`); the smallest
counterexample of every planted bug in `testdata/zoo`, drawn on the site next to the six real ones; a page
of known limits, a post, a demo that is a recording of a script (`scripts/demo.sh`); numbers in the README,
the limits and the post are held to the pages they link to (`internal/evidence/claims_test.go`);
the notes of all releases in `docs/releases`, which the site shows and GitHub gets
(`scripts/release-notes.sh`); CONTRIBUTING, a security policy and issue forms.
Fixed, found on the way: a run that broke INV-11 or INV-12 had another trace hash in every process, as
go-cmp words its diffs by the second it started in (`internal/check/refmodel/diff.go` says it itself now, and
`pipberrylint` keeps go-cmp out); six sentences of the contract and the protocols that the code had outgrown;
a quarter of the quickstarts failed when pasted at once, as the client asked before the agent listened.
Decisions: ADR-044 (the name stays), ADR-045 (what version 1.0 of the specification means). On the site
nothing moves until somebody points at it, and what was measured is read from the evidence when it is built.
The photo finish on it is a run of SC-05 that `internal/evidence/finish_test.go` repeats. A Mac takes
`relay.ts` and `Relay.tsx` for one file and the compiler then checks only one of them, so no two sources
in a folder may share a name (`web/site/tests/names.test.ts`).
New dependencies, all of them of the site alone: React and Motion for what moves, Hugeicons for the icons,
asciinema-player for the recording, sharp for icons and posters; for its tests and films playwright-core,
which drives the Chrome that is there, and axe-core, which finds what a keyboard or a screen reader cannot
use. Nothing new in Go.
Numbers: 1,175,000 new seeds on GitHub's runners (a million of the swarm, 100,000 spread over every
scenario, 25,000 each with one, four and sixteen partitions in a group), 8.3 billion events, 116 million
store faults, 6.3 million takeovers, no broken invariant, and nothing found in 61,843 audited buckets; 24
fuzz targets for ten minutes each without a crash; 14,003 links on 136 pages of the site, none broken.
Requests used: in-memory store and MinIO only.
Open issues: AWS S3 is still untested.

## 0.1.8 (2026-12-27)
Shipped: metrics for every stage of an append, every commit, group, fetch and store request, and for
a collector that stays up (`gc run --every --listen`); JSON logs in which an attempt ID leads from an
error to its requests (`internal/server/logs.go`); OpenTelemetry spans made afterwards from what
writers tell (`internal/server/traces.go`); fourteen alerts tested with promtool, runbooks and a
Grafana dashboard, with a Compose profile for all three (`make observe-up`); TLS with client
certificates and renewal, for the API, the metrics and between agents (`internal/server/tls.go`);
named tokens with scopes, hashed in their file (`pipberry token new`); policies for each role on MinIO
and AWS and temporary credentials for R2 (`deploy/policies`, `internal/roles`, `pipberry storage
policy|credentials|rights`), with what each store enforces in its profile; fuzz targets for the API
and the tokens file, all targets on four machines every night, govulncheck in CI; a soak
(`internal/soak`, `pipberry bench soak`, `make soak`) with a judge that checks every record in bounded
memory.
Fixed, found on the way: nothing started with `AWS_CA_BUNDLE` set; the SDK never found an agent that
came back at another address; an alert's log line could carry the records of an inline commit;
requests for credentials were billed as store requests; the module sums of `bench/kafka`. Two that
only real stores show: the AWS SDK keeps its signing key per access key ID, which R2's temporary
credentials never change, so renewed ones were refused (`internal/store/s3/credentials.go`), and MinIO
lists objects twice in a row now and then under load, which the verifier took for missing records.
And one that only hours show: an agent kept the index of every log it ever read. It forgets those that
others serve now (`internal/server/rest.go`), and readers in the swarm forget at random (`reader.rest`).
The last campaign found a false alarm in two of a million seeds: a pruner judged what another run had
left behind by its own `--parallel`. In the same campaign the fuzzer sent a long poll that nobody
waited for, and the agent called that an unknown error of its own.
Changed after a first soak, stopped after ten hours and 3.4 million appends: none was lost, but the
memory of an agent went up by a tenth. Each batch had an index entry of 213 to 314 bytes in several
pieces; they are 128 bytes now, in chunks without pointers (`internal/core/reader/index.go`). And the
read cache outgrew its limit, as a Go map splits over and over if its keys come and go, and never
shrinks. It has chains of its own now, which take the same for every block
(`internal/core/reader/cache.go`). Heap profiles of a cluster at twenty times the pace showed the map
when a second soak was three hours in, which was stopped for the fix, and two more things to do better:
gzip for answers of a few bytes, and a tree of JSON built three times for every checkpoint, which made
loading a log twice as slow (`internal/format/canonical.go`). The soak that counts ran with all of that.
Fixed before release: a client without a certificate often heard only that its connection failed, as
TLS 1.3 refuses after the handshake (found by the race detector's timing); Go 1.27.4 has two holes in
`net/http` that agents could be hit by, and the new check found them on its first run in CI, so all
modules ask for 1.27.5; tokens were looked at only after up to 16 MiB of a request had been read; the
first refusal after credentials ran out halted every group with load on it.
Fixed in the soak before it counted: its last readers got their answers from the agents' memory, so
damage in the bucket stayed unseen; now all agents are killed first and new ones read it all again.
Decisions: ADR-042 (telemetry is made of what writers tell, the core knows nothing of it); ADR-043
(stores hold roles where they can, and profiles say where they cannot). Limits of the soak, set before
its first run: no finding at all, 0.1% of appends failing for good, 10% more memory in the last hour
than in the second.
Numbers: 24 hours on one laptop with MinIO, 7,856,531 appends of which none failed, through 287
troubles (71 kills, 24 rolling restarts, 48 with lost replies, 48 with late requests, 48 with
somebody cut off, 24 with a slow store, 24 without a store); 184 takeovers, 281 handoffs, 93 commits
fenced, 142 found by reading back; p50 364.5ms, p99 1.44s, slowest 31.3s; the agent that was never
restarted had 233 MiB in its second hour and 238 in its last. The integration tests pass on a MinIO
that encrypts every object, too.
Requests used: in-memory store and MinIO, and 5,312 on Cloudflare R2 (1,301 class A, 4,011 class B),
all inside the free tier with allow spend at 0.
Open issues: what AWS holds a role to is from its documentation, as nobody has tried it there;
scopes are for the whole cluster, not for single topics; consumer offset chains are neither
checkpointed away nor pruned; keys that the store really refuses halt a group until its agent is
restarted; the index of a log is in memory as a whole, so an agent's memory follows the batches kept.

## 0.1.7 (2026-12-25)
Shipped: a cost model (`internal/bench/cost`, `pipberry bench cost`) that counted requests agree with;
a ledger and a guard for stores that bill (`internal/budget`, `pipberry budget`); `GET /metrics` with
requests by purpose, the bill so far, the cache and the process; commit groups above one partition;
commit format 2 and checkpoint format 3 for small batches inside the record; one segment for all
groups of an agent (`internal/core/packer`); one read cache per agent; a benchmark harness
(`internal/bench`, `pipberry bench run|report`, `bench/plans`) that starts agents as processes, puts
them under open loop load, kills them, loses replies on them and starts them on long logs; the same
load on Kafka (`bench/kafka`); raw results with the report and charts made from them; every scenario
at 1, 4 and 16 partitions a group in CI; two more planted bugs and six more kinds of damage.
Fixed, found by measuring: a batch stayed in memory until its commit deadline, a minute, since 0.0.5;
a consumer paid a GET for each append of a flush, now one for all that lie side by side; for the
region `auto` the AWS SDK compiled its regular expressions in every request (`s3/endpoint.go`);
a checkpoint grew with the appends since the last one, 34 MB for five minutes of 400 a second, and is
now due after 16,384 of them too (`CheckpointBlocks`, ADR-012 amended);
a crash took up to 18 s to be noticed at a lease of 10; the SDK closed and opened connections for
every flush above 64 requests at once; on Linux a process reported the peak memory of the one that
started it.
Fixed, from the nightly run of 0.1.6 (4 of 100,000 SC-14 seeds) and what was next to it: false alarms
on pruned logs after a refused listing, a slow or damaged read-back and a second pruning run.
Fixed in the tests: two sweeps asked for more than their few seeds under the race detector can show,
a deadline ran while the verifier was still being built, and the minimizer got stuck on one planted
bug; it starts over now and keeps a client of each kind (ADR-034, amended). A benchmark run waited
forever once all brokers were gone, and now gives up on answers after two minutes. A server's port
could go to somebody else before it was up (`internal/freeport`), two benchmark tests asked for more
than a slow machine does under the race detector, and one of four nightly shards got all the audits.
Decisions: ADR-006 and ADR-016 accepted; ADR-040 (groups share segments); ADR-041 (a flush every
250 ms, groups of one partition); ADR-012, ADR-027 and ADR-035 amended. Checkpoints stay JSON.
Numbers: on one laptop with everything on it, 1,000 appends of 1 KiB a second at p50 139 and p99
262 ms with a flush every 250 ms, 33 and 58 ms every 50 ms, on three Kafka brokers at 0.9 and 2.0;
one agent takes 339 MiB/s at most, with 2 cores and 764 MiB, one group 174; takeover in 10.7 s, at
most 11.6, at a lease of 10; 463 ms (p99 496) from the start of a process to a commit on a log of
1,000,000; requests within 1% of the model at 1,000 appends a second and within 3% at 50 to 200
MiB/s, but fewer wherever the store takes longer than a flush interval; none of 1,134,624 appends
failed through 57 crashes, and four more such runs were kept and audited: all 162,689 appends are in
their logs once, without a gap. On R2 over a home connection p50 1.8 and p99 3.7 s. 28 of 28 planted
bugs caught within a median of 10 seeds; 71 kinds of damage named; 90,000 new seeds of SC-05, SC-06,
SC-07 and SC-14 clean. 1,075,000 more swarm seeds on GitHub's runners (7.8 billion events, 114 million
faults, 6 million takeovers, 56,580 buckets audited) had one alarm, and that was a false one: a record
whose delete got lost looked to a campaign like one that should not be there.
Requests used: R2 15,195 class A, 3,487 class B and 10,844 deletes, two discarded runs included, all
of it free.
Open issues: everything was measured on one laptop, Kafka too, and only the targets and the providers
got five minutes a run; R2 was measured over a home connection only, AWS S3 not at all; an agent that
starts opens all groups it is asked for at once and takes about 30 MiB for each whose newest
checkpoint is full, 373 MiB with 12; a reader keeps 328 bytes in memory for every append that is not
trimmed yet; a group uploads one segment at a time; the groups of a new topic all start on the agent
that created it and spread only after `min_dwell`; few groups spread unevenly, the busiest of 8
agents gets 5 of 24; an agent reads a request before it looks at its buffers, so many large appends
at once take more memory than `write.agent_buffer` says.

## 0.1.6 (2026-12-24)
Shipped: retention by age and size, enforced by each group's owner (`internal/server/retention.go`);
readers that start from checkpoints (`internal/core/manifest`, checkpoint format 2); SDK consumers
that skip or fail when retention gets ahead of them; the collector as a machine of its own
(`internal/core/gc`, `internal/collect`) behind `pipberry gc run`, with keys that cannot write, a dry
run, policies tested on MinIO and aborted multipart uploads; opt-in pruning of commit records and
checkpoints (`cluster.json` format 2), known to recovery, readers, writers, the verifier and `debug
chain`; SC-15, three planted bugs and ten more kinds of damage; `make gc-bench`; race tests in three
CI shards.
Fixed before release, all but the last found by the simulator: a checkpoint could link to one that was
pruned, in three ways; a checkpoint could not be loaded past a manifest that skipped older ones;
recovery, readers and writers followed a takeover that landed late in a pruned slot; the pruner took
another run at work for damage, and stopped for good behind a late takeover; a fetch stayed
unanswered or came back empty when its log was read again; a limit by age never trimmed a log its
owner had seen empty and nobody read. That one was a server test that timed out on a busy machine.
The simulator now also judges what stays, and finds it in 2% of the seeds with retention.
Decisions: ADR-010 accepted, nobody elects a collector, and B-16 has the price of that; ADR-037
(manifests stand in for the log); ADR-038 (owners enforce retention by their own clock, and the
skew that allows); ADR-039 (pruned chains keep milestones, so no clock decides what is missing).
Numbers: 50,000 seeds of SC-11 clean, 500 audited; 26 of 26 planted bugs caught within a median of
14 seeds; 65 kinds of damage named, 3,772 damaged buckets; a segment that goes costs two GETs, $0.80
per million at S3 list prices, and four collections at once 3.9 times one (docs/evidence/b16-gc.md);
one more seed in the corpus; make check, the MinIO suite, the kill -9 acceptance run, 10 corpus
bundles and every fuzz target green.
Requests used: in-memory store and MinIO only.
Open issues: consumer offset chains are neither checkpointed away nor pruned; an agent never
collects by itself, cron does; the policies are written for S3 IAM too but tested on MinIO only;
R2 was not run again; an epoch change that lands late in a pruned slot stays for good; SC-15 does
241 seeds a minute on one core, a quarter of the target (docs/evidence/b12-simulator.md); a
group whose owner dies before a heartbeat named it still waits for its first request.

## 0.1.5 (2026-12-23)
Shipped: the lab on Cloudflare R2, two full runs and ten minutes of chaos, verdict `supported`; its
latency for the simulator (`--latency cloudflare-r2`).
Fixed: the first R2 run was inconclusive because of the lab. PL-08 held requests for a fixed 2 s
and PL-11 counted distance as slowness. Both have tests with a distant store. The suite revision
changed, so all MinIO evidence and the comparison with the simulator were made again.
The Go SDK took a connection that broke under a request for a caller that gave up (connect says
canceled for both) and did not fail over. CI found it by chance, a test now breaks every RPC.
A late heartbeat could erase the last one and with it the only word of a group that needs an owner.
Heartbeats now carry `If-Match`; a refused one is read back, which also proves one that landed
without an answer (ADR-035, amended). The simulated group member changed agent twice when both its
requests to a dead agent timed out. These two were the five failures of the nightly swarm of
2026-12-23. INV-15 lost its excuse for late heartbeats. The rerun then found a writer that halted
because its segment was collected twice behind lost answers (seed 2026122367364); it uploads again.
Decisions: a suite may exceed its projection only by retries it recorded, and a run as a whole not
at all. PL-08 on R2 had to ask again for 10 and 4 of 600 reads.
Numbers: 2,000 create races on R2 with one winner each, 2,400 reads after a create and none stale,
400 lost replies resolved, 5,780 acknowledged records through 252 faults and 116 kills with none
lost and no verifier errors; 14,000 seeds at R2's latency clean, 1,400 audited; the simulator and
MinIO now within 1.2 times.
Requests used: R2 73,175 class A and 63,530 class B, the discarded first run included.
Open issues: one write waited 84 s during chaos on R2, 18 s on MinIO. The lab gives a request 2 s
and R2 needs about half a second for a write, which may be why, but nobody has looked yet. AWS S3
is not tested. On a store without `If-Match` a late heartbeat can still erase the last one.

## 0.1.4 (2026-12-23)
Shipped: the provider lab (`internal/providerlab`), PL-01 to PL-15 and PL-01Q on a bucket or an
in-memory store; a Toxiproxy driver (`internal/faultproxy`) and S3 clients that connect through it
while URL, TLS name and signature still name the endpoint; one request budget per run, retries and
the verifier included; `pipberry provider suites|test|report`, with projections, a dollar limit a
person must name and hard caps that follow from it; raw results, and the matrix, profiles and
simulator latency generated from them; four MinIO nodes that can lose their quorum; measured
latency in scenarios (`store.measured`, `--latency`); a comparison of the simulator with MinIO
(`internal/simreal`, `tools/simreal`); `make lab|provider-evidence|quorum-up|sim-calibrated|
sim-real`; CI jobs for the lab and the calibrated campaign.
Fixed before release: ten minutes of chaos sent twice the reads it had projected, because readers
of a restarted agent replay whole chains, so on a paid store the run would have hit its cap; a
suite that was interrupted or mostly unanswered could pass; an interrupted throttling ramp raced
with its own workers; a throttle added to a scenario shifted every later draw of its store.
Numbers: MinIO passes every suite twice, plus versioned, four-node and ten-minute chaos runs: 3,200
create races with one winner each, 3,840 reads after a create and none stale, 600 lost replies all
resolved by reading back, 27,135 acknowledged records through 359 faults and 167 kills with none
lost and no verifier errors; requests within the projection in every run
(docs/evidence/providers.md); the simulator and MinIO agree within 1.3 times on waits, commits
and requests in SC-01 and SC-09 (docs/evidence/sim-real.md); 14,000 fresh seeds on measured latency
clean, 1,400 of their buckets audited; default runs have the same digest as 0.1.3 over 8,000 swarm
seeds; make check, the MinIO suite, the kill -9 acceptance run, 7 corpus bundles and 21 fuzz
targets green.
Requests used: in-memory store and MinIO only.
Decisions: ADR-015 accepted (support takes two agreeing runs on a plain bucket, and generated
profiles); raw results of different suite revisions are never mixed; the two sides of a comparison
must agree within 2 times, set before the first one.
Open issues: R2 and AWS S3 were not run for want of credentials and stay "not tested"; AWS request
prices have to be confirmed; no store pushed back, so throttling rates in the simulator are still
made up; readers replay a chain from its first record when an agent starts, checkpoints would cut
that short; PL-15 cuts agents off in one process and leaves `kill -9` to the acceptance run; a
heartbeat that lands late over an agent's last one can still leave a group without an owner until
the first request for it. The simulator now has a seed for that, in 0.1.3 too: SC-14 seed 8000125
breaks INV-15, 1 in 14,000 over all scenarios. Heartbeats written with `If-Match` would close it.

## 0.1.3 (2026-12-22)
Shipped: `verifier/`, a module of its own written from docs/formats.md: strict decoders, chain
replay, V-01 to V-22, quick, standard and deep audits with samples, snapshots as directories, tars
or stdin, a GET-only S3 client with counted, priced and capped requests, state files, JSON and
readable reports; `pipberry verify`, also from a config file; whole buckets from `sim run --dump`;
`sim campaign --verify n`; a corpus of 55 kinds of damage with the detection matrix; audits at the
end of the end-to-end, server, SDK and CLI suites; the B-11 benchmark; `make verify-fixtures|
detection-matrix|histories|verify-bench`; a CI job for the corpus, and audits in the smoke, sharded
and nightly campaigns.
Fixed before release: a gzip archive cut in its last bytes passed as whole; a segment that vanished
between list and read was skipped silently; a request budget given for a local endpoint was ignored.
Numbers: 2,456 damaged buckets each reported with the expected codes and no others; 14,000 fresh
seeds clean (58 million events, 178,000 injected faults, 45,000 takeovers), 2,800 of their buckets
audited deep with no findings; 1,000 more in the smoke run; two planted engine bugs seen by the
verifier alone from the bucket (V-15, V-20); a million records in about 6 minutes on MinIO with 64
reads in flight, $0.41 at S3 list prices, and 108,000 to 194,000 objects a second without a store
(docs/evidence/b11-verifier.md); make check, the MinIO suite, the kill -9 acceptance run, 7 corpus
bundles and 21 fuzz targets green; coverage s3 95%, wire 92%, verifier cli 92%, verifier 90%.
Requests used: in-memory store and MinIO only.
Decisions: ADR-011 (the verifier is an independent module, and the engine runs it as a program); a
request budget someone asked for holds on local endpoints too, only the defaults do not.
Open issues: with a state file, damage to old data that was already checked is not noticed; a
chain cut at its end is seen only if something else points past it; speed and cost on a real
provider are not measured; no API asks for trims, so retention is still not enforced; the GC is
simulated, not the production planner and executor.

## 0.1.2 (2026-12-22)
Shipped: heartbeats in `agents/`, membership by change on the observer's own clock, rendezvous
assignment, automatic takeover, rebalancing with a dwell, handoff on shutdown and takeover in
turn (`internal/liveness`); DescribeCluster, owner endpoints in NOT_OWNER, SDK discovery and
optional forwarding; consumer offset chains and their machine, CommitOffset and FetchOffset, SDK
groups, `consume --group`, `group show|commit`; store pools that take turns between groups and
lanes for topics and consumer groups; the writer's trim path; SC-05 to SC-07 with five agents
that fail over by themselves, members on the real offsets machine and an operator that trims; bug
zoo BZ-01 to BZ-12 with `sim zoo` and `make zoo`.
Fixed before release, found by the simulator and one by a server test under load: a leaver that
restarted quickly, or left before anybody had heard of its groups, left them without an owner
until somebody asked; so did an agent that overwrote its old heartbeat unread, and one that gave
a group up before any heartbeat had named it (heartbeats now name the groups nobody claims, and
the simulator expects an owner for every group that was given up); a replaced owner called a trim
done without a look at the chain; a handoff that met a trim in flight was never answered.
Numbers: 42,000 fresh seeds over every scenario clean (172 million events, 525,000 injected
faults, 131,000 takeovers), with 4.1 million client operations judged and none inconclusive, the
largest partition 751 operations; all 23 planted bugs caught by their own invariant, the twelve
of the zoo within a median of 13 seeds and 34 at worst, and minimized to 28 to 229 events
(docs/evidence/bug-zoo.md); every scenario still above 1,900 seeds per minute on one core
(docs/evidence/b12-simulator.md); each rule against forgetting a group taken out again is caught
by the stricter check; make check, the MinIO suite with a kill -9 failover, the acceptance run, 7
corpus bundles and 15 fuzz targets green; coverage offsets 97%, liveness 96%, runtime 96%, sim
95%, zoo 94%, sdk 92%, writer 91%, cli 91%.
Requests used: in-memory store and MinIO only.
Decisions: ADR-035 (heartbeats suggest, the chain decides), ADR-036 (consumer offsets are
chains); a trim that moves nothing is confirmed against the slot past the head; a planted bug
counts as caught by the invariant it is meant to break, within a median of 10,000 seeds.
Open issues: partitions are not assigned to group members, they name their own; no API asks for
trims, so retention is still not enforced; the GC is simulated, not the production planner and
executor; a group is found only by the first request for it if its owner died before a heartbeat
named it, or if an older heartbeat landed late over the owner's last one; heartbeats use up the
default request budget in a day and a half; `verify` answers "not yet implemented".

## 0.1.0 (2026-12-22)
Shipped: every invariant checked online at the event that could break it, INV-15 with a probe
write to every group once faults stop, INV-16 on what store agents may run; client histories
judged by rules that need no search and by Porcupine for the rest; a planted bug per
invariant, thirteen of them in the core behind the `planted` build tag; one shape per trace
event with a JSON Schema; `sim run` leaves a bundle when it fails; `sim minimize` (delta
debugging over faults, scenario, timing and the cut); `sim inspect` as text or one HTML page;
`sim diff` of two runs or of a bundle against its replay; three minimized corpus bundles;
`make test-planted` in `make check`; race tests in a CI job of their own; the nightly
minimizes what it finds.
Fixed: a reader called a partition not found while its group had no chain yet, and clients
gave up on it for good (SC-14, 2 in 200,000 nightly seeds); the read contract now says a
fresh read cut short may name an older high watermark.
Numbers: 28,000 fresh seeds over every scenario clean, 2.74 million client operations judged
with none inconclusive, the largest partition 498 operations and the slowest check 67 ms; 4,892
of 974,285 cached reads were stale, by 82 ms at most; the history checker agrees with a plain
search on 400,000 random histories; all 16 planted bugs are caught by their own invariant (11
to 60 of 60 seeds) and shrink by at least 90%, to 32 to 183 events with at most 820 reruns
(docs/evidence/bug-zoo.md); an SC-11 failure goes from 4,552 events and 12 faults to 54
and 1 in 120 ms; 1,000 seeds give one digest in one process and in two; B-12 stays above 1,000
seeds per minute per core in every scenario (docs/evidence/b12-simulator.md); make check, the
MinIO suite, the kill -9 acceptance run, 7 corpus bundles and 13 fuzz targets green; coverage
minimize 98%, linear 97%, inspect 96%, sim 95%, reader 95%, trace 92%, cli 91%.
Requests used: in-memory store and MinIO only.
Decisions: ADR-032 (judging runs from both sides), ADR-033 (one shape per trace event),
ADR-034 (minimizing failures); an inconclusive history check fails the command; `not found`
needs a chain that lists its partitions, until then the answer is `UNAVAILABLE`; the race
suite gets 30 minutes a package, as Go's default 10 is too close on a busy laptop.
Open issues: offset chains in the simulator stand in for a production offset format that is
not written yet; the GC is simulated, not the production planner and executor; retention is
changed but trims are not enforced; ownership still moves only by restart, takeover or
handoff; a minimized bundle is small, not proven smallest; `verify` answers "not yet
implemented".

## 0.0.9 (2026-12-14)
Shipped: scenarios as strict YAML files with per-seed ranges, one stream per section;
workloads with producer rate changes, consumer groups committing offsets on their own chains
(INV-14), an admin changing topics through the real catalog (TOPIC), an operator rolling
restarts, joins and leaves, and a simulated GC with INV-10 checked as each delete lands and a
planted GC bug; chaos for split brain, paused owners, clock skew, drift and jumps, slow
agents, latency spikes, 503 bursts and request budgets; scenarios SC-02 and SC-06 to SC-14;
JSON line traces hashed with SHA-256; decisions keyed by stream, site and call, and runs
driven from a decision log; failure bundles with zstd, build identity, strict schema and
tamper checks (ADR-031); `pipberry sim campaign` with shards, reports, digests, `--double`
and `--expect-digest`; `pipberry sim replay` by seed or decisions and over a corpus;
`testdata/corpus`; 100 trace hash goldens; the B-12 benchmark; pipberrylint rules for
concurrency, imports and map order; `if_revision` on AlterTopic through the API, SDK and CLI;
`make sim-smoke|sim-campaign|sim-nightly|sim-double|sim-bench|corpus`; a four shard campaign
on every pull request and a nightly with the swarm, double runs, goldens, corpus and B-12.
Fixed: the catalog answered conflict to an alter already in the revision that beat it (found
by the admin workload); a stale alter delivered late rolled a topic back (SC-14, 1 in 3,000
seeds); a writer fenced mid upload halted when the GC collected its segment before the read
back (SC-14, 2 in 3,000 seeds); overlapping latency spikes compounded and SC-09 never settled.
Numbers: after the fixes every scenario is clean on 3,000 fresh seeds (42,000 runs in 211 s
on 8 cores) and the 300 seeds per scenario `go test` runs, each replayed for the same hash;
1,000 seeds give one digest under GOMAXPROCS 1 and 8 and across two processes; the 100 trace
hashes agree on darwin/arm64, linux/arm64, linux/amd64 and under -race; B-12 on one core
1,661 to 6,294 seeds per minute and 102,000 to 333,000 events per second per scenario
(docs/evidence/b12-simulator.md); a 2,000 seed campaign takes 10 s on 8 cores; the worst
seed uses 17,660 of 50,000 events and 2m10s of 10 virtual minutes; the planted GC bug is
caught in 57 of 60 SC-11 seeds and 15 of 60 swarm seeds; the corpus fails on the writer from
before its fix; make check, the MinIO suite, the kill -9 acceptance run and 13 fuzz targets
green, three of them new for scenario files, manifests and decision logs; coverage sim 93%,
writer 95%, cli 90%, pipberrylint 91%, topics 89%, bundle 88%, campaign 87%.
Requests used: in-memory store and MinIO only.
Decisions: ADR-031 (failure bundles and replay); a missing decision means no fault; a bundle
of a fixed bug keeps its violation and must replay clean, without its old hash; alters can
name the revision they build on; budgets lift when the world goes quiet; `go test` runs 300
seeds per scenario and CI runs the thousand per scenario as a campaign.
Open issues: offset chains in the simulator stand in for a production offset format that is
not written yet; the GC is simulated, not the production planner and executor; no bundle
minimizer; retention is changed but trims are not enforced; ownership still moves only by
restart, takeover or handoff; `verify` answers "not yet implemented".

## 0.0.8 (2026-12-14)
Shipped: deterministic simulator in `internal/sim`: entropy tree of named splitmix64 streams
with a decision log, scheduler on virtual time with seeded tie breaks, trace hash, node clocks
with drift, jumps and reboots, processes hosting the real machines (crash, restart with
recovery, pause, slow, budget refusals), scheduled store with latency, timeouts and every
fault kind, network with partitions and half-open links, simulated agents with the server's
glue, producers, consumers and an operator, a quiet period, online and end-of-run invariant
checks; Buggify sites in the core with the catalog in `internal/env`; scenarios SC-01, SC-03,
SC-04 and SC-05 with swarm style draws; `pipberry sim scenarios|run` with `--trace`, `--dump`
and parallel sweeps; `make sim-smoke` in CI and `make sim-nightly` on a schedule; ADR-030.
Fixed: a stale owner refused a later sequence as out of order from its pending queue rather
than checking the chain (found by SC-04 at 1 in 5,000 seeds).
Numbers: one seed gives one trace hash over 1,000 seeds of every scenario, each run twice;
80,000 more runs (20,000 fresh seeds per scenario) clean, the last 40,000 covering 131
million events, 174,000 injected store faults and 85,000 takeovers; 300 runs with every
buggify site at 30% and owner crashes clean; a store without atomic creates is caught; every
wired buggify site fires; 1,350 to 2,300 seeds per minute per core; make check, the MinIO
suite, the kill -9 acceptance run and every fuzz target green; coverage sim 91%, env 97%,
runtime 96%, writer 95%, cli 91%.
Requests used: in-memory store and MinIO only.
Decisions: ADR-030 (the simulator hosts the real machines over a scheduled store);
probabilities are integer parts per million; a run ends only when every group has a genesis;
a gap behind a batch in flight is a doubt like any other sequence refusal.
Open issues: scenarios SC-02 and SC-06 to SC-14 are not written yet; no failure bundles,
replay or minimize; `gc.eager` waits for the GC executor; clock skew is modelled but no
scenario uses it yet; ownership still moves only by restart, takeover or handoff; `verify`
answers "not yet implemented".

## 0.0.7 (2026-12-13)
Shipped: ownership package and decision table; restart fences the earlier incarnation with an
epoch change; takeover with dueling claims settled by create-if-absent; step-down on any
higher epoch via 412, idle probes and reads; graceful handoff with seal and min dwell; head
reread before linking; stale owners confirm sequence refusals against the chain; multi-agent
mode with TakeOverPartition and HandOffPartition RPCs, SDK calls and `partition
takeover|handoff`; checkpoint format v1 (ADR-012), background checkpoint writer, recovery from
the newest matching checkpoint with fallback and distrust; hint writer with If-Match; request
budget guard with a reserve for deciding reads (ADR-027 accepted); boundary fault matrix with
generated evidence; slot-filled GC rule; ADR-004 accepted.
Numbers: the fencing property holds under 15 kinds of store fault at 10,000 seeds per kind
(150,000 runs of three agents); cold recovery of a 1,251-record chain with a checkpoint at
1,000 reads the checkpoint and the 251 records after it (1 LIST, 203 GETs, 52 probes);
recovery equal with and without checkpoints; INV-12 through crashes; all 15 boundary rows
green; two agents moving a group under load on memory, faulty memory and MinIO, each
acknowledged sequence once at its offsets; 10 fuzz targets clean for 1m each (32.5M
executions); coverage writer 94%, recovery 97%, ownership 100%, chain 98%, gc 100%, store 95%,
format 97%, server 86%, sdk 92%, cli 91%.
Requests used: MinIO only.
Decisions: ADR-004 accepted (epoch fencing); ADR-012 (checkpoints are derived); ADR-027
accepted (zero required spend); core knobs are off at zero and turned on by the agent; a
fenced writer refreshes on demand rather than probing; describe from a fenced agent shows its
last view of the chain.
Open issues: no heartbeats or rendezvous assignment, so ownership moves only on a restart, a
takeover or a handoff; an agent does not hand off its groups when it shuts down; the GC
planner and executor beyond the slot-filled rule; budgets are per run, not per month; `sim`
and `verify` answer "not yet implemented".

## 0.0.6 (2026-12-12)
Shipped: bug fixes and improvements. A writer adopts its own earlier genesis instead of fencing
itself; a halted writer answers an ambiguous commit's clients with UNKNOWN_RESULT at the
deadline; the agent reopens a group whose recovery halts after the open timeout; `debug
recover --timeout`; `debug chain --dir` reads snapshots without `cluster.json` again (a 0.0.5
regression); the partition state docs list every phase.
Numbers: 5 new tests, each failing before its fix; make check, the MinIO suite and CI green.
Requests used: MinIO only.
Open issues: unchanged from 0.0.5.

## 0.0.5 (2026-12-12)
Shipped: hint record (ADR-013); recovery run and machine (hint, checkpoint list, LIST head
discovery, 32 parallel GETs, probes, validated replay, halts on corruption, holes and
refusals); writers open groups through recovery; commit deadline and the Uncertain state,
settled by rereading the chain and resending identical bytes; an Alert effect with the records
and a state dump on every halt, logged by the agent; segment intents checked before a commit
is built; producer window and expiry decided again at commit time; the agent retries a group
whose recovery halted; Runtime.Stop; `debug recover`; SDK out of order and unknown producer
errors with 3 new conformance vectors (21 in all). Also folds in the fixes made after 0.0.4:
record limit alters reach open groups, the SDK reports never-sent records as not sent and caps
records and batches at 8 MiB, the CLI checks partitions against the topic, and debug chain no
longer guesses producer rules.
Numbers: recovery equals the reference model at about 12,000 crash points over 500 random
workloads; INV-06 holds over 10,000 random retry schedules (5 s, 104,840 sequences, 7,428
writer crashes, 2,467 uncertain episodes, no other alert); every row of the commit outcome
table has its own test; all 10 mutations tried on resolution, producer rules and retries
caught; end to end crash and retry on memory, faulty memory and MinIO; SDK producers through
3 agent restarts on a faulty store; 9 fuzz targets clean; coverage recovery 98%, writer 95%,
runtime 96%, reader 95%, format 96%, refmodel 100%, sdk 93%, cli 90%, server 86%.
Requests used: MinIO only.
Decisions: ADR-009 (ambiguity by identical retry), ADR-013 (the hint is advisory), ADR-017
(idempotent producers); the deadline answers UNKNOWN_RESULT but never gives up the slot, which
is only decided by the chain.
Open issues: a restart continues at the same epoch and assumes its previous incarnation's
requests have settled (takeover is next); a writer that halts after it opened stays halted
until the agent restarts; checkpoints are not written, so recovery replays from genesis;
budget refusals are specified but not enforced; `sim` and `verify` answer "not yet
implemented".

## 0.0.4 (2026-12-12)
Shipped: Connect API in protobuf with Buf lint, format, drift and breaking checks; topic
revision chain and catalog machine; cluster record; single-agent mode with lazy group open,
geneses at topic creation and recovery of every chain on restart; Connect handlers over
HTTP/1.1 and h2c with a bearer token stub; YAML config with env overrides; cobra CLI (dev,
server start, topic, produce, consume, partition describe, status, storage check, debug
chain); read-only directory store; Go SDK producer, consumer and admin; 17 conformance
vectors; read-your-acks on the same agent. Also folds in the reader and writer fixes made
after 0.0.3.
Numbers: kill -9 acceptance on MinIO returns identical bytes and continues offsets; 600
records across an agent restart, on memory and MinIO, each acknowledged record exactly once
at its offset; coverage server 86%, topics 90%, reader 94%, writer 94%, config 90%, sdk 92%,
cli 91%, profiles 100%; every mutation tried on SDK retries, hint routing and the ack hint
caught.
Requests used: MinIO only.
Decisions: ADR-014 (Connect API now, Kafka wire protocol deferred); ADR-029 (topic revision
chain); produce and fetch outcomes in the body, admin errors as Connect codes; the SDK reports
a refusal after an ambiguous attempt as unknown rather than reusing the sequence.
Open issues: a restart continues at the same epoch, so two agents started with one ID on one
bucket cannot both commit but halt each other's writers (takeover with an epoch bump is next); `read.cache` is per group, not per agent; a producer
caches the partition count for its lifetime; `sim` and `verify` answer "not yet implemented";
the TypeScript SDK has generation configured but no runner for the conformance vectors.

## 0.0.3 (2026-12-12)
Shipped: sans-I/O machine interface with closed event, effect and result code sets; scripted
driver; production runtime (actors, executor pools per op class, timers, byte backpressure);
pipberrylint v0 in make check and CI; producer table; engine chain state; single writer
(batching, segments with intents, pipelined commits, identical retries and read-back); reader
(cold-start LIST plus probes, offset index, hash-checked ranged reads, LRU cache, cached and
fresh modes, long poll); end to end suite on memory, faulty memory and MinIO.
Numbers: identical effect logs under both drivers; 10,000 random produce streams with shuffled
completions match the reference model exactly (6 s, 36 s under -race); writer outcome table
covered row by row and every mutation of a resolution path caught; chain state agrees with the
reference model on every verdict across random rule breaks; coverage core 100%, chain 98%,
runtime 96%, reader 94%, writer 93%; e2e passes repeatedly under -race on memory and MinIO.
Requests used: MinIO only, locally and in CI. No paid provider touched.
Decisions: ADR-002 (accepted), ADR-018 (accepted).
Open issues: no commit deadline or Uncertain state yet, so an ambiguous create retries
indefinitely; writers start from genesis or a chain handed to them (no recovery or takeover);
cold readers replay from genesis until checkpoints exist.

## 0.0.2 (2026-12-12)
Shipped: store interface, outcome taxonomy, billing classes and request counter; env package;
capability profiles with the unsafe gate; authoritative-key guard; deterministic memory store with
five profiles and fault rules; 44-case conformance suite and the commit chain workload; S3 adapter
on aws-sdk-go-v2; MinIO in compose with make test-int and a CI job; pipberry storage check.
Numbers: broken profiles fail exactly their cases; chain survives 200 random fault schedules
(about 1,200 retries, 140 read-backs); MinIO passes 41 of 44 (3 need quorum control); MinIO
request counts equal both the wire count and the projection.
Requests used: MinIO only, locally and in CI. No paid provider touched.
Decisions: ADR-015 (proposed).
Open issues: R2 conformance smoke not run (needs a human-set spend flag and budget guard); the
quorum-loss cases can only run in memory; providerlab measurements still to come.

## 0.0.1 (2026-12-12)
Shipped: repository scaffold with CI; correctness contract and commit protocol draft; reference
model for every record kind and the producer table; canonical JSON, commit record codec, segment
format v1, keys and identifiers; golden snapshot; end-to-end bucket replay test.
Numbers: every single-bit flip and every truncation of the golden segment detected; 7 fuzz
targets clean over 13 minutes (about 61 million executions); 1,000 random end-to-end workloads replay exactly.
Requests used: none, no provider touched.
Decisions: ADR-001, 003, 004 (proposed), 005, 007, 008, 026, 027 (proposed).
Open issues: compression (codec 1) is reserved and rejected; checkpoint, hint, topic and offset
schemas are still to be defined.
