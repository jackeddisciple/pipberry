# Known limits

What Pipberry does not do, and what nobody has shown yet. Everything before 1.0.0 is experimental:
commands, settings and the API can still change with any release. The
[changelog](../CHANGELOG.md) says what to do when they did.

## Where it was tested, and where not

| Where | What is known |
|---|---|
| MinIO | Supported on [what a lab measured](evidence/providers.md). Every latency and throughput number is from one laptop that ran the load, the agents and MinIO together |
| Cloudflare R2 | Supported on the same evidence. Measured over a home connection, never from a machine next to it |
| AWS S3 | Documented, not tested. Its documentation promises what the [contract](correctness.md) asks for, and no run has confirmed that. How fast it is and when it throttles is not known here |
| Policies for AWS | The templates follow the documentation and were never tried. On MinIO and R2 it was tried [what the store holds a role to](operations/security.md#roles-in-the-bucket) |
| S3 Express One Zone | Not supported, and nothing was tried |
| Any other store | Not tested. `pipberry provider test` [finds out](provider-lab.md) |
| Kafka, to compare with | Three brokers on the same laptop, which is no Kafka cluster |

- Most [benchmarks](evidence/benchmarks.md) ran for 15 seconds to a minute a run. Only the targets and
  the comparison of the two providers got five minutes.
- No store has throttled Pipberry yet. MinIO took 1600 PUT/s on one prefix and R2 the 235 that the
  line allowed ([lab](evidence/providers.md)), so how often the simulated store throttles is made up.
- On a slow store trouble takes longer. With agents killed and replies lost for ten minutes, one write
  waited 1m24.4s on R2 and 18.2s on MinIO ([log under chaos](evidence/providers.md#the-log-under-chaos)).
- The [soak](evidence/b15-soak.md) ran on one laptop, with a single disk below MinIO and no network
  between machines.

## What it does not promise

- No transactions, and no order across partitions.
- Records are delivered at least once. What is written once and what is not is in the
  [contract](correctness.md#what-exactly-once-means-here).
- Nothing at all on a store that needs `--allow-unsafe`. The agent warns when it starts, and nothing
  marks what was written after that.
- Nothing against someone with keys that may delete or overwrite. On MinIO and R2 only Pipberry's own
  code keeps an agent from overwriting a record. The verifier finds it if one was.

## In use

- An append waits for the next flush and for the store. At the defaults that is a [tenth of a second or
  two](evidence/benchmarks.md) on a local MinIO and seconds on R2 from afar.
- Each group commits one record after the other and uploads one segment at a time, so [what one group
  takes](evidence/benchmarks.md) is bounded by a single PUT.
- Memory follows the batches a log keeps: 128 bytes for each, and a hundred a second for a week make
  [7.7 GB](operations/README.md#how-much-memory-an-agent-needs).
- An agent that starts opens all of its groups at once, and takes about 30 MiB for a moment for each
  whose checkpoint is full: with 12 of them [one peaked at 373 MiB](../CHANGELOG.md#017---2026-12-25).
- The groups of a new topic all start on the agent that made it and spread out after half a minute. Few
  groups on many agents spread unevenly.
- Agents trim by retention, and nothing is deleted until [`pipberry gc run`](protocols/retention.md)
  comes by. Run it from cron.
- The offsets of consumer groups are a chain that nothing prunes: [130,166 small
  objects](evidence/b15-soak.md#bucket) after a day.
- Credentials that the store refuses halt the groups of an agent until it is
  [restarted](operations/runbooks.md#group-halted).
- Each agent counts for itself what a token has [used up](operations/security.md#limits), and from zero
  after a restart.
- Homebrew no longer builds for Intel Macs. The bottle for them works as long as Homebrew lets it. The
  release archive does not depend on that.

## For consumers

- Members of a consumer group agree among themselves on who reads which partition. Nobody assigns them.
- Records are read through the agents, not from the bucket directly.
- There is an SDK for [Go](sdk.md) and one for [TypeScript](sdk-typescript.md). Everybody else has
  [JSON over HTTP](api.md) and has to follow the producer rules on their own.
- A page in a browser holds its token where whoever opens the page can read it, and over plain HTTP it has
  [six connections](sdk-typescript.md#in-a-browser) for all it reads.
- No [playground](playground.md) is open to everybody. It was tried in its containers and through a tunnel for
  minutes, never for a full day of strangers.

## In what checks it

- No number of seeds is a proof. The last bug the simulator found took [2 of a million](evidence/found-bugs.md).
- The simulator runs the state machines, not the code around them: the driver, the S3 client and Go
  itself are left to the tests on MinIO, the lab and the soak.
- The [verifier](verifier.md#what-it-does-not-see) sees a bucket and not what clients were told. It
  misses a chain that was cut at its end if nothing else points past it. With a state file it does not
  read again what it has checked before.
- The hashes that link records find damage. They are not signatures, and whoever can rewrite a whole
  chain can rewrite them.
