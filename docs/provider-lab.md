# Provider lab

`pipberry provider test` finds out how a bucket really behaves. It runs sixteen suites, from races
between many writers to the whole log under chaos, and keeps the raw numbers. The published
results are in the [matrix](evidence/providers.md), and the decision behind it is
[ADR-015](adr/015-capability-profiles.md).

```sh
make lab                                           # MinIO: plain, versioned, and four nodes
pipberry provider suites                           # what each suite expects, and its requests
pipberry provider test --memory nonatomic-create   # watch a broken store fail
pipberry provider test --profile cloudflare-r2 --endpoint https://<account>.r2.cloudflarestorage.com \
  --bucket <scratch bucket> --dry-run              # what a run would send, without sending it
```

Credentials come from `PIPBERRY_S3_ACCESS_KEY` and `PIPBERRY_S3_SECRET_KEY`, or else the standard
AWS chain. Use a bucket that holds nothing else. A run writes under
`<prefix>/provider-lab/<run>/` and removes that at the end.

## Suites

| Suite | What it does | Passes if |
|---|---|---|
| PL-01 | 8 writers create one key at once | exactly one wins, every time |
| PL-01Q | the same with replicas taken away | nothing replaces a key that is there, and a race never has two winners |
| PL-02 | creates over a key that exists | always 412, content unchanged |
| PL-03 | 8 writers race with `If-Match` | exactly one wins |
| PL-04 | another client reads right after a create | it sees the object |
| PL-05 | reads a missing key, creates it, reads again | it sees the object, no cached 404 |
| PL-06 | lists right after a create | the key is there |
| PL-07 | cuts the reply off a create that landed | the retry gets 412 and the read-back matches |
| PL-08 | lets a create land long after its caller gave up | it never changes a key that was decided |
| PL-09 | two multipart uploads complete one key with `If-None-Match` | one wins |
| PL-10 | deletes race conditional creates | 409 or a consistent outcome |
| PL-11 | raises the PUT rate on one prefix | records where throttling starts, and that retries get through |
| PL-12 | sends a PUT with a wrong SHA-256 | refused, and the key stays free |
| PL-13 | looks at ETags | stable enough for `If-Match` |
| PL-14 | times every kind of request | records quantiles for the [simulator](simulation.md#measured-latency) |
| PL-15 | three agents serve producers and consumers while agents are cut off and replies go missing | no acknowledged record is lost, moved or doubled, and `pipberry-verify --deep` has no errors |

Lost and late replies are made by [Toxiproxy](https://github.com/Shopify/toxiproxy) between the
client and the store, a separate program that `make lab` builds. TLS and signatures still name the
real endpoint, so it works the same against a remote provider.

In PL-15 the agents share the lab's process, so that their requests are counted and capped. A
killed agent loses its store and its clients at once and hands nothing over. Real `kill -9` is
covered by `make acceptance`.

A store may be far away. PL-08 holds its late writes for as long as the link needs, 2 to 20 s, and
PL-11 goes by how closely answers follow each other. A full run took 2 minutes on a local MinIO and
42 on R2, where a write took half a second.

Each suite ends in `pass`, `fail`, `inconclusive` or `skipped`. A suite that was interrupted, or
got too few answers to judge, is inconclusive and never a pass. Exit status is 0 if all passed,
1 if one failed, 2 if the run was refused, and 3 if one was inconclusive.

## Who tests the lab

Every broken profile of the in-memory store must fail its own suites, on every push: concurrent
creates that both win fail PL-01, stale reads PL-04 and PL-05, conditions skipped without a
quorum PL-01Q, and a store that forgets commits PL-15, through the client histories and through
the verifier.

## Money

A run prints the requests it will send, by class, before it sends any. The tests check on MinIO and
for every published result that no suite sent more, except for requests it recorded as sent again,
and that all suites of a run together stayed within the projection. Cleaning up adds a few LISTs
and as many free deletes as there are objects.

- A store that is not local is refused without `--allow-spend <usd>`, the most the run may cost.
  `--allow-spend 0` is fine where the free tier covers the run, as on R2. What else used it
  this month is in the [ledger](cli.md#budget), as far as this machine sent it.
- The request caps are set so that even the worst case fits that amount, and are hard: past them
  every request is refused. `--max-class-a` and `--max-class-b` lower or raise them.
- The verifier's requests in PL-15 count too. PL-15 reads more than in proportion to
  `--end-to-end`: a reader of a restarted agent goes through its group's whole chain again. Ten
  minutes are projected at about 140,000 class B requests, and took 89,000 on MinIO and 43,000 on
  R2.
- On R2 a create that loses a race is billed as class A like one that wins. Deletes are free.

## From results to a verdict

`--out run.json` keeps the raw results, with a revision over the suites' source, and never
replaces a file. `pipberry provider report <files or directory>` turns results into the matrix
(`--doc`), and into the observed half of each [profile](../profiles) and the simulator's latency
(`--profiles`). It adds nothing of its own, and `--check` fails if the files on disk say
anything else. That check is a test, so the matrix cannot drift from the raw results.

- **supported**: at least two runs on a plain bucket passed PL-01, PL-02, PL-04, PL-05, PL-07,
  PL-08 and PL-15, and agree with each other.
- **unsupported**: any run failed one of those or PL-01Q, on any kind of bucket. Agents refuse
  such a provider without `--allow-unsafe`.
- **experimental**: something in between, such as a single run.
- **not tested**: no results. Documentation alone never earns more.

What a store holds the credentials of a [role](operations/security.md#roles-in-the-bucket) to is the
`enforced` part of a profile. The lab leaves that alone: people write it, and `make test-int` fails if
MinIO does anything else.

To publish results: run twice with different `--seed` values into
`docs/evidence/providers/<provider>-<n>.json`, then `make provider-evidence`.
