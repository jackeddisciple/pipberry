# Storage layer

Everything Pipberry asks of an object store goes through one interface,
`internal/store.Store`: five operations, eight outcomes, and nothing else.

## Interface

| Operation | Request | Notes |
|---|---|---|
| `Put` | key, body, condition, optional SHA-256 | The zero condition is create-if-absent (`If-None-Match: *`); `IfMatch(etag)` and `Unconditional()` must be asked for. The SHA-256 is always sent, computed if absent. |
| `Get` | key, optional byte range | A ranged GET reports the full object size. |
| `Head` | key | Size and ETag. |
| `List` | prefix, start-after, max (≤ 1000) | Byte order. A hint for discovery only, never for safety. `ListAll` pages and rejects out-of-order or stuck pages. |
| `Delete` | key | Deleting a missing key is OK. |

Keys are validated before anything is sent: no empty, `.` or `..` segments, at most 1024 bytes.
An invalid request is `Fatal` with code `InvalidRequest` and costs nothing.

## Outcomes

| Outcome | From | A write was | Retry |
|---|---|---|---|
| `ok` | 2xx | applied | |
| `precondition_failed` | 412 | not applied | read back |
| `not_found` | 404, If-Match on an absent key | not applied | |
| `conflict` | 409 | maybe applied | identical bytes |
| `throttled` | 429, `SlowDown` and friends | maybe applied | identical bytes |
| `transient` | 5xx, 408, `BadDigest`, checksum mismatch | maybe applied | identical bytes |
| `ambiguous` | no complete response: timeout, reset, cancel, garbled 2xx | maybe applied | identical bytes, then read back |
| `fatal` | 403, other 400s, 501, `NoSuchBucket`, a range the server got wrong | not applied | never |
| `budget_exhausted` | the request budget, before sending | not sent; earlier attempts unknown | never |

The zero outcome is invalid, so an unset result can never read as success. `Classify(status, code)`
is the only place HTTP turns into outcomes.

**Request classes.** PUT and LIST are class A, GET and HEAD class B, DELETE is free. Every store
counts each request it sends, retries included, in a `Counter`.

**Guard.** `Protect(store, role)` refuses, without sending, whatever a role may not do. An agent
overwrites and deletes only `agents/` and `cg/<cg>/hint.json`. The collector writes nothing and
deletes only segments, commit records and checkpoints. `server start` and `gc run` always go
through it.

**Budget.** A `Meter` caps the HTTP requests of a run, SDK retries included, and refuses those past
`Budget{ClassA, ClassB, Reserve}` with `budget_exhausted`. `Reserve` is held back from class B for
reads marked `Reserved`: the read-back of a commit in flight and the recovery that follows it. With a
ledger behind it every request is booked for the month before it is sent. `Settles` says whether
what is left still covers the appends in hand; past that agents accept no more.
`Limit(store, budget)` does the same around any store, as in the simulator. Who gets which caps
is in [ADR-027](adr/027-zero-cost-plan.md).

## In-memory store

`internal/store/memory` is deterministic: a sorted key index, a virtual clock and a seeded random
source. Its profiles model real and broken providers:

| Profile | Behavior | Breaks |
|---|---|---|
| `s3-strong` | Strong everything, like S3 and R2 | nothing |
| `list-lag` | Creates and deletes reach LIST after up to `MaxLag` | C4 |
| `stale-get` | A new object is invisible to GET and HEAD for a while | C2 |
| `nonatomic-create` | Concurrent creates within `RaceWindow` all win | C1 |
| `quorum-skip` | Conditions are ignored while degraded | C1, C5 |

Fault rules match by op, key or prefix, call count and time, and can reject a request, apply it
and lose the reply, delay its apply, or flip a bit in what a GET returns. Delayed writes evaluate
their condition when they land, as a slow replica would.

## Conformance

`internal/storetest` holds 44 cases across basic behavior and C1 to C7. The same suite runs
against every store. The memory store's broken profiles fail exactly their own cases, so a check
that passes a broken store can't go unnoticed. The `Chain` workload drives the real commit
protocol through a store: segments with intents, commit records created exactly once, ambiguous
outcomes retried with identical bytes, and 412s settled by reading back. It then replays the
group from the store alone.

## S3 adapter

`internal/store/s3` runs on aws-sdk-go-v2. It is tested on MinIO and Cloudflare R2. AWS S3 is documented,
and [no run has confirmed it yet](limitations.md#where-it-was-tested-and-where-not).

- Writes make exactly one attempt. An SDK retry of a create whose first attempt landed would
  return 412 and hide the ambiguity, so the caller always sees each outcome.
- Reads retry up to 3 attempts with backoff capped at 1s and no client-side rate limiter.
- `x-amz-checksum-sha256` is sent on every PUT, with the SDK's own checksum logic off.
- The `Content-Range` of a ranged GET is checked against the request. A server that ignores the
  range is sliced locally; one that returns the wrong range is `fatal`.
- A short body, a reset mid-body or an unparseable 2xx is `ambiguous`, never `ok`.
- Temporary credentials are renewed five minutes before their end. A refusal of ones that were due
  for that is `ambiguous`, as new ones may come at any time, and any other is `fatal`.

**MinIO quirks found by the suites and the soak.** Below its write quorum MinIO does not refuse a
write, it does not answer at all, so what the caller sees is a timeout and the write is `ambiguous`.
HEAD errors carry no body, so the code is synthesized (`NotFound`, `Forbidden`). A key that is also
another key's directory (`p` beside `p/a`) is accepted, but then drops keys from LIST. Pipberry's key
layout never creates such pairs. While objects are being written, a LIST now and then has one twice in
a row, and the adapter drops the second.

## Checking a store

`storage check` is the quick look, a few seconds and one verdict. The [provider lab](provider-lab.md)
is the thorough one: real races by the thousand, lost replies, throttling, latency and the whole
log under chaos.

```sh
make minio-up && make test-int         # suite, chain and request counts on MinIO
pipberry storage check --memory stale-get
pipberry storage check --profile profiles/minio.yaml --bucket pipberry-test --path-style
```

`storage check` prints the requests it will send, runs the suite under
`<prefix>/storage-check/<run>/`, removes what it wrote, and prints a verdict:
- **compatible**: everything passed.
- **compatible, LIST lags**: only C4 failed. Readers never trust LIST, so lag costs extra GETs and
  nothing else.
- **incompatible**: anything else failed, and exit status 1.

It refuses non-local endpoints unless you pass `--allow-spend`, and providers whose profile says
unsupported unless you pass `--allow-unsafe`. Credentials come from `PIPBERRY_S3_ACCESS_KEY` and
`PIPBERRY_S3_SECRET_KEY`, or else the standard AWS chain. Whether they are good for more than they
should be is what [`storage rights`](operations/security.md#roles-in-the-bucket) finds out. On MinIO, one run is 242 PUTs, 48 GETs,
9 HEADs, 62 LISTs and 83 DELETEs, exactly as projected.
