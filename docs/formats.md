# Formats

Version 1.0. Everything Pipberry persists is either canonical JSON metadata or a binary segment.
Every object carries a format number, and readers MUST reject unknown versions rather than
guess. Fields are never reinterpreted: a change adds a version, golden vectors and an ADR.

The vectors at the end of this page are checked byte for byte against
`testdata/formats/snapshot` by the test suite.

## Canonical JSON

Metadata objects are canonicalized per RFC 8785 (JCS), restricted to integers:

- object keys sorted by UTF-16 code units, no duplicate keys;
- no insignificant whitespace;
- strings in UTF-8, escaping only `"`, `\` and control characters below U+0020
  (`\b \f \n \r \t`, otherwise `\u00xx` with lowercase hex); everything else literal;
- integers only, written exactly, within int64 or uint64 range. No fractions or exponents.
  Up to 2^53 this is byte-identical to JCS; above it JCS would round, Pipberry does not;
- `-0` canonicalizes to `0`; lone surrogates and invalid UTF-8 are rejected.

The stored body is the canonical byte string, so the hash of an object is the hash of the
record. A decoder accepts a record only if it is canonical, has no unknown fields, and
re-encodes to exactly the bytes it read.

## Hashing

- SHA-256 links commit records (`prev.sha256`) and identifies blocks. Text form: 64 lowercase
  hex digits.
- CRC32C (Castagnoli) frames the segment header, every block and the footer.
- Every PUT carries `x-amz-checksum-sha256` where the provider supports it.

## Identifiers and keys

Cluster, commit group, topic and agent identifiers are 1 to 249 bytes of `[A-Za-z0-9._-]`,
not `.` or `..`. Attempt IDs are ULIDs. Producer IDs are UUIDs (v7 from the SDKs) written as
lowercase `8-4-4-4-12`.

| Object | Key |
|---|---|
| Commit record | `cg/<cg>/log/<gen:020>.json` |
| Checkpoint | `cg/<cg>/ckpt/<99999999999999999999 - gen:020>.json` (per-digit nines' complement) |
| Hint | `cg/<cg>/hint.json` |
| Segment | `seg/<yyyy>/<mm>/<dd>/<hh>/<agent>-<epoch>-<ulid>.seg` (UTC hour of creation) |
| Topic revision | `topics/<topic>/rev-<rev:010>.json` |
| Consumer offset | `groups/<group>/<topic>/<partition>/log/<gen:020>.json` |
| Heartbeat | `agents/<agent>.json` |

## Commit records

| Field | Type | Notes |
|---|---|---|
| `format` | int | `1`, or `2` for an append that holds its [blocks inline](#inline-blocks) |
| `cluster`, `cg` | id | |
| `gen` | uint64 | starts at 1 |
| `kind` | string | `genesis`, `append`, `epoch_change`, `seal`, `trim` |
| `epoch` | uint64 | starts at 1 |
| `writer` | `{agent, attempt}` | attempt is a ULID |
| `prev` | `{gen, sha256}` | absent only in genesis |
| `created_ms` | int64 | owner's wall clock, informational |
| `genesis` | `{owner, partitions: [{topic, partition}]}` | genesis only |
| `entries` | `[{topic, partition, offsets: {first, last}, blocks: [...]}]` | append only |
| `change` | `{from, owner, reason}` | epoch_change only; `epoch = from + 1` |
| `seal` | `{successor?}` | seal only |
| `trims` | `[{topic, partition, log_start}]` | trim only |

A block reference is `{segment, range: [offset, length], sha256, records, producer: {id, seq}}`.
`range` and `sha256` must equal the block's footer entry. Exactly one kind field is present.
Each partition appears at most once per record, and the block record counts of an entry sum to
`last - first + 1`. Chain rules are in the [commit protocol](protocols/commit.md).

### Inline blocks

An append in format 2 holds its batches itself and names no segment
([ADR-016](adr/016-inline-commits.md)). Each block is `{data, sha256, records, producer}`, where
`data` is the base64 (RFC 4648, padded) of a [block](#block) exactly as a segment would hold it,
and `sha256` is the hash of those bytes. Record times are relative to the record's `created_ms`.

- Every block of the record is inline. Any other record is written as format 1.
- The blocks of one record take at most 65,536 bytes before base64.
- A decoder checks each block's hash and CRC, and that its topic, partition, producer, sequence
  and record count are those of the reference. A record that fails is no valid record.

<!-- golden:commit-inline -->
```json
{"cg":"clicks.g0","cluster":"c-inline","created_ms":1765411202000,"entries":[{"blocks":[{"data":"AAAATgABAAAABmNsaWNrcwAAAAABkvOhfC57RJodXwwrjm0xAAAAAAAAAAAAAAACAAAAFgoAAAEFaGVsbG8ACgACAQV3b3JsZAB/pXMG","producer":{"id":"0192f3a1-7c2e-7b44-9a1d-5f0c2b8e6d31","seq":0},"records":2,"sha256":"a79188b290bbfe716b52923586015a7fb376424ad16d65b8c526ce10d61bd396"}],"offsets":{"first":0,"last":1},"partition":0,"topic":"clicks"},{"blocks":[{"data":"AAAARAABAAAABmNsaWNrcwAAAAEBkvOhfC57RJodXwwrjm0xAAAAAAAAAAAAAAABAAAADAsAAAEGaW5saW5lAG1hFnQ=","producer":{"id":"0192f3a1-7c2e-7b44-9a1d-5f0c2b8e6d31","seq":0},"records":1,"sha256":"4b5d53f25a3266685880a6fe93d88374b4d366edd95b064cc824e9e0a89793fc"}],"offsets":{"first":0,"last":0},"partition":1,"topic":"clicks"}],"epoch":1,"format":2,"gen":2,"kind":"append","prev":{"gen":1,"sha256":"e141d972d00d2f34a423898c40236e77a6f87a73ec6f2693520302c94c488131"},"writer":{"agent":"agent-a","attempt":"01KC5BA702080G000000000000"}}
```

## Cluster record

`cluster.json` is created once with `If-None-Match: *` and ties a prefix to one cluster. An
agent reads it back at start and refuses a prefix that names another cluster.

| Field | Type | Notes |
|---|---|---|
| `format` | int | `1`, or `2` with `prune_stride` |
| `cluster` | id | the `cluster` of every record under the prefix |
| `created_ms` | int64 | informational |
| `prune_stride` | int | format 2 only, 2 to 1048576: chains may be [pruned](protocols/retention.md#pruning), except every record whose generation it divides |

<!-- golden:cluster -->
```json
{"cluster":"c-golden","created_ms":1765411198000,"format":1}
```

## Hint

`cg/<cg>/hint.json` says where a writer last saw the head. It is advisory: recovery may use
`head_at_least` to fetch records without a LIST, and never takes ownership, epochs or offsets
from it ([ADR-013](adr/013-hint-is-advisory.md)). A missing, stale, unreadable or lying hint
costs extra requests, never correctness.

| Field | Type | Notes |
|---|---|---|
| `format` | int | `1` |
| `cluster`, `cg`, `owner` | id | |
| `head_at_least` | uint64 | at least 1 |
| `latest_ckpt` | uint64 | newest checkpoint generation, `0` for none; at most `head_at_least` |
| `epoch` | uint64 | at least 1 |
| `updated_ms` | int64 | informational |

<!-- golden:hint -->
```json
{"cg":"orders.g0","cluster":"c-golden","epoch":3,"format":1,"head_at_least":6,"latest_ckpt":0,"owner":"agent-c","updated_ms":1765411206000}
```

## Heartbeat

`agents/<agent>.json` says an agent is alive, where to reach it and which groups it serves. The
agent overwrites it every heartbeat interval, with `If-Match` where the store has it. It is advisory, like the hint: it
decides who should take a group over, never who may write to it
([ADR-035](adr/035-heartbeats-suggest-the-chain-decides.md)).

| Field | Type | Notes |
|---|---|---|
| `format` | int | `1` |
| `cluster`, `agent` | id | |
| `incarnation` | ULID | new for every start of the process |
| `seq` | uint64 | starts at 1 and grows with every heartbeat of an incarnation |
| `endpoint` | string | `http(s)://host[:port]`, no path, query or credentials; absent when the agent serves no API |
| `leaving` | bool | `true` while the agent shuts down; absent otherwise |
| `owned_groups` | `[{cg, epoch}]` | strictly ordered by `cg`; absent when empty |
| `free_groups` | `[cg]` | groups the agent knows of that nobody claims, strictly ordered, none of them owned; absent when empty |

There is no timestamp: observers go by whether `incarnation` or `seq` changed between two of
their own reads, and by how old the store says the object is. Clocks of agents never have to agree.

<!-- golden:heartbeat -->
```json
{"agent":"agent-c","cluster":"c-golden","endpoint":"http://agent-c.internal:9090","format":1,"free_groups":["orders.g1"],"incarnation":"01KC5BABW8SG00000000000000","owned_groups":[{"cg":"orders.g0","epoch":3}],"seq":41}
```

## Checkpoints

`cg/<cg>/ckpt/<99999999999999999999 - gen:020>.json` holds a group's state right after record
`gen`, so recovery can start there instead of at genesis. It is created once with
`If-None-Match: *` and is derived data: everything in it follows from the chain and the
previous checkpoint, so two agents that write a checkpoint for the same `gen` from the same
previous one write identical bytes ([ADR-012](adr/012-checkpoints-are-derived.md)).

| Field | Type | Notes |
|---|---|---|
| `format` | int | `2`, or `3` if `commits` names inline blocks; `1` is still read and lacks `created_ms` in `commits` |
| `cluster`, `cg` | id | |
| `gen`, `sha256` | uint64, hash | the record this state follows, and the SHA-256 of its stored bytes |
| `created_ms` | int64 | record `gen`'s `created_ms` |
| `epoch`, `owner`, `sealed`, `successor?` | | ownership in effect after `gen`; `successor` only when sealed |
| `partitions` | `[{topic, partition, next, log_start, producers?}]` | strictly ordered by topic, then partition |
| `producers` | `[{id, last_seq, last_write_ms, recent: [{seq, first, last}]}]` | ordered by id; `recent` is the dedup window, oldest first, ending at `last_seq` |
| `manifest` | `{from, commits?: [{gen, created_ms, entries}]}` | every append in `(from, gen]` with its time and entries as in the commit record, but for [inline blocks](#inline-blocks): `inline`, their length in bytes, takes the place of `data` |
| `prev` | `{gen, sha256}` | the previous checkpoint and the hash of its stored bytes; present only when `from` is its `gen`. Without it readers still go on at a checkpoint of generation `from`, if its appends end where these begin |
| `digest` | hash | SHA-256 of the canonical bytes with `digest` set to 64 zeros |

The digest makes any flipped bit fail decoding, even one that leaves valid JSON. Recovery
also requires `sha256` to match record `gen` and the record's epoch, owner, seal and offsets
to agree before it trusts a checkpoint.

The golden checkpoint at gen 6, which links to the one at gen 2:

<!-- golden:checkpoint -->
```json
{"cg":"orders.g0","cluster":"c-golden","created_ms":1765411206000,"digest":"b52ea4745a31645bb88b5576b4db486a312b8e4e84714f910208476eee51e19f","epoch":3,"format":2,"gen":6,"manifest":{"from":2},"owner":"agent-c","partitions":[{"log_start":1,"next":2,"partition":0,"producers":[{"id":"0192f3a1-7c2e-7b44-9a1d-5f0c2b8e6d31","last_seq":0,"last_write_ms":1765411202000,"recent":[{"first":0,"last":1,"seq":0}]}],"topic":"orders"}],"prev":{"gen":2,"sha256":"bf70b7989d81173d426706188cd374a002e087189a931d0c9eebf35d220b953a"},"sealed":false,"sha256":"991da32543a6df97b6b83c8467f61e039fde261614a10d0e1597bca9b43c0a63"}
```

## Consumer offsets

A consumer group's offset in a partition is a chain of its own at
`groups/<group>/<topic>/<partition>/log/<gen:020>.json`. Each commit creates the next generation
with `If-None-Match: *`, and the newest generation is the group's offset
([ADR-036](adr/036-consumer-offsets-are-chains.md)).

| Field | Type | Notes |
|---|---|---|
| `format` | int | `1` |
| `cluster`, `group`, `member`, `agent` | id | `member` committed, through `agent` |
| `topic`, `partition` | | what the offset is for |
| `gen` | uint64 | starts at 1 |
| `prev` | `{gen, sha256}` | the generation before and the hash of its stored bytes; absent only in generation 1 |
| `offset` | uint64 | the next offset to read; everything before it is done |
| `metadata` | string | up to 4,096 bytes of UTF-8 from the member; absent when empty |
| `created_ms` | int64 | informational |

<!-- golden:offset -->
```json
{"agent":"agent-c","cluster":"c-golden","created_ms":1765411208000,"format":1,"gen":2,"group":"billing","member":"worker-2","metadata":"took over from worker-1","offset":2,"partition":0,"prev":{"gen":1,"sha256":"baa7cce3b7de77b9d4df7f8bccd8b4aa3ba42546982f61ad85a62e4a83d23a4b"},"topic":"orders"}
```

## Topic revisions

A topic's configuration is a short chain of revisions at `topics/<topic>/rev-<rev:010>.json`,
each created once with `If-None-Match: *` and linked to the previous one by hash, like the
commit chain.

| Field | Type | Notes |
|---|---|---|
| `format` | int | `1` |
| `cluster`, `topic`, `agent` | id | `agent` wrote the revision; topics are at most 242 bytes |
| `topic_id` | ULID | drawn at revision 1 |
| `rev` | uint64 | starts at 1 |
| `prev` | `{rev, sha256}` | absent only at revision 1 |
| `created_ms` | int64 | informational |
| `partitions` | uint32 | 1 to 65536, a multiple of `cg_size`, never decreases |
| `cg_size` | uint32 | partitions per commit group, at least 1 |
| `retention_ms`, `retention_bytes` | int64 | `0` means no limit |
| `max_record_bytes` | uint32 | 1 byte to 8 MiB |
| `producers` | `{window, expiry_ms}` | dedup window and producer expiry |

Rules for revision `n + 1`: `prev` names revision `n` and the SHA-256 of its stored bytes;
`cluster`, `topic`, `topic_id`, `cg_size` and `producers` are unchanged; `partitions` does not
decrease. Producer rules decide whether a sequence is valid when a group's chain is replayed,
so they are fixed for the life of the topic. Partition `p` belongs to commit group
`<topic>.g<p div cg_size>`, see [ADR-006](adr/006-commit-groups.md).

Revision 1 of the golden topic:

<!-- golden:topic-rev -->
```json
{"agent":"agent-a","cg_size":1,"cluster":"c-golden","created_ms":1765411199000,"format":1,"max_record_bytes":1048576,"partitions":1,"producers":{"expiry_ms":604800000,"window":5},"retention_bytes":0,"retention_ms":0,"rev":1,"topic":"orders","topic_id":"01KC5BA60RXR00000000000000"}
```

## Segment format v1

A segment is an immutable object: a header, one or more blocks, and a footer. All integers are
big-endian. Segments carry no absolute offsets; the commit record that references a block
assigns them.

### Header

| Field | Size |
|---|---|
| magic `PIPBSEG1` | 8 |
| format version (`1`) | 2 |
| flags (bit 0: compressed blocks present; must be `0` in v1) | 2 |
| header length, magic through header CRC | 4 |
| writer epoch | 8 |
| created_ms | 8 |
| writer agent: length, bytes | 2 + n |
| intent count, then per intent: cg length, cg bytes, generation | 2 + k × (2 + n + 8) |
| CRC32C of everything above | 4 |

A commit at `(cg, gen)` may reference the segment only if `(cg, gen)` is one of its intents.
That is what makes garbage collection decidable: once every intent slot is filled, the segment
can never become committed. A segment that [several groups share](adr/040-groups-share-segments.md)
has an intent for each, and the newest epoch among their writers.

### Block

| Field | Size |
|---|---|
| block length, length field through CRC | 4 |
| block format (`1`) | 2 |
| codec (`0` none; `1` zstd is reserved) | 2 |
| topic: length, bytes | 2 + n |
| partition | 4 |
| producer ID | 16 |
| batch sequence | 8 |
| record count (at least 1) | 4 |
| payload length | 4 |
| payload: records | n |
| CRC32C of everything above in the block | 4 |

A block's byte range and SHA-256 cover the whole block, length field through CRC. Readers fetch a
block, or a few that lie next to each other, with a ranged GET and check the SHA-256 of each before
decoding any record.

### Record

All lengths are varints and must be minimally encoded, so every segment has one byte form.

| Field | Encoding |
|---|---|
| body length | uvarint |
| attributes (reserved, `0`) | uvarint |
| timestamp delta from the `created_ms` of the commit that names the block | zigzag varint |
| key length (`-1` = null key), key | zigzag varint + bytes |
| value length, value | uvarint + bytes |
| header count, then per header: key length, key, value length, value | uvarints + bytes |

### Footer

| Field | Size |
|---|---|
| per block: offset, length, SHA-256 | n × (8 + 4 + 32) |
| block count | 4 |
| footer length, index through trailing magic | 4 |
| CRC32C of the index, count and footer length | 4 |
| magic `PIPBEND1` | 8 |

The trailing magic detects truncation; the footer lets the verifier and GC scan a segment
without any commit record. A full decode checks the header CRC, the footer CRC, that blocks
tile the space between header and footer exactly, and every block's CRC and SHA-256.

## Simulation traces

A trace is one JSON object per line, in the order events ran. `ns` is virtual nanoseconds,
`lane` the node, client or component, `ev` the event, and `f` its fields in the order they
were written (strings, or integers for counts and durations in nanoseconds):

```json
{"ns":1394410114,"lane":"net","ev":"split","f":{"a":"agent-c,agent-b","b":"agent-a"}}
```

A run's trace hash is the SHA-256 of these bytes, so `zstd -dc trace.jsonl.zst | sha256sum`
recomputes it. `pipberry sim run --trace` prints the same events as text,
`<ns> <lane> <ev> k=v`.

[`schemas/trace.schema.json`](schemas/trace.schema.json) is the JSON Schema of one line: a
union on `ev`, where each event has one shape. It is generated from the table the simulator's
traces are tested against. Within version 1 events and optional fields may be added, so readers
skip what they do not know; renaming, removing or retyping one is a new version.

## Decision logs

Each draw that changed a run is a decision, one JSON object per line:

```json
{"seq":12,"stream":"faults/store","site":"store.lost_reply","n":40,"v":1}
```

`stream` is the entropy stream, `site` the decision, `n` how many calls that stream made at
that site before this one (fired or not), and `v` the value: 1 for a fault that fired, the
nanoseconds of a chosen delay, or the index of a choice. A driven replay matches decisions on
(stream, site, n). Where the log has none it takes the default: no fault, the shortest delay,
the first choice.

## Failure bundles

A bundle is a directory, `testdata/corpus/<scenario>-<seed>-<id>/` in the corpus:

| File | Holds |
|---|---|
| `bundle.json` | The manifest below, written last |
| `scenario.yaml` | The scenario file the run was built from |
| `decisions.jsonl.zst` | The decision log, zstd |
| `trace.jsonl.zst` | The trace, zstd; its SHA-256 is `trace_sha256` |

```json
{
  "bundle": 1,
  "id": "6ad4d8fb6fa1",
  "build": {"commit": "8a151c8…", "go": "go1.27.5", "sim": "0.1.0", "dirty": false},
  "scenario": {"id": "SC-11", "name": "retention-and-gc", "file": "scenario.yaml",
               "sha256": "…", "params": {"agents": 2, "partitions": 4, "features": ["…"]}},
  "profile": "s3-strong",
  "seed": "0x3",
  "plant": "gc-skips-slot-check",
  "replay": "seed",
  "expect": "violation",
  "decisions": "decisions.jsonl.zst",
  "decision_count": 214,
  "violation": {"invariant": "INV-10", "at_event": 5121, "virtual_ms": 9120, "detail": "…"},
  "events": 7311,
  "virtual_ms": 31002,
  "trace": "trace.jsonl.zst",
  "trace_sha256": "…",
  "minimized": null
}
```

`id` is the first 12 hex digits of SHA-256 over the scenario's hash, the seed and the plant,
each followed by a newline except the last. `seed` is lower case hex with `0x`. `replay` is
`seed` or `decisions`. `expect` is `violation` (the
bug is still there, as a planted one is, and the replay must fail with the same invariant) or
`clean` (a fixed bug, and the replay must pass). Readers reject unknown fields, a scenario or
trace that does not match its hash, an id that does not match, and decisions out of order,
repeated or not matching `decision_count`.

A minimized bundle holds a run made smaller:

```json
"minimized": {"events": 54, "faults": 1, "from_events": 4552}
```

It replays by decisions and is cut short after `events` events, which `events` at the top level
repeats. `faults` counts what was left of the injected faults and `from_events` is how long the
run was at first. Its `scenario.yaml` holds fixed values where the original had ranges.

## Golden vectors

`testdata/formats/snapshot` is a small valid bucket: one segment, a six-record chain for
group `orders.g0` that uses every record kind, the group's hint and its owner's heartbeat.
`testdata/formats/inline` is another, with a group of two partitions, an inline append and a
checkpoint that names it. Regenerate with `make golden` only together with a version bump and an
ADR.

The append record at generation 2, as stored:

<!-- golden:commit-append -->
```json
{"cg":"orders.g0","cluster":"c-golden","created_ms":1765411202000,"entries":[{"blocks":[{"producer":{"id":"0192f3a1-7c2e-7b44-9a1d-5f0c2b8e6d31","seq":0},"range":[66,84],"records":2,"segment":"seg/2025/12/11/00/agent-a-1-01KC5BA700ZW00000000000000.seg","sha256":"cbf6b31c33d86cc64f068c83ec649e1a3396c4100e1d8198c035a82cab2c667e"}],"offsets":{"first":0,"last":1},"partition":0,"topic":"orders"}],"epoch":1,"format":1,"gen":2,"kind":"append","prev":{"gen":1,"sha256":"6574ef1d4f309df91da26d0995fd06f731fbc7e1df2f99a5b8d2740f88e0024a"},"writer":{"agent":"agent-a","attempt":"01KC5BA7020800000000000000"}}
```

SHA-256 of each stored chain record:

<!-- golden:chain-hashes -->
```text
00000000000000000001 genesis      6574ef1d4f309df91da26d0995fd06f731fbc7e1df2f99a5b8d2740f88e0024a
00000000000000000002 append       d7fa5c79e4f63567fefb224ea07fda808f65b966e601ff9277f24aa02b4a8b33
00000000000000000003 epoch_change dc4246367d2fe02b9911494b5b4e9daa8e8a7d1050e0231739b656c0a905d549
00000000000000000004 trim         06fcc584c6a8cf727e7d636701937c52a36cc0a75d923bf709b2cf160cc0332a
00000000000000000005 seal         32f5e271e7a615369e7c72dd856daeeed7d50118aadeb58323c76e54cde70505
00000000000000000006 epoch_change 991da32543a6df97b6b83c8467f61e039fde261614a10d0e1597bca9b43c0a63
```

The segment it references (214 bytes: 66 header, 84 block, 64 footer):

<!-- golden:segment-hex -->
```text
50 49 50 42 53 45 47 31 00 01 00 00 00 00 00 42
00 00 00 00 00 00 00 01 00 00 01 9b 0a b5 1c 00
00 07 61 67 65 6e 74 2d 61 00 01 00 09 6f 72 64
65 72 73 2e 67 30 00 00 00 00 00 00 00 02 0d 3d
13 82 00 00 00 54 00 01 00 00 00 06 6f 72 64 65
72 73 00 00 00 00 01 92 f3 a1 7c 2e 7b 44 9a 1d
5f 0c 2b 8e 6d 31 00 00 00 00 00 00 00 00 00 00
00 02 00 00 00 1c 0c 00 00 04 6b 31 05 68 65 6c
6c 6f 00 0e 00 06 01 05 77 6f 72 6c 64 01 01 68
01 76 4a bf 7f ae 00 00 00 00 00 00 00 42 00 00
00 54 cb f6 b3 1c 33 d8 6c c6 4f 06 8c 83 ec 64
9e 1a 33 96 c4 10 0e 1d 81 98 c0 35 a8 2c ab 2c
66 7e 00 00 00 01 00 00 00 40 76 36 ee 39 50 49
50 42 45 4e 44 31
```
