# ADR-013: The hint is advisory only

- Status: Accepted
- Date: 2026-12-12

## Context

Recovery has to find a group's head before it can replay anything. A LIST of `log/` costs a
class A request per page and may lag on some providers. A small object that remembers the head
would let recovery fetch records directly, but it is overwritten in place, written only best
effort, and can be stale, missing, corrupt or simply wrong after a crash between a commit and
its hint update.

## Decision

- `cg/<cg>/hint.json` holds `{head_at_least, latest_ckpt, epoch, owner, updated_ms}` plus
  `format`, `cluster` and `cg`, in canonical JSON.
- Recovery may use `head_at_least` only to choose which records to GET instead of listing.
  Every record it fetches is still validated against the chain, and GET probes past the last
  fetched record decide where the chain ends.
- Nothing reads ownership, epochs, offsets or producer state from the hint. A hint for another
  cluster or group, or one that does not decode, is ignored.
- A hint that is too high costs GETs that answer 404. One that is too low costs probes. Either
  way the recovered state is the same as with no hint at all.

## Consequences

- A lost, stale or forged hint can never change what recovery returns. Tests plant honest,
  stale, too high, garbled and foreign hints and require identical state every time.
- Writing the hint is housekeeping: it may fail, lag or be skipped without affecting any
  acknowledged write. The owner rewrites it every 64 commits, or 10 s after the first commit
  since the last write, with If-Match on the ETag it last wrote or recovery read. A 412 is read
  once: a hint naming a later head is left alone, an older one replaced. Any other failure
  drops the write until the next one.
- A missing record below `head_at_least` while a later one exists is a hole in an
  authoritative chain, so recovery halts there instead of trusting either side.

## Alternatives considered

- Trusting the hint for the head: a stale hint would make recovery rebuild an old state and a
  writer reuse a filled slot, which the commit point would reject, but only after a wasted
  attempt and a confusing step down.
- No hint, always LIST: correct, but every cold recovery pays a LIST, and on lagging providers
  more probes.
