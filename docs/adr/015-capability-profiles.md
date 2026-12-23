# ADR-015: Provider support decided by lab-backed capability profiles

- Status: Accepted
- Date: 2026-12-12, accepted 2026-12-23 with the first lab results

## Context

Every safety argument in Pipberry rests on capabilities C1 to C7 of the object store, above all
C1 (atomic create-if-absent) and C2 (read-after-write). "S3-compatible" promises an API, not
behavior. Providers differ in whether conditional writes exist, how 409s and 412s are used, how
fast LIST converges, and what a HEAD error looks like. Documentation can be wrong or out of date,
and a provider that silently violates C1 loses acknowledged data.

## Decision

- Each provider has a dated capability profile (`profiles/<provider>.yaml`). It records what the
  documentation claims, what was measured (trials, writers, stale reads, ambiguous outcomes
  resolved by read-back, latency), the free tier, dated prices, and a verdict for authoritative
  mode: `supported`, `experimental`, `unsupported` or `not_tested`.
- Profiles are parsed strictly: unknown fields, missing sources and impossible counts are errors.
  Any observed C1 or C2 violation forces the verdict to `unsupported`. `supported` takes two
  independent runs on a plain bucket that pass every suite the commit protocol rests on and agree
  with each other. Anything in between is `experimental`.
- The [provider lab](../provider-lab.md) measures. Its raw results are committed, and the
  observed half of a profile and the published matrix are generated from them, never written by
  hand. A test fails when they differ.
- A run on a provider that can send a bill needs the most it may cost, given by a person. The
  request caps follow from that amount and the profile's prices.
- Pipberry refuses a provider whose profile says `unsupported` unless an explicit unsafe flag is
  set, and says so whenever it runs that way.
- The same conformance suite runs against the in-memory store and every real provider. Before a
  suite can judge a provider, it must fail each broken in-memory profile on exactly that
  profile's cases.
- `pipberry storage check` is the quick, local version of this evidence. It probes C1 to C7 on
  one bucket and prints a verdict and the requests it used. It refuses non-local endpoints unless
  a spend flag is set.

## Consequences

- MinIO, R2 and AWS S3 start at `not_tested`. Support is claimed only after lab runs exist, and
  MinIO was the first to have them, Cloudflare R2 the second.
- Results hold for the revision of the suites that made them. Runs of different revisions are not
  mixed, so changing a suite means running it again before the matrix can be published.
- A failure the suite finds is either a profile fact or a layout constraint, never a silent
  workaround. MinIO dropping keys from LIST when one key is another's directory became a key
  layout test.
- Free tiers and behavior change, so profiles carry dates and suite revisions and must be
  re-measured.

## Alternatives considered

- Trust the S3 API contract: cheapest, but this is exactly the assumption that loses data on a
  provider with eventual creates.
- A hard-coded allowlist of providers: no evidence, can't tell a configuration problem from a
  semantic one, and goes stale silently.
- Only probing at startup: catches gross breakage, but a short probe cannot measure rare races,
  and running it on every start costs requests on paid providers.
