# ADR-033: Each trace event has one shape, and the inspector reads only that

- Status: Accepted
- Date: 2026-12-22, the page replaced by [ADR-028](028-one-page-to-look-at-a-run.md) on 2026-12-29

## Context

A bundle's trace is thousands of lines. Following a failure needs a view of who did what to
which object and when. Such a view, and any tool written later in another language, has to
rely on what the lines mean.

## Decision

- Every trace event has one shape, declared in a table in `internal/trace`. The simulator's
  traces are tested against it, and `docs/schemas/trace.schema.json` is generated from it.
  Adding an event or an optional field keeps the version; changing or removing one bumps it.
- `pipberry sim inspect` turns a bundle's trace into a timeline: a lane for each agent, client,
  the store and the network, with writes and their outcomes, new epochs, acknowledgements,
  faults and the violation. Machine steps, messages and lookups are there but hidden at first.
- `--html` writes the same timeline as one page with nothing to fetch, so it can be attached to an
  issue and opened anywhere. Marks differ in shape as well as color.
- `pipberry sim diff` aligns two timelines with Myers' algorithm in linear space. Entries are
  compared by what happened, not by time or random IDs. With one bundle it compares the
  recorded run with a replay by this build, as before and after a fix.

## Consequences

- A change to an event breaks a test before it breaks a reader.
- The inspector works from the trace alone, so it can read bundles from other builds.
- An interactive viewer could be built on the schema without touching the simulator, and was.

## Alternatives considered

- Rendering from the simulator's memory during a replay: richer, but useless for a bundle that
  no longer replays on this build.
- A line diff of the two traces: every timestamp after the first change differs, so everything
  would.
