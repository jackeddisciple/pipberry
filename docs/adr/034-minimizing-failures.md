# ADR-034: Failures shrink by delta debugging over decisions and the scenario

- Status: Accepted
- Date: 2026-12-22

## Context

A failing run has thousands of events and dozens of faults, and most of them do not matter. A
reviewer needs the few that do.

## Decision

- The minimizer reruns the failure with something taken away, and keeps the change if the same
  invariant still breaks, no later than it did. It removes faults in halving chunks (Zeller
  and Hildebrandt's delta debugging), drops scenario sections, lowers counts, shortens delays
  and outages, moves a fault to an earlier request, and cuts the run right after the violation.
- When no single change helps, it tries small random combinations, drawn from the run's seed.
- If more than a tenth of the run is left then, it starts over and keeps a client of each kind.
  Without any only the probes at the end can show a bug, and that may take more of everything else.
- It first writes down every value the seed drew, as a scenario of fixed values. That scenario
  is then edited like any other, and it ends up in the small bundle as a normal file.
- Changes are tried 16 at a time however many workers there are, so the result does not depend
  on the machine, unless a history check there runs out of its 10 seconds. The budget is 2,000
  reruns.
- A minimized bundle replays by decisions and stops after `minimized.events` events. What only
  holds at rest is not checked on a run cut short.

## Consequences

- Every planted bug shrinks by at least 90%, most to under 100 events with one fault or none
  ([sizes](../evidence/bug-zoo.md)). A test holds the 90%.
- The result is small, not the smallest: a different order of changes can end elsewhere.
- Drawing and building a scenario are now separate steps, and the order of the draws is part of
  what a seed means.

## Alternatives considered

- Editing the decision log only: faults go, but the clients and the work around them stay.
- Trying other seeds of a smaller scenario: often smaller still, but it is another failure, not
  the one that was found.
