# ADR-032: Runs are judged as they go, and again from what clients saw

- Status: Accepted
- Date: 2026-12-22

## Context

Checking the store's final contents finds that something broke, but not when, and misses what
a later write covers up. It also cannot see the promises made to clients: that an append
acknowledged before another began has the lower offset, or that a fresh read shows every
append acknowledged before it. And a check nobody has seen fail proves little.

## Decision

- The simulator checks each invariant at the event that could break it: a record landing, a
  delete, a recovery, an acknowledgement, a fetch answered. The end of a run is left with what
  only holds at rest.
- Once faults stop, a probe writes to every group. Each must find an owner and acknowledge it,
  and no machine may still owe an answer, or the run fails INV-15.
- Every client's calls and answers form a history, kept apart from the simulator's own state.
  Porcupine checks each partition for linearizability on its own, with a model written from the
  read and commit contracts (INV-03). Calls that never returned may have happened at any later
  time or not at all. Cached reads only promise a prefix, so they are checked for that, and how
  stale they were is measured.
- A search tries every place for every append nobody answered, and their number is what makes it
  explode. So what needs no search goes first: a record nobody had sent, two records at one
  offset, an end past everything sent or behind one already told. The search is then told where
  a read saw an unanswered append, and which holes the unseen ones could fill. A property test
  holds both to what a plain search finds.
- A check has a budget of 2,000 operations and 10 seconds a partition. One that runs out is
  inconclusive: it is reported, and it is not a pass.
- There is a planted bug for each invariant. Those in the core need the `planted` build tag, and
  release builds compile none of them. A test turns each on and demands that its invariant is
  the one that breaks.

## Consequences

- A violation names the event it happened at, so a run can be cut there.
- The history checker needs github.com/anishathalye/porcupine (MIT, no dependencies): a proven
  linearizability checker, which is not something to write twice. It is used only by
  `internal/check/linear`, never by the engine.
- Writing the model down found a gap in the read contract: a fresh read cut short by
  `max_bytes` reports the high watermark it knew, which may be older than the call. The read
  protocol now says so.
- Checking online costs little: the reference model already held every record, and the final
  replay is now a comparison.

## Alternatives considered

- Checking the whole log as one history: partitions are independent, and the cost of a check
  grows much faster than its length.
- Planting bugs with patches applied before a build: they rot silently, while a build tag keeps
  them compiling and tested.
- Elle or Jepsen's checkers: built for transactions and a JVM, for histories we do not have.
