# ADR-042: Telemetry is made of what writers tell

- Status: Accepted
- Date: 2026-12-25

## Context

Operators need latency by stage, commit outcomes, logs and traces that agree with each other. The
stages of an append happen inside the writer, which is a pure state machine: it has no logger, no
clock but `env.Now()` and no dependencies, and what it does has to replay from a seed.

## Decision

- The writer tells its host how each attempt went (`writer.Attempt`) and where it is at
  (`writer.Standing`), and gives clients the same attempt with their answer. The agent makes metrics,
  log lines and spans of these. The three cannot disagree, and the simulator checks what is told
  against the chain that comes out.
- Spans are made once an append is over, with the times the writer noted. So whether it is traced is
  decided when its outcome is known: trouble always is, the rest by a share.
- The Prometheus text format is written by `internal/metrics`. It is a few lines, and a client
  library would bring a registry that nothing here needs.
- Traces go out through the OpenTelemetry SDK, the one new dependency: batching, retries and the
  variables collectors are set up with are not worth writing again. Only `internal/server` uses it.
- Keys, values and headers of records never go into logs, spans or metrics. Alerts used to log a
  record as it is stored, which since inline commits has the records in it. Now they leave its blocks
  out, and tests search everything that is logged and traced for what was written.

## Consequences

- An attempt that stays uncertain is told twice, once as that and once as what it was.
- What an append waited before the writer had it, such as for a group to open, is the gap at the
  start of its trace.
- An append that is traced costs its agent about 6 µs for that, and one that is not 1.4 µs, on an M1.
  Without a collector in the config it is nothing.

## Alternatives considered

- Hooks in the core that log or count: every one of them would be an effect the simulator has to
  carry, and they could change what a seed does.
- Spans that are open while the append runs: the share to keep would have to be drawn before anybody
  knows which ones matter.
