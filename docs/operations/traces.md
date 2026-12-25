# Traces

With `telemetry.otlp_endpoint` set to an OpenTelemetry collector, an agent sends it spans over OTLP
and HTTP. Jaeger is one: `make observe-up` starts it, and Prometheus and Grafana with it.

```
append            142 ms   RESULT, group, generation, epoch, attempt, outcome
├─ batch          120 ms   waits for its batch to be full or due
├─ segment upload  12 ms   its blocks are stored. Inline ones skip this
├─ commit create    9 ms   the record is created
└─ read back               only if the store gave no clear answer
```

Every span has `pipberry.cg`, `pipberry.generation`, `pipberry.epoch` and `pipberry.attempt`, the
same as in the [logs](logs.md). The `append` also has the topic, partition, number of records and
result. No span has keys, values or headers of records.

What is traced:

- every append whose commit was `readback_ours`, `fenced`, `uncertain`, `refused` or `impossible`;
- every append of a caller that traces it, by its `traceparent` header. The spans are part of the
  caller's trace;
- `telemetry.trace_ratio` of the others, 10% by default.

`OTEL_EXPORTER_OTLP_HEADERS` and the other variables of the OpenTelemetry SDK work as they do
elsewhere, for collectors that want a key.
