# Operating Pipberry

| | |
|---|---|
| [Metrics](metrics.md) | What agents and collectors say at `/metrics` |
| [Logs](logs.md) | One JSON object per line, and how an attempt ID leads from an error to its requests |
| [Traces](traces.md) | Where the time of one append went |
| [Runbooks](runbooks.md) | What to do about each alert |
| [Security](security.md) | Tokens, TLS, who may do what in the bucket, and a checklist |

## How much memory an agent needs

It holds a read cache (`read.cache`, 256 MiB unless set), what is on its way to the store, and an
index of every log that it serves or that somebody reads from it: 128 bytes for each batch a producer
sent, for as long as the log keeps it. A hundred batches a second kept for a week make 7.7 GB, on the
agents that serve them together. Allow for a little more than twice the sum, as Go collects garbage
only when the heap has doubled. `go_heap_live_bytes` and `go_memory_bytes` say what it is right now.

## The dashboard

```sh
make observe-up    # Prometheus, Grafana and Jaeger in Docker, for agents on this machine
```

Then open http://127.0.0.1:13000/d/pipberry. It answers four questions, a row each: is every group
owned and committing, how close are appends to their latency objective, what does it cost, and was
anything ever ambiguous or fenced.

Prometheus asks the agent at port 9090. Others go into
[targets.yml](../../deploy/prometheus/targets.yml), which it reads again when it changes. An agent on
Linux has to listen on more than 127.0.0.1 to be reached from a container.

In a Prometheus and Grafana of your own, use [the alerts](../../deploy/prometheus/pipberry.rules.yml)
and import [the dashboard](../../deploy/grafana/dashboards/pipberry.json).
