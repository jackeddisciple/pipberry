# Operating Pipberry

| | |
|---|---|
| [Metrics](metrics.md) | What agents and collectors say at `/metrics` |
| [Logs](logs.md) | One JSON object per line, and how an attempt ID leads from an error to its requests |
| [Traces](traces.md) | Where the time of one append went |
| [Runbooks](runbooks.md) | What to do about each alert |
| [Security](security.md) | Tokens, TLS, who may do what in the bucket, and a checklist |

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
