# Logs

`pipberry server start` writes one JSON object per line to standard error. `telemetry.log_level` is
`info` and `telemetry.log_format` can be `text`. Keys, values and headers of records are never
logged, at any level and in any encoding.

| `msg` | Level | Says | Fields |
|---|---|---|---|
| `commit` | by outcome | How one try to fill a slot went | `cg`, `gen`, `epoch`, `attempt`, `kind`, `outcome`, `creates`, `requests`, `ms`, `segment` |
| `store request` | debug, or warn if the store failed | One HTTP request | `op`, `key`, `outcome`, `status`, `ms`, `attempt`, `request_id`, `err` |
| `store credentials` | warn | A request was not sent, as there were no credentials to be had | `key`, `attempt`, `err` |
| `group state` | info | A group changed its [state](metrics.md#groups) | `cg`, `state`, `was`, `epoch`, `head`, `reason` |
| `ownership` | info | A takeover or handoff was asked for | `cg`, `request`, `code`, `owner`, `epoch`, `reason` |
| `admin call` | info | Somebody created or altered a topic or moved a partition | `call`, `by` (the name of the token), `code`, `request` |
| `a token is over its limit` | warn | Its calls are sent away for now. Once a minute at most for each token | `token`, `limit` |
| `retention` | info | Records were trimmed | `topic`, `partition`, `before`, `log_start` |
| `log forgotten` | info | Another agent serves the group and nobody read it here for five minutes, so its [index](../protocols/read.md#offset-index) left the memory | `cg`, `appends` |
| `alert` | error | What an operator has to look at | `code`, `actor`, `reason`, and the objects it is about without the blocks in them |

Commits are `debug` if all went well, `info` if they were `readback_ours` or `fenced`, `warn` if
`uncertain` or `refused` and `error` if `impossible`. An agent without trouble logs nothing per append.

## From an error to its requests

An append that fails names the attempt that was made for it:

```
UNKNOWN_RESULT commit at 7 still ambiguous after 1m0s (attempt 01MAPYGHK9XYBA48FQ6GYHYQRR)
```

That ID is in the `commit` lines of the attempt, in the `store request` lines of its creates and
read-backs, and in the record as `writer.attempt` if it got there:

```sh
jq -c 'select(.attempt == "01MAPYGHK9XYBA48FQ6GYHYQRR")' agent.log
```

The `segment` of the commit line leads to the upload of its blocks, which several groups may share.
`request_id` is what the store calls the request, for its own logs or its support.
