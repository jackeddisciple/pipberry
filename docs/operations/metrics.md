# Metrics

Every agent serves `GET /metrics` in the Prometheus text format, to who has a token with the
[scope](security.md#tokens) `metrics` if the API needs any. A scrape asks nothing of the object store. The collector serves its own with
`pipberry gc run --every 1h --listen :9091`.

## Appends

| Metric | Type | Labels | |
|---|---|---|---|
| `pipberry_appends_total` | counter | `result` | Appends by what the client heard. One that is forwarded counts at both agents |
| `pipberry_append_latency_seconds` | histogram | `stage` | Time committed appends spent in each stage |
| `pipberry_commit_outcomes_total` | counter | `outcome` | How tries to fill a slot of a log went |
| `pipberry_buffer_bytes` | gauge | `scope`, `cg` | Appends without an answer yet, of the agent and of each group |
| `pipberry_buffer_limit_bytes` | gauge | `scope` | What they may add up to. Past that appends are refused |

| `result` | |
|---|---|
| `committed`, `duplicate` | In the log, now or since an earlier try |
| `unavailable` | Not in the log. The store or the agent could not take it |
| `unknown_result` | Perhaps in the log. The client has to repeat it |
| `gave_up` | The client was gone before there was an answer |
| `not_owner` | Another agent has the group, and the client was told which |
| `out_of_order_sequence`, `unknown_producer`, `invalid_request`, `topic_not_found` | The request was wrong |

An append goes through these stages, and `all` is the whole way from request to answer:

| `stage` | From | To |
|---|---|---|
| `wait` | the request | its batch is full or due |
| `segment` | | its blocks are stored. Inline ones skip this |
| `commit` | | the store has the record, or gave no clear answer |
| `readback` | the first look at a slot nobody is sure about | it is decided |

| `outcome` | The record is |
|---|---|
| `committed` | in the log, and the store said so |
| `readback_ours` | in the log, and a read found it there after an answer got lost |
| `fenced` | not in the log: another agent owns the group now |
| `uncertain` | one or the other, and the store would not say in time. Once it does, the same attempt counts again as what it was |
| `refused` | not in the log: the store or the budget turned it down |
| `impossible` | where the protocol cannot have put it. [Stop and look](runbooks.md#impossible-commit) |

## Groups

| Metric | Type | Labels | |
|---|---|---|---|
| `pipberry_group_state` | gauge | `cg`, `state` | 1 for the state the group is in at this agent |
| `pipberry_head_generation` | gauge | `cg` | The newest record of a log, from its owner |
| `pipberry_epoch` | gauge | `cg` | Its epoch, from its owner |
| `pipberry_takeovers_total` | counter | `cg`, `reason` | The agent took the group: `takeover` from an owner that was gone, or `handoff` |
| `pipberry_stepdowns_total` | counter | `cg`, `reason` | The agent stopped serving it: `fenced` by another, `handoff`, or `halted` over an error |
| `pipberry_cluster_groups` | gauge | `owned` | Groups by whether an agent that is up owns them. One that died has no metrics, so every agent counts all |
| `pipberry_cluster_agents` | gauge | `state` | Agents that are `live`, `leaving` or `dead` |
| `pipberry_alerts_total` | counter | `code` | What an operator has to look at. The [log](runbooks.md) has the details |
| `pipberry_refused_calls_total` | counter | `reason` | Requests turned away because they had no good token (`unauthenticated`), one for something else (`permission_denied`) or one over its [limits](security.md#limits) (`resource_exhausted`) |

| `state` | |
|---|---|
| `serving` | The agent owns the group and takes appends |
| `uncertain` | It owns it and does not know yet whether its last record is in the log |
| `bootstrapping`, `recovering`, `taking_over`, `sealing` | On the way to one of the others |
| `fenced` | Another agent owns it, or nobody after a handoff |
| `halted` | Stopped over an error, and the log says which |

## Fetches

| Metric | Type | Labels | |
|---|---|---|---|
| `pipberry_fetch_latency_seconds` | histogram | `mode` | Time fetches took that brought records, without the wait for new ones |
| `pipberry_cache_hits_total`, `pipberry_cache_misses_total` | counter | | Blocks that fetches found in the [read cache](../protocols/read.md#serving-a-fetch), and those that were not there yet. Fetches that want the same one at once share a GET |
| `pipberry_cache_bytes`, `pipberry_cache_limit_bytes` | gauge | | Memory it takes and may take |
| `pipberry_cache_evictions_total` | counter | | Blocks it let go of for others |

## The store and the bill

| Metric | Type | Labels | |
|---|---|---|---|
| `pipberry_store_requests_total` | counter | `op`, `outcome`, `prefix_class`, `billing_class` | Requests sent, SDK retries included |
| `pipberry_store_bytes_total` | counter | `op`, `prefix_class` | Size of the objects sent and received |
| `pipberry_store_latency_seconds` | histogram | `op`, `prefix_class` | Time until the store began to answer, or until it was given up |
| `pipberry_estimated_cost_usd_total` | counter | `op`, `provider` | What the requests cost at the list prices of each provider, before any free tier |
| `pipberry_budget_used_ratio` | gauge | `provider`, `billing_class`, `window` | How much of the caps of the `run` and the limit of the `month` is gone, if there are any |

`prefix_class` says what a request was for: `commit`, `segment`, `checkpoint`, `hint`, `heartbeat`,
`topic`, `offset` or `cluster`.

| `outcome` | |
|---|---|
| `ok` | |
| `not_found`, `precondition_failed` | The answer agents asked for: is there a next record, is this slot still empty |
| `ambiguous` | No complete answer, so a write may have happened or not |
| `throttled`, `transient`, `conflict` | The store said to try again |
| `fatal` | It said no: credentials, a policy or a missing bucket |

## Garbage

| Metric | Type | Labels | |
|---|---|---|---|
| `pipberry_orphan_segments` | gauge | `class` | Segments without a commit that the last run left: `collectable`, `open_slot` or `unreadable`. It does not look at those younger than its grace |
| `pipberry_gc_deleted_bytes_total` | counter | `class` | Size of the segments deleted: `orphan` or `trimmed` |
| `pipberry_gc_deleted_objects_total` | counter | `class` | Those, records and checkpoints that were `pruned`, and an unfinished `upload` |
| `pipberry_gc_runs_total` | counter | `result` | Runs that deleted all they wanted to, and those that `failed` to |
| `pipberry_gc_last_success_timestamp_seconds` | gauge | | When the last good one was over |

## The process

`pipberry_agent_info` has the agent, cluster and version as labels. `process_*` and `go_*` are the
usual ones: CPU, memory, open files, goroutines and the start time. Memory in use and open files are
known on Linux only.
