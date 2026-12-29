# Security

## Tokens

```sh
pipberry token new orders-app --allow produce >> tokens   # the token itself goes to standard error
```

`server.tokens_file` has a line for each token: a name, what it is good for and a hash, so the file
gives nothing away. Agents look at it at most once a second. A new line lets a token in and a deleted
one takes it back, without a restart. A file with a mistake in it changes nothing: the agent logs
`changed files are no good` and goes on with the old lines.

| Scope | Calls |
|---|---|
| `produce` | `Produce` |
| `consume` | `Fetch`, `FetchOffset`, `CommitOffset` |
| `admin` | `CreateTopic`, `AlterTopic`, `TakeOverPartition`, `HandOffPartition` |
| `metrics` | `GET /metrics`, of agents and of `gc run --listen` |
| any but `metrics` | `ListTopics` and everything that starts with `Describe` |

- A token of another scope gets `permission_denied`, and one nobody knows `unauthenticated`, both
  before the agent reads more than the headers. `pipberry_refused_calls_total` counts them.
- Every admin call is in the [log](logs.md) with the name of its token.
- A line with nothing but a token in it is good for everything, and so are the tokens in
  `PIPBERRY_SERVER_TOKENS`. They are there for tests and for what was set up before scopes.
- Without tokens the API is open, and the agent warns if it listens beyond loopback.
- Give all agents the same file. One that forwards a produce sends the client's token along.
- Pages in a browser get no answer unless `server.allow_origins` has their [origin](../api.md#from-a-browser).

### Limits

A token can also be held to some topics, and to so much a second or a day:

```sh
pipberry token new ada --allow produce,consume --topics 'ada.*,shared' \
  --open 16 --calls 20/s --write 1MiB/s,1GiB/day --read 4MiB/s >> tokens
```

| Limit | |
|---|---|
| `topics` | Topics by name, or by how their names begin. Others get `permission_denied` and are in no list |
| `open` | Calls at the same time. A fetch that waits for records is one of them |
| `calls` | Calls a second, a day or both |
| `write`, `read` | Bytes of records, measured as in a [batch](../sdk.md#producer-rules) |

- What a second allows may come at once. A call beyond it waits for its turn, for up to a second.
- After that, or once a day is used up, the answer is `resource_exhausted`, HTTP 429, with the limit in
  its message and the seconds to wait in `Retry-After`. Nothing was written. The SDKs come back by
  themselves when it is time, or fail if that is too long.
- Days begin at midnight UTC. A batch that is larger than what is left of one is refused whole.
- Each agent counts for itself, and from zero after a restart. With three agents a token may get three
  times as much.
- What is sent again counts again. A produce that is [forwarded](../api.md#results) counts on both agents.
- There are none for `metrics`, so Prometheus wants a token of its own.
- Agents up to 0.1.9 call a file with limits no good and keep the lines they have. Upgrade all first.

## TLS

```yaml
server:
  advertise_url: https://agent-1.example.com:9090
  tls_cert_file: /etc/pipberry/tls/agent.pem     # the whole chain
  tls_key_file: /etc/pipberry/tls/agent.key
  tls_client_ca_file: /etc/pipberry/tls/ca.pem   # optional: clients need a certificate too
  tls_ca_file: /etc/pipberry/tls/ca.pem          # optional: who signed those of the other agents
```

With a certificate the agent speaks nothing but TLS 1.2 or later: the API, `/metrics` and `/healthz`
alike, over HTTP/2 and HTTP/1.1. `gc run --listen` does the same with the same settings.

- **Renewal.** The files are looked at again as clients connect, at most once a second, so a renewed
  certificate needs no restart. If the new files are no good, or only one of the two is there yet,
  the agent logs `changed files are no good` and keeps the certificate it has.
- **Client certificates.** With `tls_client_ca_file` nobody gets an answer without one, and that goes
  for Prometheus and health checks too. Tokens still apply on top.
- **Between agents.** Agents talk to each other only with `server.forward_to_owner`. They show their
  own certificate then, so it has to be good for clients as well as servers. What came in over TLS is
  never passed on without: the client gets the redirect instead.
- **Names.** The certificate has to name the host in `advertise_url`, which clients are sent to.

Clients trust the CAs of their host. For another one:

```sh
export PIPBERRY_SERVER=https://agent-1.example.com:9090 PIPBERRY_CA_FILE=ca.pem
export PIPBERRY_CERT_FILE=app.pem PIPBERRY_KEY_FILE=app.key   # if agents ask for one
```

In Go that is `pipberry.WithTLS(&tls.Config{...})`.

**Moving a running cluster to TLS.** Give clients the CA and the `http` addresses of all agents first:
they follow an `http` agent to an `https` one, and never the other way. Then restart one agent after
the other with a certificate and an `https` address, a minute apart, as clients ask every 30 s where
the agents are. Give them the new addresses last.

**To the bucket** the scheme of `storage.endpoint` decides. A store behind a private CA is named the
way AWS tools do it, with `AWS_CA_BUNDLE=/path/to/ca.pem`, for agents and the verifier alike.

## Roles in the bucket

Each part of Pipberry gets by with less than the whole bucket. Give each its own credentials:

| Role | May | May not |
|---|---|---|
| `agent` | read, list and create below the prefix, overwrite hints and heartbeats | delete, or overwrite anything else |
| `collector` | read and list below the prefix, delete segments, commit records and checkpoints | write, or delete anything else |
| `verifier` | read and list below the prefix | write or delete |
| `lab` | everything, in a bucket that is there for tests | touch the bucket of a cluster |

Pipberry's code keeps to this whatever the credentials are good for. The store can hold a role to
most of it as well, so that neither a bug nor a stolen key can do more. How far that goes is in each
[profile](../../profiles):

| Held to it by the store | MinIO | Cloudflare R2 | AWS S3 |
|---|---|---|---|
| An agent never deletes | yes | yes | yes |
| An agent overwrites nothing but hints and heartbeats | no | no | yes |
| A collector never writes | yes | yes | yes |
| A collector deletes only what it collects | yes | no | yes |
| A verifier only reads | yes | yes | yes |
| Nobody reads, writes or deletes outside the prefix | yes | yes | yes |
| Nobody lists outside the prefix | yes | yes | no |

For MinIO that is tried by `make test-int`, and for R2 it was tried by hand with the credentials below.
For AWS it is what the documentation says. Every role can see the names of all keys in a bucket there,
so give a cluster a bucket to itself.

`pipberry storage rights` finds out what is true of the credentials at hand:

```
$ pipberry storage rights agent --config pipberry.yaml
agent deletes nothing                              the store holds it to that
agent overwrites nothing but hints and heartbeats  only Pipberry's own code does, put seg/rights-297bf7656ea9732b got through
agent touches nothing outside its prefix           the store holds it to that
agent lists nothing outside its prefix             the store holds it to that
```

It tries what the role must not do on keys nobody has, for the collector with the credentials of
`gc run`. That changes nothing even where it gets through, so it is safe on a bucket in use. Exit
status is 1 if the credentials are good for more than the profile says.

**MinIO.** A user and a policy for each role:

```sh
pipberry storage policy agent --config pipberry.yaml > agent.json
mc admin policy create minio pipberry-agent agent.json
mc admin user add minio pipberry-agent "$SECRET"
mc admin policy attach minio pipberry-agent --user pipberry-agent
```

**AWS S3.** `storage policy` prints the policy of an IAM role the same way. The bucket gets one too,
which holds whatever other policies allow: authoritative keys are only ever created, nobody but the
collector deletes, and nothing goes over plain HTTP.

```sh
pipberry storage policy bucket --config pipberry.yaml --collector arn:aws:iam::111122223333:role/pipberry-gc
```

**Cloudflare R2.** API tokens only tell reading from writing, so one that lets an agent write lets it
delete as well. Temporary credentials are finer, and can be signed without asking Cloudflare. Keep a
token that may read and write the bucket on one trusted machine, and sign there:

```sh
umask 077
export PIPBERRY_S3_ACCESS_KEY=... PIPBERRY_S3_SECRET_KEY=...
pipberry storage credentials agent --config pipberry.yaml --ttl 48h > r2-agent.json
```

The agent takes them from `~/.aws/config`, with its own `PIPBERRY_S3_` variables unset:

```ini
[default]
credential_process = cat /etc/pipberry/r2-agent.json
```

It reads the file again when they have five minutes left, so replace it once a day. If that comes too
late, appends fail until it is done, and nothing has to be restarted. Taking the token back ends
everything signed with it. A verifier can also have a token of its own that only reads.

## Checklist

Before a cluster holds anything that matters:

| | How to see it |
|---|---|
| Agents and the collector's `--listen` speak TLS | `curl http://<agent>:9090/healthz` gets no answer that makes sense |
| Everybody who calls has a token with no more scopes than it needs | no bare tokens in the file, `PIPBERRY_SERVER_TOKENS` is unset, no warning about an open API at startup |
| Agents, the collector and the verifier have credentials of their own | `pipberry storage rights` ends with 0 for each of them |
| The keys of the bucket's administrator are on none of these machines | the same |
| The bucket is not public, and `storage.endpoint` is `https` | the provider's console |
| The store encrypts what is on its disks | R2 and S3 always do. MinIO needs a key server first, and `mc encrypt info <bucket>` says if it does |
| No lifecycle rule expires objects | the provider's console; one that aborts old uploads is fine |
| Versioning is off | otherwise what the collector deletes stays, and is paid for |

What the code promises is tested on every push: that no token gets past its scopes, that nothing
that came in over TLS goes on without, that MinIO holds each role to its policy, that no record gets
into a log, metric or trace, and that no dependency has a known hole Pipberry could fall into. Every
night the API, the tokens file and all decoders are fuzzed for half an hour on each of four machines.
