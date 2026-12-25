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

- A token of another scope gets `permission_denied`, and one nobody knows `unauthenticated`.
  `pipberry_refused_calls_total` counts both.
- Every admin call is in the [log](logs.md) with the name of its token.
- A line with nothing but a token in it is good for everything, and so are the tokens in
  `PIPBERRY_SERVER_TOKENS`. They are there for tests and for what was set up before scopes.
- Without tokens the API is open, and the agent warns if it listens beyond loopback.
- Give all agents the same file. One that forwards a produce sends the client's token along.

The scopes are for the whole cluster. There are none for single topics yet.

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
