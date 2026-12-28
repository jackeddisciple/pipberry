# Security

Please report a vulnerability in private,
[on GitHub](https://github.com/jackeddisciple/pipberry/security/advisories/new), and not in an issue. Say
what somebody could do with it and how to see it happen. A few commands, a failing test or a bucket from
`pipberry sim run --dump` are all fine.

One person maintains Pipberry, so please allow a few days for an answer. It says whether the report
holds and when to expect a fix. The advisory names you unless you would rather not be named.

## What gets fixed

The newest release. Before 1.0.0 nothing older gets patches.

## What counts

- A token that is good for more than its [scope](docs/operations/security.md#tokens), an answer without
  one where one is needed, or a [role](docs/operations/security.md#roles-in-the-bucket) that may do more
  than its row says.
- Credentials or records in a log, a metric or a trace.
- A request, a record or a bucket that crashes a program, makes it run out of memory or makes it do
  anything but its job. The verifier is meant for buckets that nobody trusts.
- A release whose [signatures](docs/install.md#is-it-the-real-one) hold although it was not built
  from this repository.

What somebody can do whose keys may delete or overwrite is among the [known limits](docs/limitations.md).
