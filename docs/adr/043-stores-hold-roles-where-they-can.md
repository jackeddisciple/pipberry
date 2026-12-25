# ADR-043: Stores hold roles to their limits where they can

- Status: Accepted
- Date: 2026-12-25

## Context

An agent never has to delete, a collector never has to write and a verifier does neither. The code
keeps to that through a guard around the store, but a guard does not help against a stolen key, or a
bug on the way around it. Stores can hold credentials to such limits too, and each does it its own way:
MinIO and AWS have policies, and only AWS lets them ask for `If-None-Match`. The API tokens of
Cloudflare R2 only tell reading from writing, while temporary credentials name single operations and
prefixes.

## Decision

- Four roles, `agent`, `collector`, `verifier` and `lab`, with credentials of their own. One table in
  a test says what each may do to each kind of key. The guard, the policies for MinIO and those for
  AWS are all held against it, and so is a real MinIO.
- MinIO and AWS have a set of policies each. MinIO refuses policies with `s3:if-none-match`. AWS
  answers 404 for a key that is not there only to those who may list the bucket, and does not say
  what a limit to a prefix does to that. Agents need the 404 to find the end of a log, so on AWS a
  role may list the bucket if it names no prefix.
- For R2, `pipberry storage credentials` signs temporary credentials for a role. The token that signs
  stays on a trusted machine. Agents read the result through `credential_process`, which all AWS
  tools have, so nothing in the agent knows of it.
- A profile says in `enforced` what the store itself holds a role to. Where that is no, the code is
  all there is, and nobody has to find that out on their own.
- `pipberry storage rights` tries what a role must not do, on keys nobody has: deletes that find
  nothing, and writes on the condition that the key is there with an ETag it cannot have. It shows on
  a bucket in use whether the credentials are as tight as they should be.

## Consequences

- An agent on MinIO or R2 could still overwrite a commit record if its code were wrong. Every write
  goes through the guard, which refuses anything but a create on such keys, and the verifier finds a
  record that was changed, as the next one has its hash.
- What is said about AWS comes from its documentation until somebody runs the check there. The
  profile says that too. R2 was tried, and keeps lists to the prefix as well, which its documentation
  leaves open.
- Credentials for R2 run out. Whoever runs agents on it has to renew a file. All that one token signs
  have its access key ID, and the AWS SDK keeps a signing key for as long as the ID is the same, so the
  adapter signs with a new one when the secret changes. A refusal halts a group, but not one of
  credentials that were due for renewal: the adapter takes that as no answer.

## Alternatives considered

- Bucket locks on R2 forbid overwriting and deleting below a prefix for a time. They would stop the
  collector as well, and an epoch change that is kept for good would need a lock of its own.
- An agent that signs its own temporary credentials: it would hold the token that can do everything.
- One set of policies for MinIO and AWS: neither the conditional writes of one nor the limit on lists
  of the other would be in it.
