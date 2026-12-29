# Playground

A Pipberry for people who have not installed one. Whoever asks gets a topic and a token for it, and at
midnight UTC all of it begins anew. It is the same agent as everywhere else, with
[one small program](../deploy/playground) around it and a MinIO next to it.

None is open to everybody right now. One of your own takes two commands.

## Run one

With Docker, in a clone of the repository:

```sh
docker compose -f deploy/playground/docker-compose.yml up -d --build
curl -X POST http://127.0.0.1:19190/token
```

Or open <http://127.0.0.1:19190>, press the button and paste what the page shows: five orders written and
read back with the command line, or a batch sent twice with curl and written once.

So far only your own machine reaches it. A tunnel lets everybody else in:

```sh
docker compose -f deploy/playground/docker-compose.yml --profile tunnel up -d --build
docker compose -f deploy/playground/docker-compose.yml logs tunnel   # says at what address
```

This is a [quick tunnel](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/do-more-with-tunnels/trycloudflare/)
of Cloudflare. It needs no account, takes 200 requests at a time and has another address whenever it
starts. If you have a domain at Cloudflare, make a tunnel there that leads to `http://playground:9090` and
start with its `TUNNEL_TOKEN`: that address stays.

## What a visitor gets

| | |
|---|---|
| Topic | `guest-<random>.orders` with three partitions. No other token reads it, writes to it or sees its name |
| Token | Good for `produce` and `consume` until midnight UTC |
| Calls | 20 a second, 10,000 a day, 8 at a time |
| Writes | 256 KiB a second, 32 MiB a day |
| Reads | 1 MiB a second, 256 MiB a day |

These are the [limits](operations/security.md#limits) any token can have. Whoever goes over one is told when
to come back, and both SDKs do. There are 200 tokens a day, and three for one address.
`--limits`, `--tokens` and `--per-address` change that, in the `command` of the compose file.

One visitor cannot use up what is another's. In the test of that, three take all they can get on 64
connections each and never wait when they are told to. A fourth meanwhile writes every tenth of a second, is
not refused a single time and reads everything back in order.

## What happens at midnight

Every day is a cluster of its own, under a prefix of its own in the bucket. When a day is over its agent is
closed, the next one starts below the next prefix, and nobody knows the old tokens any more.

No code of Pipberry deletes a day. The bucket has a rule by which MinIO itself removes what is older than a
day, so there are never more than two days on the disk. If all 200 visitors use up everything they have, that is
about 48 GB, most of it for the many small commits. Give it a smaller number of tokens if you have less.

A restart within the day changes nothing. The tokens are kept in the bucket too, as hashes.

## What it keeps to itself

- It takes no other store than a MinIO next to it, on the same machine or in the same network of containers.
  No flag changes that, so it cannot run up a bill.
- MinIO is on a network that nothing else is on, not even the tunnel.
- Addresses are counted so that nobody takes all the tokens. They are held in memory for the day and are
  not written down.
- Whoever runs it can read what visitors write. The page tells them.

## How it is

`GET /status` says how many tokens are left and until when, to any page that asks:

```json
{"tokens": 5, "left": 195, "until": "2026-12-30T00:00:00Z"}
```
