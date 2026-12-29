# TypeScript SDK

`@pipberry/client` runs in Node 22 and later, in browsers, and in Bun, Deno and Workers. It gives the
[same results as the Go SDK](#conformance), a lost reply included.

```sh
npm install @pipberry/client
```

```ts
import { createClient } from "@pipberry/client";

const client = createClient({ baseUrl: "http://localhost:9090", token });

const producer = client.producer("orders", { maxBatchDelayMs: 20 });
const { partition, offset } = await producer.send({
  key: "order-42",
  value: JSON.stringify({ qty: 1 }),
});

const consumer = client.consumer("orders", { partition, from: offset, fresh: true });
for await (const record of consumer) {
  await handle(record.offset, record.json()); // idempotent by offset
}
```

Offsets are `bigint`. Keys, values and headers are text or a `Uint8Array`, and are copied when they are sent.
A consumer hands out bytes, with `record.text()` and `record.json()` for the value.

## Producer

`send` gives a promise of the partition and the offset. Nobody has to wait for one record before sending
the next: records for one partition are written in the order of the calls.

```ts
for (const order of orders) {
  producer.send({ key: order.id, value: JSON.stringify(order) }).catch(report);
}
await producer.flush(); // everything sent so far is written, or this fails
await producer.close();
```

- Batches leave per partition at `maxBatchBytes` (1 MiB) or `maxBatchDelayMs` (10 ms), one at a time.
- A record goes to the partition of its key, the one every SDK picks, or to the `partition` you name. Records
  without a key take turns.
- When a reply is lost, the owner changes or an agent cannot say what happened, the same bytes go out again
  under the same sequence, for up to `retryTimeoutMs` (2 minutes). Agents write a sequence once.
- Over a [limit](operations/security.md#limits) of its token it waits until the agent has room again. If that
  is past `retryTimeoutMs` the records fail with `over_limit`, and the producer is as good as before.
- A partition that gives up is broken for that producer, since what came of its last batch is not known.
  Records behind it fail with `not_sent`. A new producer can send those again without writing any twice.
- Look at what `send` returns, or at `flush`. A failure that nobody handles is an unhandled rejection.

## Consumer

A consumer reads one partition in order. It is an async iterator: leave a loop and the next one goes on
after the last record. Once it has read anything it waits out every outage.

| Option | |
|---|---|
| `from` | `"beginning"` (the default), `"end"` or an offset |
| `fresh` | Read the newest commit with every fetch, not what the agent knew a moment ago |
| `stopAtEnd` | End when everything there is has been read |
| `maxWaitMs`, `maxBytes` | How long a fetch waits at the end (5,000), and how much it reads |
| `onTrimmed` | `"skip"` what retention took away, or `"fail"`. Only a start at the beginning skips by default |
| `signal` | Ends it, with the reason of the signal |

`offset`, `highWatermark`, `logStart` and `skipped` say where it is.

### Groups

```ts
const consumer = client.consumer("orders", {
  partition: 0,
  group: { name: "billing", member: "worker-1" },
});
let handled = 0;
for await (const record of consumer) {
  await handle(record.offset, record.json());
  if (++handled % 1_000 === 0) await consumer.commit();
}
```

It starts where the [group](protocols/offsets.md) is. `commit` covers every record handed out, the one at hand
too, so call it between two records and not from a timer. Partitions are not assigned: members agree
on who reads what. If two share one, `commit` fails with an `OffsetConflictError` that holds the commit
that stands. `client.fetchOffset` and `client.commitOffset` do the same without a consumer.

## Errors

Everything thrown is a `PipberryError` with a `code`, except the reason of a signal, which comes as it is.

| `code` | |
|---|---|
| `unknown_result` | The only one after which something may have been written |
| `not_sent`, `closed` | The record never left. Send it with a new producer |
| `out_of_order_sequence`, `unknown_producer` | The partition no longer takes this producer. Use a new one |
| `invalid`, `topic_not_found`, `topic_exists` | Ask for something else |
| `unauthenticated`, `permission_denied` | The [token](operations/security.md#tokens) is missing, wrong or not good for this |
| `over_limit` | The token has used up a [limit](operations/security.md#limits), and there is no room again soon. The message says when |
| `offset_out_of_range` | Retention took the record. `consumer.logStart` is the first there is |
| `offset_conflict`, `conflict` | Somebody else was first |
| `unavailable`, `not_owner` | Nobody could do it in time |
| `unexpected` | No agent should answer that |

## The cluster

`createTopic`, `alterTopic`, `describeTopic`, `listTopics`, `describePartition`, `takeOverPartition`,
`handOffPartition` and `agents` do what the [CLI](cli.md) does. A client starts from `baseUrl` and
`endpoints`, learns of the other agents and goes on when some die. It follows no agent from `https` to
`http`, and none from another machine to `localhost`, so a token never goes anywhere weaker.

`connect` fails at once if nobody answers. Without it the first call tries for `retryTimeoutMs`. One request may take
`attemptTimeoutMs` (30 seconds), and `fetch` can be one of your own, for a proxy or a private CA.

## In a browser

- Agents answer a page only if [`server.allow_origins`](api.md#from-a-browser) has its origin. `pipberry dev`
  lets in the pages of your own machine.
- Whoever opens the page can read its token. Give it [one](operations/security.md#tokens) for what the page does.
- Browsers open six connections to an address over plain HTTP, and a consumer at the end of its partition
  holds one. Pages that read more partitions want HTTPS, where all share one.

## Conformance

The [shared vectors](../sdk/conformance) run in Node 22, 24 and 26, Bun, Deno, workerd, Chrome, Firefox and
WebKit, on the package as it is published. So does a producer and a group whose agent is killed halfway.
