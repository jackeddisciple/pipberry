# @pipberry/client

The TypeScript client of [Pipberry](https://jackeddisciple.github.io/pipberry/), a distributed log that lives in object storage.
It runs in Node 22 and later, browsers, Deno, Bun and Workers.

```sh
npm install @pipberry/client
```

```ts
import { createClient } from "@pipberry/client";

const client = createClient({ baseUrl: "http://localhost:9090" });
await client.createTopic("orders", { partitions: 1 });

const producer = client.producer("orders");
const { partition, offset } = await producer.send({ key: "order-42", value: JSON.stringify({ qty: 1 }) });
await producer.close();

for await (const record of client.consumer("orders", { partition, from: offset, stopAtEnd: true })) {
  console.log(record.offset, record.json());
}
```

`pipberry dev` starts an agent to try it on: [install](https://jackeddisciple.github.io/pipberry/install/).

- **Nothing is written twice.** A batch whose reply got lost is sent again, the same bytes under the same sequence, to
  whichever agent owns the partition by then.
- **Failures say what they mean.** `unknown_result` is the only error after which a record may have been written.
- **One address is enough.** The client learns about the other agents and goes on when some die.
- **Offsets are `bigint`**, consumers are async iterators, and consumer groups commit where they are.

It passes the same [conformance vectors](https://github.com/jackeddisciple/pipberry/tree/main/sdk/conformance) as the Go SDK.
[The guide](https://jackeddisciple.github.io/pipberry/sdk-typescript/) has the rest.
