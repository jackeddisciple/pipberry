import { expect, test } from "vitest";
import { Routes, trusted } from "../src/routes.ts";
import { cluster } from "./cluster.ts";

test.each([
  ["http://10.0.0.1:9090", "http://10.0.0.2:9090", true],
  ["http://10.0.0.1:9090", "https://10.0.0.2:9090", true],
  ["https://a.example.com", "https://b.example.com", true],
  ["https://a.example.com", "http://b.example.com", false],
  ["http://a.example.com:9090", "http://127.0.0.1:9090", false],
  ["http://a.example.com:9090", "http://127.1:9090", false],
  ["http://a.example.com:9090", "http://localhost:9090", false],
  ["http://a.example.com:9090", "http://app.localhost:9090", false],
  ["http://a.example.com:9090", "http://[::1]:9090", false],
  ["http://a.example.com:9090", "http://[::ffff:127.0.0.1]:9090", false],
  ["http://127.0.0.1:9090", "http://localhost:9091", true],
  ["http://a.example.com:9090", "ftp://b.example.com", false],
  ["http://a.example.com:9090", "", false],
  ["http://a.example.com:9090", "agent-b:9090", false],
])("%s may tell a client to go to %s: %s", (from, to, ok) => {
  expect(trusted(from, to)).toBe(ok);
});

test("a call that fails goes to every agent there is, those that others told about too", () => {
  const routes = new Routes({ baseUrl: "http://10.0.0.1:1", endpoints: ["http://10.0.0.2:1"] });
  const [first] = routes.given;
  if (!first) throw new Error("no endpoint");
  routes.meet("agent-c", "http://10.0.0.3:1", first);
  const tried = Array.from({ length: 4 }, () => {
    const at = routes.at("orders/0");
    routes.rotate("orders/0", at);
    return at.url;
  });
  expect(tried).toEqual(["http://10.0.0.1:1", "http://10.0.0.2:1", "http://10.0.0.3:1", "http://10.0.0.1:1"]);
});

test("an agent that moved is only looked for where it is now", () => {
  const routes = new Routes({ baseUrl: "http://10.0.0.1:1" });
  const [first] = routes.given;
  if (!first) throw new Error("no endpoint");
  routes.meet("agent-c", "http://10.0.0.3:1", first);
  routes.rotate("orders/0", first);
  const old = routes.at("orders/0");
  expect(old.url).toBe("http://10.0.0.3:1");
  routes.meet("agent-c", "http://10.0.0.4:1", first);
  routes.rotate("orders/0", old);
  expect(routes.at("orders/0")).toBe(first);
  routes.rotate("orders/0", first);
  expect(routes.at("orders/0").url).toBe("http://10.0.0.4:1");
});

test("a failure that comes late does not undo where others have moved on to", () => {
  const routes = new Routes({ baseUrl: "http://10.0.0.1:1", endpoints: ["http://10.0.0.2:1", "http://10.0.0.3:1"] });
  const first = routes.at("orders/0");
  routes.rotate("orders/0", first);
  routes.rotate("orders/0", first);
  expect(routes.at("orders/0").url).toBe("http://10.0.0.2:1");
  routes.rotate("orders/0", routes.at("orders/0"));
  routes.rotate("orders/0", first);
  expect(routes.at("orders/0").url).toBe("http://10.0.0.3:1");
});

/** Never answers, and fails only when it is told to stop. */
const silent: typeof fetch = (_, how) => new Promise((_ok, no) => how?.signal?.addEventListener("abort", () => no(how.signal?.reason), { once: true }));

test("an agent is down if it does not answer in time, not if nobody waited for it", async () => {
  const { given } = new Routes({ baseUrl: "http://10.0.0.1:1", fetch: silent });
  const why = new Error("changed my mind");
  await expect(given[0].api.listTopics({}, { signal: AbortSignal.timeout(20) })).rejects.toThrow();
  const stop = new AbortController();
  const call = given[0].api.listTopics({}, { signal: stop.signal });
  stop.abort(why);
  await expect(call).rejects.toThrow("changed my mind");
  expect(given[0].down).toBe(false);
  await expect(given[0].api.listTopics({}, { timeoutMs: 20 })).rejects.toThrow("timed out");
  expect(given[0].down).toBe(true);
});

test("agents that are gone are forgotten once a live one says who is there", async () => {
  const { urls } = await cluster(2);
  const routes = new Routes({ baseUrl: urls[0] ?? "" });
  routes.meet("agent-z", "http://127.0.0.1:1", routes.given[0]);
  routes.rotate("orders/0", routes.given[0]);
  expect(routes.at("orders/0").url).toBe("http://127.0.0.1:1");
  await routes.connect({});
  const tried = Array.from({ length: 4 }, () => {
    routes.rotate("orders/0", routes.at("orders/0"));
    return routes.at("orders/0").url;
  });
  expect(tried).toEqual([urls[0], urls[1], urls[0], urls[1]]);
});

test("of two addresses of the owner the one that answers is taken", async () => {
  const routes = new Routes({ baseUrl: "http://10.0.0.1:1", endpoints: ["http://10.0.0.2:1", "http://10.0.0.3:1"] });
  const [, broken, works] = routes.given;
  if (!broken || !works) throw new Error("three endpoints");
  broken.agent = works.agent = "agent-b";
  broken.down = true;
  await routes.redirect("orders/0", "agent-b", "", routes.given[0]);
  expect(routes.at("orders/0")).toBe(works);
});

test("the owner is found without waiting for an address where nobody answers", async () => {
  const { urls } = await cluster(2);
  const hangs: typeof fetch = (url, how) => (String(url).startsWith("http://10.0.0.1") ? silent(url, how) : fetch(url, how));
  const routes = new Routes({ baseUrl: urls[0] ?? "", endpoints: ["http://10.0.0.1:1", urls[1] ?? ""], fetch: hangs });
  const began = performance.now();
  await routes.redirect("orders/0", "agent-b", "", routes.given[0]);
  expect(routes.at("orders/0").url).toBe(urls[1]);
  expect(performance.now() - began).toBeLessThan(5000);
});

test("waits grow to a limit and never repeat exactly", () => {
  const routes = new Routes({ baseUrl: "http://10.0.0.1:1", backoffMs: { base: 50, max: 2000 } });
  for (const [attempt, most] of [
    [0, 50],
    [1, 100],
    [5, 1600],
    [6, 2000],
    [5000, 2000],
  ] as const) {
    const waits = Array.from({ length: 200 }, () => routes.backoff(attempt));
    expect(Math.min(...waits)).toBeGreaterThanOrEqual(most / 2);
    expect(Math.max(...waits)).toBeLessThanOrEqual(most);
    expect(new Set(waits).size).toBeGreaterThan(100);
  }
});

test.each(["localhost:9090", "ftp://x", "http://", "::", ""])("%s is no address", (baseUrl) => {
  expect(() => new Routes({ baseUrl })).toThrow(expect.objectContaining({ code: "invalid", message: expect.stringContaining("not an http or https URL") }));
});
