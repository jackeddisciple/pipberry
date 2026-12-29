import { type CallOptions, Code, ConnectError, createClient, type Interceptor, type Client as Rpc } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-web";
import { failure, PipberryError, retryable } from "./errors.ts";
import { AgentState, LogService } from "./gen/pipberry/v1/log_pb.ts";
import { sleep } from "./time.ts";

/** The response header that names the agent that answered. */
const AGENT_HEADER = "Pipberry-Agent";

/** How often a client in use asks an agent who the others are, and how soon again if that one could not say. */
const PEERS_EVERY_MS = 30_000;
const PEERS_AGAIN_MS = 1_000;

export interface ConnectionOptions {
  /** An agent to start from, such as `http://localhost:9090`. */
  baseUrl: string;
  /** More agents to start from. The client learns about the others from the ones it reaches. */
  endpoints?: readonly string[] | undefined;
  /** A bearer token, if the agents ask for one. */
  token?: string | undefined;
  /** How long one request may take, 30 seconds unless given. A fetch may take the time it waits for records on top. */
  attemptTimeoutMs?: number | undefined;
  /** The wait before a request is repeated: `base` at first, doubled each time up to `max`, and part of it random. 50 and 2,000 unless given. */
  backoffMs?: { base: number; max: number } | undefined;
  /** What sends the requests, for a proxy or a certificate of your own. The `fetch` of the runtime unless given. */
  fetch?: typeof globalThis.fetch | undefined;
}

type Api = Rpc<typeof LogService>;

export interface Asking<T> {
  signal?: AbortSignal | undefined;
  /** How long to go on without an answer that settles it. */
  retryTimeoutMs: number;
  /** How long the agent may wait before it answers, on top of the time for a request. */
  waitMs?: number;
  /** Why an answer settles nothing, or nothing if it does. All do unless given. */
  open?: (answer: T) => PipberryError | undefined;
  /** Set once an attempt may have been carried out without an answer that says so. */
  doubt?: boolean;
}

/** What requests about a partition are routed by. */
export const keyOf = (topic: string, partition: number): string => `${topic}/${partition}`;

/** One agent's address. */
export class Endpoint {
  readonly url: string;
  readonly api: Api;
  /** Who answered last, empty before anybody did. */
  agent = "";
  /** Set while the last request got no answer from an agent. */
  down = false;

  constructor(url: string, options: ConnectionOptions) {
    this.url = url;
    const learn: Interceptor = (next) => async (req) => {
      if (options.token) req.header.set("Authorization", `Bearer ${options.token}`);
      try {
        const res = await next(req);
        this.#heard(res.header);
        return res;
      } catch (e) {
        const failed = ConnectError.from(e);
        const givenUp = req.signal.aborted && ConnectError.from(req.signal.reason).code !== Code.DeadlineExceeded;
        if (!givenUp) this.#heard(failed.metadata);
        throw failed;
      }
    };
    this.api = createClient(
      LogService,
      createConnectTransport({
        baseUrl: url,
        useBinaryFormat: true,
        interceptors: [learn],
        // Agents never redirect. Following one could take the token elsewhere, and Workers do not know "error".
        fetch: (input, init) => (options.fetch ?? globalThis.fetch)(input, { ...init, redirect: "manual" }),
      }),
    );
  }

  #heard(headers: Headers) {
    const id = headers.get(AGENT_HEADER);
    this.down = !id;
    if (id) this.agent = id;
  }
}

function parse(url: string): URL | undefined {
  try {
    return new URL(url);
  } catch {
    return undefined;
  }
}

const loopback = (host: string) => /^(.*\.)?localhost$|^127\.|^\[::1\]$|^\[::ffff:7f/.test(host);

/**
 * Whether an address learned from another may get the token and the records:
 * never in the clear if its source is not, and never on this machine unless its
 * source is.
 */
export function trusted(from: string, to: string): boolean {
  const [f, t] = [parse(from), parse(to)];
  if (!f || !t?.host) return false;
  if (t.protocol !== "https:" && (t.protocol !== "http:" || f.protocol !== "http:")) return false;
  return !loopback(t.hostname) || loopback(f.hostname);
}

/** Which agents there are, and which of them requests about a partition go to. */
export class Routes {
  readonly given: readonly [Endpoint, ...Endpoint[]];
  readonly attemptTimeoutMs: number;
  readonly #options: ConnectionOptions;
  readonly #backoff: { base: number; max: number };
  readonly #routes = new Map<string, Endpoint>();
  /** Agents that others told about, by ID. */
  readonly #learned = new Map<string, Endpoint>();
  #asked = Number.NEGATIVE_INFINITY;

  constructor(options: ConnectionOptions) {
    this.#options = options;
    this.attemptTimeoutMs = options.attemptTimeoutMs ?? 30_000;
    this.#backoff = options.backoffMs ?? { base: 50, max: 2_000 };
    const endpoint = (url: string) => {
      const u = parse(url);
      if (!u?.host || !/^https?:$/.test(u.protocol)) throw new PipberryError("invalid", `${JSON.stringify(url)} is not an http or https URL`);
      return new Endpoint(url, options);
    };
    this.given = [endpoint(options.baseUrl), ...(options.endpoints ?? []).map(endpoint)];
  }

  /** Repeats a request that is harmless to repeat, on another agent each time, until an answer settles it. */
  async ask<T>(key: string, rpc: (api: Api, how: CallOptions) => Promise<T>, asking: Asking<T>): Promise<T> {
    const { signal, retryTimeoutMs, waitMs = 0, open } = asking;
    const until = performance.now() + retryTimeoutMs;
    for (let attempt = 0; ; attempt++) {
      signal?.throwIfAborted();
      const ep = this.at(key);
      let last: PipberryError | undefined;
      try {
        const answer = await rpc(ep.api, { timeoutMs: this.attemptTimeoutMs + waitMs, ...(signal && { signal }) });
        last = open?.(answer);
        if (!last) return answer;
        if (last.code !== "unavailable") asking.doubt = true;
      } catch (e) {
        const failed = ConnectError.from(e);
        last = failure(failed);
        if (!signal?.aborted && !retryable(failed)) throw last;
        asking.doubt = true;
        signal?.throwIfAborted();
      }
      if (performance.now() >= until) throw new PipberryError(last.code, `gave up after ${retryTimeoutMs} ms: ${last.message}`, { cause: last });
      this.rotate(key, ep);
      await sleep(this.backoff(attempt), signal);
    }
  }

  /** Where requests about key go now. Being asked is what keeps the list of agents fresh. */
  at(key: string): Endpoint {
    const ep = this.#routes.get(key) ?? this.given[0];
    if (!ep.down && performance.now() - this.#asked > PEERS_EVERY_MS) void this.#askPeers(ep);
    return ep;
  }

  /** Fails unless an agent answers, and learns about the others from one that does. */
  async connect(options: CallOptions): Promise<void> {
    const tried = await Promise.allSettled(this.given.map((ep) => this.#identify(ep, options)));
    options.signal?.throwIfAborted();
    const up = this.given.find((_, i) => tried[i]?.status === "fulfilled");
    if (up) return this.#askPeers(up);
    const failed = tried.flatMap((t) => (t.status === "rejected" ? [ConnectError.from(t.reason)] : []));
    const why = failed.map((e, i) => `${this.given[i]?.url}: ${e.rawMessage}`).join(", ");
    throw new PipberryError(failure(failed[0] ?? new ConnectError("", Code.Unavailable)).code, `no agent answered: ${why}`, { cause: failed[0] });
  }

  /** Notes where an agent says another one is. */
  meet(agent: string, url: string, from: Endpoint): void {
    if (!agent || !trusted(from.url, url) || this.#learned.get(agent)?.url === url) return;
    const ep = new Endpoint(url, this.#options);
    ep.agent = agent;
    this.#learned.set(agent, ep);
  }

  /**
   * Follows a NOT_OWNER answer to the owner it names: to the address the client
   * was given for that agent, else to where the agents say it is. If neither
   * works out it tries the next one.
   */
  async redirect(key: string, owner: string, url: string, from: Endpoint): Promise<void> {
    this.meet(owner, url, from);
    let to = this.#serving(owner);
    if (owner && (!to || to.down)) {
      await this.#find(owner);
      to = this.#serving(owner);
    }
    if (to) this.#routes.set(key, to);
    else this.rotate(key, from);
  }

  /** Moves key off an agent that fails, unless another call already did. */
  rotate(key: string, from: Endpoint): void {
    if ((this.#routes.get(key) ?? this.given[0]) !== from) return;
    const all = this.all();
    this.#routes.set(key, all[(all.indexOf(from) + 1) % all.length] ?? this.given[0]);
  }

  /** The address of an agent, or of the first one if none is named. */
  async named(agent: string): Promise<Endpoint> {
    if (!agent) return this.given[0];
    if (!this.#serving(agent)) await this.#find(agent);
    if (!this.#serving(agent)) await this.#askPeers(this.given.find((ep) => !ep.down) ?? this.given[0]);
    const ep = this.#serving(agent);
    if (!ep) throw new PipberryError("invalid", `no agent ${JSON.stringify(agent)} is known`);
    return ep;
  }

  backoff(attempt: number): number {
    const { base, max } = this.#backoff;
    const most = Math.min(base * 2 ** Math.min(attempt, 16), max);
    return (most / 2) * (1 + Math.random());
  }

  async #identify(ep: Endpoint, options: CallOptions = {}): Promise<void> {
    await ep.api.describeAgent({}, { timeoutMs: this.attemptTimeoutMs, ...options });
  }

  /** Asks the given addresses who is there, until the agent is found or all have said. */
  #find(agent: string): Promise<void> {
    const strangers = this.given.filter((ep) => ep.agent !== agent);
    return new Promise((done) => {
      let left = strangers.length;
      if (left === 0) done();
      for (const ep of strangers) {
        const heard = () => {
          if (--left === 0 || ep.agent === agent) done();
        };
        this.#identify(ep).then(heard, heard);
      }
    });
  }

  /** Learns which agents are up and forgets the rest. One that cannot say changes nothing. */
  async #askPeers(ep: Endpoint): Promise<void> {
    this.#asked = performance.now();
    try {
      const { agents } = await ep.api.describeCluster({}, { timeoutMs: this.attemptTimeoutMs });
      const live = new Map(agents.filter((a) => a.state === AgentState.LIVE && trusted(ep.url, a.endpoint)).map((a) => [a.agentId, a.endpoint]));
      for (const [id, url] of live) this.meet(id, url, ep);
      for (const id of this.#learned.keys()) if (!live.has(id)) this.#learned.delete(id);
    } catch {
      this.#asked = performance.now() - PEERS_EVERY_MS + PEERS_AGAIN_MS;
    }
  }

  /** An agent's address, one that answers if there is a choice. */
  #serving(agent: string): Endpoint | undefined {
    const known = this.all().filter((ep) => ep.agent === agent);
    return known.find((ep) => !ep.down) ?? known[0];
  }

  /** The given addresses, then those of agents that do not answer at a given one, such as one that came back elsewhere. */
  all(): Endpoint[] {
    const learned = [...this.#learned].sort(([a], [b]) => (a < b ? -1 : 1));
    return [...this.given, ...learned.filter(([id, ep]) => !this.given.some((g) => g.agent === id && (g.url === ep.url || !g.down))).map(([, ep]) => ep)];
  }
}
