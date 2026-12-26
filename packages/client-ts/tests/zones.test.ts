/**
 * Several zones, each with a copy: where every request goes, and what is left
 * when servers and zones fail. Over real servers, by both transports, and over
 * fake ones for what a real one does only by accident.
 */
import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  spyOn,
  test,
} from "bun:test";
import {
  type Client,
  ClosedError,
  type ClusterOptions,
  cluster,
  DecodeError,
  decodeValue,
  encodeValue,
  IdentityError,
  MovedError,
  type NodeAddr,
  Op,
  op,
  Status,
  type Transport,
} from "../src/index";
import { isSame, StatusError, timedOut } from "../src/transport";
import { http } from "../src/transport/http";
import { tcp } from "../src/transport/tcp";
import {
  decodeReplies,
  EMPTY,
  encodeReplies,
  MAX_FRAME,
  type Reply,
} from "../src/wire";
import { Fake } from "./fake";
import { keyOn, must, until } from "./must";
import { connect, startServer, type TestServer } from "./server";

const NO_ANSWER = /no server answered/;
const NAMED = /all named "n"/;
const ROUTE = /needs a route/;
const NOT_SENT = /not sent to h1/;
/** Longer than any test. */
const NEVER = 3_600_000;

type Kind = "tcp" | "http";

/** A client of `servers` in `zone`, by either transport. */
function client(
  kind: Kind,
  servers: readonly TestServer[],
  zone: string,
  options: Partial<ClusterOptions> = {},
): Promise<Client> {
  return cluster({
    ...(kind === "tcp"
      ? {
          servers: servers.map((s) => `127.0.0.1:${s.port}`),
          open: (host, port) => tcp({ host, port, token: "any" }),
        }
      : {
          servers: servers.map((s) => ({
            name: s.name,
            zone: s.zone,
            addr: `127.0.0.1:${s.httpPort}`,
          })),
          open: (host, port) => http({ host, port, token: "any" }),
        }),
    zone,
    failover: { failures: 1, retryMs: NEVER },
    ...options,
  } as ClusterOptions);
}

/** Servers of the zones `zones` names, one for each time it does. */
function start(...zones: string[]): Promise<TestServer[]> {
  return Promise.all(zones.map((zone) => startServer({ OXICACHE_ZONE: zone })));
}

/** What each zone has under a key: one server of a zone at most does. */
class Direct {
  private constructor(
    private readonly servers: readonly TestServer[],
    private readonly clients: readonly Client[],
  ) {}

  static async to(servers: readonly TestServer[]): Promise<Direct> {
    return new Direct(
      servers,
      await Promise.all(servers.map((s) => connect(s))),
    );
  }

  async held(key: string): Promise<Record<string, unknown>> {
    const got = await Promise.all(this.clients.map((c) => c.get(key)));
    const by: Record<string, unknown> = {};
    for (const [i, s] of this.servers.entries()) {
      by[s.zone] ??= null;
      if (got[i] === null) continue;
      expect(by[s.zone]).toBeNull();
      by[s.zone] = got[i];
    }
    return by;
  }

  /** Put a value into one zone behind the others' backs. */
  async put(
    c: Client,
    zone: string,
    key: string,
    value: number,
  ): Promise<void> {
    const name = c.nodeIn(zone, key);
    const i = this.servers.findIndex((s) => s.name === name);
    await must(this.clients[i]).set(key, value);
  }

  close(): void {
    for (const c of this.clients) c.close();
  }
}

// Zones can differ in size, and one may refuse a value that another takes. It
// drops the old one itself: the client sends it nothing for that.
describe.each(["tcp", "http"] as const)("a small zone over %s", (kind) => {
  // More than all of the small zone's capacity.
  const value = "x".repeat(5 << 20);
  let servers: TestServer[];
  let clients: Client[];
  /** In the large zone, in the small one, and one that needs both. */
  let a: Client;
  let b: Client;
  let all: Client;
  let direct: Client;

  beforeAll(async () => {
    servers = await Promise.all([
      startServer({ OXICACHE_ZONE: "a" }),
      startServer({ OXICACHE_ZONE: "b", OXICACHE_CAPACITY: "4M" }),
    ]);
    clients = await Promise.all([
      client(kind, servers, "a"),
      client(kind, servers, "b"),
      client(kind, servers, "a", { confirm: "all" }),
      connect(must(servers[1])),
    ]);
    [a, b, all, direct] = clients as [Client, Client, Client, Client];
  });
  afterAll(async () => {
    for (const c of clients) c.close();
    await Promise.all(servers.map((s) => s.stop()));
  });

  const TOO_LARGE = expect.objectContaining({ status: Status.TooLarge });
  const NOT_BY_B = expect.objectContaining({ zones: ["b"] });
  test.each([
    ["a set", () => a.set("k", value), null],
    ["a batch", () => a.batch([op.set("k", value), op.set("o", 1)]), null],
    ["a batch of one", () => a.batch([op.set("k", value)]), null],
    ["its own set", () => b.set("k", value), TOO_LARGE],
    [
      "its own batch",
      () => b.batch([op.set("k", value), op.set("o", 1)]),
      TOO_LARGE,
    ],
    ["a confirmed set", () => all.set("k", value), NOT_BY_B],
    ["a confirmed batch", () => all.batch([op.set("k", value)]), NOT_BY_B],
  ])("does not keep what %s replaces", async (_, write, error) => {
    await direct.del("o");
    await a.set("k", "old");
    await a.flush();
    const failure = await write().then(
      () => null,
      (e) => e,
    );
    expect(failure).toEqual(error);
    await Promise.all([a, b, all].map((c) => c.flush()));
    expect(await direct.get("k")).toBeNull();
    expect((await b.get<string>("k"))?.length).toBe(value.length);
  });

  test("does not keep what a refill replaces", async () => {
    await a.del("k");
    const lease = await a.get("k", { lease: 60_000 });
    await direct.set("k", "old");
    if (lease.kind !== "won") throw new Error(lease.kind);
    expect(await a.set("k", value, { lease: lease.token })).toBe(true);
    await a.flush();
    expect(await direct.get("k")).toBeNull();
  });

  test("a refill that its own zone refuses reaches the others", async () => {
    await a.del("k");
    const lease = await b.get("k", { lease: 60_000 });
    if (lease.kind !== "won") throw new Error(lease.kind);
    const large = await connect(must(servers[0]));
    await large.set("k", "old");
    await expect(b.set("k", value, { lease: lease.token })).rejects.toEqual(
      TOO_LARGE,
    );
    await b.flush();
    expect(await direct.get("k")).toBeNull();
    expect((await large.get<string>("k"))?.length).toBe(value.length);
    large.close();
  });
});

describe.each(["tcp", "http"] as const)("zones over %s", (kind) => {
  let servers: TestServer[];
  let direct: Direct;
  let a: Client;
  let b: Client;

  beforeAll(async () => {
    servers = await start("a", "a", "b", "b", "c");
    direct = await Direct.to(servers);
    [a, b] = await Promise.all([
      client(kind, servers, "a"),
      client(kind, servers, "b"),
    ]);
  });
  afterAll(async () => {
    for (const c of [a, b, direct]) c.close();
    await Promise.all(servers.map((s) => s.stop()));
  });

  test("every zone has a copy that its servers split", async () => {
    expect(b.zones()).toEqual(["a", "b", "c"]);
    expect(b.live()).toEqual(servers.map((s) => s.name));
    const keys = Array.from({ length: 40 }, (_, i) => `split:${i}`);
    await Promise.all(keys.map((k, i) => b.set(k, i)));
    await b.flush();
    for (const [i, key] of keys.entries()) {
      // biome-ignore lint/performance/noAwaitInLoops: one key at a time
      expect(await direct.held(key)).toEqual({ a: i, b: i, c: i });
      expect(b.nodeFor(key)).toBe(must(b.nodeIn("b", key)));
      expect(b.nodeIn("a", key)).toBe(a.nodeFor(key));
    }
    for (const zone of ["a", "b"])
      expect(new Set(keys.map((k) => a.nodeIn(zone, k))).size).toBe(2);
    expect(a.nodeIn("nowhere", "k")).toBeNull();
  });

  test("a read asks one other zone on a miss", async () => {
    await direct.put(b, "a", "r:a", 1);
    await direct.put(b, "b", "r:b", 2);
    await direct.put(b, "c", "r:c", 3);
    // From b, the other zone is the home one; from a, the next.
    expect(await b.get("r:a")).toBe(1);
    expect(await b.get("r:c")).toBeNull();
    expect(await a.get("r:b")).toBe(2);
    expect(await a.get("r:c")).toBeNull();
    expect(await b.ttl("r:a")).toBe(Number.POSITIVE_INFINITY);
    expect(await b.ttl("r:c")).toBeNull();
    expect(
      await b.batch([op.get("r:a"), op.get("r:b"), op.get("r:c")]),
    ).toEqual([1, 2, null]);
    // A lease is for what neither has.
    expect(await b.get("r:a", { lease: 1000 })).toEqual({
      kind: "hit",
      value: 1,
    });
    const lease = await b.get("r:none", { lease: 1000 });
    expect(lease.kind).toBe("won");
  });

  test("writes and deletes reach every zone", async () => {
    await b.set("w", 1, { ttl: 60_000 });
    expect(await b.expire("w", 30_000)).toBe(true);
    expect(await b.persist("w")).toBe(true);
    await b.flush();
    expect(await direct.held("w")).toEqual({ a: 1, b: 1, c: 1 });
    expect(await a.ttl("w")).toBe(Number.POSITIVE_INFINITY);
    // Found where a read would find it.
    await direct.put(b, "a", "w:a", 1);
    expect(await b.expire("w:a", 30_000)).toBe(true);
    expect(await a.ttl("w:a")).toBeLessThanOrEqual(30_000);
    expect(await b.batch([op.persist("w:a"), op.expire("w:no", 1)])).toEqual([
      true,
      false,
    ]);
    expect(await b.persist("w:no")).toBe(false);
    // It is gone everywhere by the time the delete is answered.
    expect(await b.del("w")).toBe(true);
    expect(await direct.held("w")).toEqual({ a: null, b: null, c: null });
    expect(await b.del("w")).toBe(false);
    await direct.put(b, "c", "w:c", 1);
    expect(await b.batch([op.del("w:c"), op.del("w:no")])).toEqual([
      true,
      false,
    ]);
    expect(await direct.held("w:c")).toEqual({ a: null, b: null, c: null });
  });

  test("what the home zone changes is deleted elsewhere", async () => {
    await b.set("n", 5);
    expect(await b.incr("n", 2)).toBe(7);
    expect(await b.get("n")).toBe(7);
    await b.flush();
    expect(await direct.held("n")).toEqual({ a: 7, b: null, c: null });
    expect(await a.decr("n")).toBe(6);
    expect(await b.batch([op.incr("n"), op.get("n")])).toEqual([7, 7]);

    // An add that finds the key leaves the copies.
    await b.set("add", 1);
    expect(await b.add("add", 2)).toBe(false);
    await b.flush();
    expect(await direct.held("add")).toEqual({ a: 1, b: 1, c: 1 });
    await direct.put(b, "b", "add2", 1);
    expect(await b.add("add2", 2)).toBe(true);
    expect(await b.get("add2")).toBe(2);

    await b.set("gd", 3);
    expect(await b.getdel("gd")).toBe(3);
    expect(await b.get("gd")).toBeNull();
    await b.flush();
    expect(await direct.held("gd")).toEqual({ a: null, b: null, c: null });
  });

  test("tokens are taken at home", async () => {
    const bucket = { key: "t", capacity: 2, refillEveryMs: NEVER };
    expect((await a.takeTokens([bucket])).allowed).toBe(true);
    expect((await b.takeTokens([bucket])).allowed).toBe(true);
    expect((await a.takeTokens([bucket])).allowed).toBe(false);
    const two = ["u", "v"].map((key) => ({ ...bucket, key }));
    await expect(b.takeTokens(two)).rejects.toThrow(ROUTE);
    expect((await b.takeTokens(two, { route: "r" })).allowed).toBe(true);
  });

  test("a lease is the own zone's and its value every zone's", async () => {
    const won = await b.get("l", { lease: 10_000 });
    if (won.kind !== "won") throw new Error(`expected won, got ${won.kind}`);
    expect((await b.get("l", { lease: 10_000 })).kind).toBe("wait");
    // From a client of another zone, too: the token knows where it is from.
    expect(
      await a.set("l", 1, { lease: won.token, ttl: 60_000, early: 1 }),
    ).toBe(true);
    await a.flush();
    expect(await direct.held("l")).toEqual({ a: 1, b: 1, c: 1 });
    expect(await b.ttl("l")).toBeLessThanOrEqual(60_000);
    expect(await a.set("l", 2, { lease: won.token })).toBe(false);
    // A zone that is no more, and a token of no zone.
    expect(await b.set("l", 2, { lease: 1n | (1n << 64n) })).toBe(false);
    expect(await b.set("l", 2, { lease: 1n })).toBe(false);
    expect(await b.get("l", { lease: 1 })).toEqual({ kind: "hit", value: 1 });
  });

  test("many zones answer one client as one server does", async () => {
    const [server] = await start("a");
    const alone = await connect(must(server));
    try {
      const seeds = Array.from({ length: 4 }, (_, i) => i + 1);
      const at = (c: Client, seed: number) =>
        [a, b].includes(c) ? `${kind}:${seed}` : `alone:${seed}`;
      await Promise.all(
        seeds.map(async (seed) => {
          const random = lehmer(seed);
          const c = seed % 2 === 0 ? a : b;
          for (let i = 0; i < 60; i++) {
            const step = Array.from({ length: 1 + (random() % 6) }, () => [
              random() % 9,
              random() % 3,
              random() % 100,
            ]) as [number, number, number][];
            // biome-ignore lint/performance/noAwaitInLoops: each step is after the last
            const [got, want] = await Promise.all([
              ask(c, at(c, seed), step),
              ask(alone, at(alone, seed), step),
            ]);
            expect(got, JSON.stringify(step)).toEqual(want);
          }
        }),
      );
    } finally {
      alone.close();
      await must(server).stop();
    }
  });
});

/** A small random number generator, to be the same each time. */
function lehmer(seed: number): () => number {
  let n = seed;
  return () => {
    n = (n * 48_271) % 2_147_483_647;
    return n >> 8;
  };
}

/** What `c` answers to `step`, one op alone or several in a batch. */
async function ask(
  c: Client,
  prefix: string,
  step: readonly [number, number, number][],
): Promise<unknown[]> {
  const ops = step.map(([kind, k, n]) => {
    const key = `${prefix}:${k}`;
    switch (kind) {
      case 0:
        return op.set(key, n);
      case 1:
        return op.del(key);
      case 2:
        return op.add(key, n);
      case 3:
        return op.incr(key, n);
      case 4:
        return op.getdel(key);
      case 5:
        return op.expire(key, 1e9);
      case 6:
        return op.persist(key);
      case 7:
        return op.ttl(key);
      default:
        return op.get(key);
    }
  });
  const [first] = step;
  if (step.length > 1 || first === undefined) return round(await c.batch(ops));
  const [kind, k, n] = first;
  const key = `${prefix}:${k}`;
  switch (kind) {
    case 0:
      await c.set(key, n);
      return [undefined];
    case 1:
      return [await c.del(key)];
    case 2:
      return [await c.add(key, n)];
    case 3:
      return [await c.incr(key, n)];
    case 4:
      return [await c.getdel(key)];
    case 5:
      return [await c.expire(key, 1e9)];
    case 6:
      return [await c.persist(key)];
    case 7:
      return round([await c.ttl(key)]);
    default:
      return [await c.get(key)];
  }
}

/** A TTL that runs is not the same twice. */
function round(replies: readonly unknown[]): unknown[] {
  return replies.map((r) =>
    typeof r === "number" && r > 1e8 && r <= 1e9 ? "a ttl" : r,
  );
}

describe.each(["tcp", "http"] as const)("failover over %s", (kind) => {
  let servers: TestServer[];
  let c: Client;
  const setUp = async (zone: string, ...zones: string[]) => {
    servers = await start(...zones);
    c = await client(kind, servers, zone);
  };
  afterEach(async () => {
    c.close();
    await Promise.all(servers.map((s) => s.stop()));
  });
  const stop = (i: number) => must(servers[i]).stop();

  test("a server's keys are read from another zone while it is down", async () => {
    await setUp("a", "a", "a", "b");
    const [first, second] = servers;
    const key = keyOn(c, must(first).name);
    await c.set(key, 1);
    await c.flush();
    await stop(0);
    // Not one read fails.
    expect(await c.get(key)).toBe(1);
    expect(c.live()).toEqual([must(second).name, must(servers[2]).name]);
    // It is read from the other zone, and not from the one next to it.
    expect(c.nodeFor(key)).toBe(must(servers[2]).name);
    expect(c.nodeIn("a", key)).toBe(must(second).name);
    expect(await c.get(key)).toBe(1);
    expect(await c.ttl(key)).toBe(Number.POSITIVE_INFINITY);
    await c.set(key, 2);
    expect(await c.get(key)).toBe(2);
    expect(await c.incr(key)).toBe(3);
    expect(await c.del(key)).toBe(true);
    expect(await c.get(key)).toBeNull();
  });

  test("reads and writes go on without the own zone", async () => {
    await setUp("b", "a", "b");
    await c.set("k", 1);
    await c.flush();
    await stop(1);
    expect(await c.batch([op.get("k"), op.ttl("k")])).toEqual([
      1,
      Number.POSITIVE_INFINITY,
    ]);
    expect(await c.get("k")).toBe(1);
    expect((await c.get("m", { lease: 1000 })).kind).toBe("won");
    await c.set("k", 2);
    expect(await c.expire("k", 60_000)).toBe(true);
    expect(await c.incr("k")).toBe(3);
    expect(await c.batch([op.set("j", 1), op.get("k"), op.del("k")])).toEqual([
      undefined,
      3,
      true,
    ]);
    expect(await c.del("j")).toBe(true);
  });

  test("what is decided at home fails without it", async () => {
    await setUp("b", "a", "b");
    await c.set("k", 1);
    await c.flush();
    await stop(0);
    // The first call finds out, and the copy may go with it; a write brings
    // it back.
    await expect(c.incr("other")).rejects.toThrow();
    expect(c.live()).toEqual([must(servers[1]).name]);
    const failed = await Promise.allSettled([
      c.add("k", 2),
      c.getdel("k"),
      c.incr("k"),
      c.batch([op.get("k"), op.decr("k")]),
      c.takeTokens([{ key: "t", capacity: 1, refillEveryMs: 1 }]),
    ]);
    expect(failed.map((r) => r.status)).toEqual(Array(5).fill("rejected"));
    await c.flush();
    expect(await c.get("k")).toBe(1);
    await c.set("k", 2);
    expect(await c.batch([op.get("k"), op.del("k")])).toEqual([2, true]);
  });
});

/** Fake servers by address, and a cluster of them. */
class World {
  readonly fakes = new Map<string, Fake>();
  opened = 0;
  /** What is done to a connection before it is used. */
  dress: (addr: string, t: Fake) => Transport = (_, t) => t;

  add(addr: string, name = addr, zone = "a", instance = "0"): Fake {
    const fake = new Fake(name, zone);
    fake.who = { name, zone, instance };
    this.fakes.set(addr, fake);
    return fake;
  }

  open = (host: string, port: number): Promise<Transport> => {
    this.opened++;
    const addr = `${host}:${port}`;
    const fake = this.fakes.get(addr);
    return fake === undefined
      ? Promise.reject(new Error("refused"))
      : Promise.resolve(this.dress(addr, fake));
  };

  cluster(options: Partial<ClusterOptions> = {}): Promise<Client> {
    return cluster({
      servers: [...this.fakes.keys()],
      open: this.open,
      failover: { failures: 1, retryMs: NEVER },
      ...options,
    } as ClusterOptions);
  }
}

/** Have a fake do at once what it is asked to, and answer once it is told to:
 * by the first of these for the first request, and so on. */
function answering(fake: Fake): (() => void)[] {
  const answers: (() => void)[] = [];
  const real = fake.request.bind(fake);
  fake.request = async (frame, to) => {
    const reply = await real(frame, to);
    await new Promise<void>((done) => {
      answers.push(done);
    });
    return reply;
  };
  return answers;
}

/** A fake that answers what `hold` says to only once it is let go. */
function holding(
  fake: Fake,
  hold: (op: Op) => boolean,
): { letGo: () => void; held: () => number } {
  const waiting: (() => void)[] = [];
  const real = fake.request.bind(fake);
  fake.request = async (frame, to) => {
    if (hold(frame[0] as Op))
      await new Promise<void>((done) => {
        waiting.push(done);
      });
    return real(frame, to);
  };
  return {
    letGo: () => {
      for (const go of waiting.splice(0)) go();
    },
    held: () => waiting.length,
  };
}

const quick = { failures: 1, retryMs: 1 };

describe("who the servers are", () => {
  test("a late server joins when it answers", async () => {
    const w = new World();
    w.add("a:1", "a1");
    const late = w.add("b:1", "b1", "b");
    const gate = holding(late, () => true);
    const c = await w.cluster({ zone: "b" });
    // It waited, but not for good.
    expect(c.live()).toEqual(["a1"]);
    expect(c.zones()).toEqual(["a"]);
    gate.letGo();
    await until(() => c.live().length === 2);
    expect(c.zones()).toEqual(["a", "b"]);
    expect(c.nodeFor("k")).toBe("b1");
    c.close();
  });

  test("one that is down is asked again until it is up", async () => {
    const w = new World();
    w.add("a:1", "a1");
    const c = await w.cluster({ servers: ["a:1", "b:1"], failover: quick });
    expect(c.zones()).toEqual(["a"]);
    w.add("b:1", "b1", "b");
    await until(() => c.zones().length === 2);
    c.close();
    const { opened } = w;
    await Bun.sleep(150);
    expect(w.opened).toBe(opened);
  });

  test("silence is an error in the end, and a failure after it is not", async () => {
    const w = new World();
    const gate = holding(w.add("a:1", "a1"), () => true);
    const { setTimeout: real } = globalThis;
    const timers = spyOn(globalThis, "setTimeout").mockImplementation(((
      f: () => void,
      ms: number,
    ) => real(f, Math.min(ms, 20))) as typeof setTimeout);
    try {
      await expect(w.cluster()).rejects.toThrow(NO_ANSWER);
    } finally {
      timers.mockRestore();
    }
    must(w.fakes.get("a:1")).fail = new ClosedError();
    gate.letGo();
    await Bun.sleep(0);
  });

  test("one that comes back in another zone moves there", async () => {
    const w = new World();
    const moving = w.add("a:1", "n1");
    w.add("a:2", "n2");
    const c = await w.cluster({ zone: "a" });
    const key = keyOn(c, "n1");
    moving.who = { name: "n1", zone: "b", instance: "1" };
    await c.set(key, 1);
    expect(c.zones()).toEqual(["a", "b"]);
    expect(c.nodeFor(key)).toBe("n2");
    expect(must(w.fakes.get("a:2")).store.has(key)).toBe(true);
    await c.set(key, 2);
    await c.flush();
    expect(moving.store.has(key)).toBe(true);
    // Back again: a write nobody waits for finds that out.
    moving.who = { name: "n1", zone: "a", instance: "2" };
    await c.set(key, 3);
    await c.flush();
    expect(c.zones()).toEqual(["a"]);
    // And so does a ping.
    moving.who = { name: "n3", zone: "a", instance: "3" };
    await c.ping();
    expect(c.live()).toEqual(["n3", "n2"]);
    c.close();
  });

  test("two servers of one name are refused until there is one", async () => {
    const error = spyOn(console, "error").mockImplementation(() => undefined);
    const w = new World();
    w.add("a:1", "n", "a", "1");
    const second = w.add("a:2", "n", "b", "2");
    await expect(w.cluster()).rejects.toThrow(NAMED);
    expect(error).toHaveBeenCalledTimes(1);
    w.add("a:3", "m", "b");
    const c = await w.cluster({ zone: "b", failover: quick });
    expect(error.mock.calls[1]?.[0]).toContain("a:1 and a:2");
    // The zone of a server that was refused is still the home zone.
    expect(c.zones()).toEqual(["a", "b"]);
    expect(c.live()).toEqual(["m"]);
    expect(c.nodeIn("a", "k")).toBeNull();
    await c.set("k", 1);
    expect(await c.get("k")).toBe(1);
    await expect(c.incr("k")).rejects.toBeInstanceOf(IdentityError);
    await expect(c.batch([op.incr("k")])).rejects.toBeInstanceOf(IdentityError);
    await expect(
      c.takeTokens([{ key: "t", capacity: 1, refillEveryMs: 1000 }]),
    ).rejects.toBeInstanceOf(IdentityError);
    second.who = { name: "o", zone: "b", instance: "2" };
    await until(() => c.live().length === 3);
    expect(c.nodeIn("a", "k")).toBe("n");
    // Said once, however often it was seen.
    expect(error).toHaveBeenCalledTimes(2);
    error.mockRestore();
    c.close();
  });

  test("one server at two addresses is used at one", async () => {
    const w = new World();
    const first = w.add("a:1", "n", "a", "1");
    w.add("a:2", "n", "a", "1");
    const c = await w.cluster();
    expect(c.live()).toEqual(["n"]);
    await c.set("k", 1);
    expect(first.store.size).toBe(1);
    // If that one fails, the other does.
    first.fail = new ClosedError();
    await expect(c.get("k")).rejects.toBeInstanceOf(ClosedError);
    await until(() => c.live().length === 1);
    expect(await c.get("k")).toBeNull();
    // Both down: it keeps its place.
    must(w.fakes.get("a:2")).fail = new ClosedError();
    await expect(c.get("k")).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(1);
    expect(c.live()).toEqual([]);
    expect(c.nodeFor("k")).toBe("n");
    c.close();
  });

  test("a server back at its other address is told what it missed before it is read", async () => {
    const w = new World();
    w.add("a:1", "a1");
    const first = w.add("b:1", "n", "b");
    const second = w.add("b:2", "n", "b");
    // One server: what is in it is there at both addresses.
    Object.assign(second, { store: first.store });
    const c = await w.cluster({ zone: "b", failover: quick });
    await c.set("k", 1);
    await c.flush();
    // The second takes over from the first, and then fails too.
    first.fail = new ClosedError();
    expect(await c.get("k")).toBe(1);
    await c.flush();
    second.fail = new ClosedError();
    expect(await c.get("k")).toBe(1);
    await until(() => c.live().length === 1);
    expect(await c.del("k")).toBe(true);
    // It answers one ping, and is slow to answer another.
    let pings = 0;
    const gate = holding(first, (o) => o === Op.Ping && pings++ > 0);
    first.fail = null;
    await until(() => c.live().length === 2);
    expect(await c.get("k")).toBeNull();
    gate.letGo();
    c.close();
  });

  test("an old address yields its name to the new one", async () => {
    const w = new World();
    const old = w.add("a:1", "n", "a", "1");
    w.add("b:1", "b1", "b");
    const c = await w.cluster({ servers: ["a:1", "b:1", "a:2"] });
    old.fail = new ClosedError();
    w.add("a:2", "n", "a", "2");
    await expect(c.ping()).rejects.toThrow();
    expect(c.live()).toEqual(["b1", "n"]);
    // Neither answers: the one that has the name keeps it.
    must(w.fakes.get("a:2")).fail = new ClosedError();
    await expect(c.ping()).rejects.toBeInstanceOf(ClosedError);
    expect(c.zones()).toEqual(["a", "b"]);
    expect(c.live()).toEqual(["b1"]);
    c.close();
  });

  test("one that is not what it was given as is refused", async () => {
    const w = new World();
    const other = w.add("a:1", "x");
    w.add("a:2", "n2");
    w.add("b:1", "n3", "b");
    const servers: NodeAddr[] = [
      { name: "n1", zone: "a", addr: "a:1" },
      { name: "n2", zone: "a", addr: "a:2" },
      { name: "n3", zone: "b", addr: "b:1" },
    ];
    const c = await w.cluster({ servers, zone: "a" });
    // Nobody was asked. The first request that is for it finds out.
    expect(c.live()).toEqual(["n1", "n2", "n3"]);
    await c.set(keyOn(c, "n1"), 1);
    expect(c.live()).toEqual(["n2", "n3"]);
    other.who = { name: "n1", zone: "a", instance: "1" };
    await c.ping();
    expect(c.live().length).toBe(3);
    const key = keyOn(c, "n1");
    // Another one took its place: the zone's others take its keys.
    other.who = { name: "x", zone: "a", instance: "2" };
    await c.set(key, 1);
    expect(c.live()).toEqual(["n2", "n3"]);
    expect(await c.get(key)).toBe(1);
    await expect(c.ping()).rejects.toBeInstanceOf(MovedError);
    c.close();
    // Without a policy nothing takes them.
    const stays = await w.cluster({
      servers: servers.slice(0, 2),
      failover: null,
    });
    await expect(stays.get(key)).rejects.toBeInstanceOf(MovedError);
    await expect(stays.ping()).rejects.toBeInstanceOf(MovedError);
    await expect(stays.batch([op.get(key)])).rejects.toBeInstanceOf(MovedError);
    stays.close();
  });

  test("those given are not asked before there is a request", async () => {
    const w = new World();
    const fakes = [w.add("a:1", "a1"), w.add("a:2", "a2"), w.add("b:1", "b1")];
    const servers = fakes.map((f, i) => ({
      name: f.who.name,
      zone: "a",
      addr: must([...w.fakes.keys()][i]),
    }));
    const asked: string[] = [];
    for (const f of fakes) {
      const real = f.request.bind(f);
      f.request = (frame, to) => {
        asked.push(f.who.name);
        return real(frame, to);
      };
      f.ping = () => {
        asked.push(f.who.name);
        // Nor does one that says nothing hold up the others.
        return new Promise(() => undefined);
      };
    }
    const c = await w.cluster({ servers });
    expect(asked).toEqual([]);
    await c.set(keyOn(c, "a2"), 1);
    expect(asked).toEqual(["a2"]);
    c.close();
    // Where there is a connection to make, they are.
    for (const f of fakes) {
      Object.assign(f, { ordered: true, isOpen: true });
      f.ping = async () => {
        asked.push(f.who.name);
      };
    }
    asked.length = 0;
    (await w.cluster({ servers })).close();
    expect(asked).toEqual(["a1", "a2", "b1"]);
  });

  test("the fastest zone is found by requests if nobody was asked", async () => {
    const w = new World();
    const slow = w.add("a:1", "a1");
    w.add("b:1", "b1", "b");
    const real = slow.request.bind(slow);
    slow.request = async (frame, to) => {
      await Bun.sleep(50);
      return real(frame, to);
    };
    const c = await w.cluster({
      servers: [
        { name: "a1", zone: "a", addr: "a:1" },
        { name: "b1", zone: "b", addr: "b:1" },
      ],
      zone: "",
    });
    expect(c.nodeFor("k")).toBe("a1");
    await c.set("k", 1);
    await c.flush();
    expect(c.nodeFor("k")).toBe("b1");
    c.close();
  });

  test("a transport that never says who it reached is refused", async () => {
    const w = new World();
    const fake = w.add("a:1");
    w.dress = () => ({
      request: (frame) => fake.request(frame),
      ping: () => fake.ping(),
      close: () => fake.close(),
      isOpen: true,
      identity: null,
    });
    await expect(w.cluster()).rejects.toBeInstanceOf(IdentityError);
  });

  test("the own zone is given, the environment's, or the fastest", async () => {
    const w = new World();
    w.add("a:1", "a1");
    const slow = w.add("b:1", "b1", "b");
    const real = slow.ping.bind(slow);
    slow.ping = async () => {
      await Bun.sleep(20);
      await real();
    };
    const env = process.env.OXICACHE_ZONE;
    const owner = async (zone?: string) => {
      const c = await w.cluster(zone === undefined ? {} : { zone });
      const name = c.nodeFor("k");
      c.close();
      for (const f of w.fakes.values()) f.isOpen = true;
      return name;
    };
    try {
      process.env.OXICACHE_ZONE = "b";
      expect(await owner()).toBe("b1");
      expect(await owner("a")).toBe("a1");
      expect(await owner("")).toBe("a1");
      expect(await owner("nowhere")).toBe("a1");
      delete process.env.OXICACHE_ZONE;
      expect(await owner()).toBe("a1");
      const { ping } = must(w.fakes.get("a:1"));
      must(w.fakes.get("a:1")).ping = slow.ping;
      slow.ping = ping.bind(slow);
      expect(await owner()).toBe("b1");
    } finally {
      if (env !== undefined) process.env.OXICACHE_ZONE = env;
    }
  });
});

describe("what callers do not wait for", () => {
  /** `h` is home and the client's; `o` is the other zone. */
  async function two(options: Partial<ClusterOptions> = {}) {
    const w = new World();
    const h = w.add("h:1", "h1", "h");
    const o = w.add("o:1", "o1", "o");
    const c = await w.cluster({ zone: "h", ...options });
    return { w, h, o, c };
  }

  test("sends nothing of its own after a refusal", async () => {
    const { h, o, c } = await two();
    const no = { status: Status.TooLarge, body: EMPTY };
    for (const at of [h, o]) {
      const { request } = at;
      at.request = async (frame, to) => {
        const reply = await request.call(at, frame, to);
        if (frame[0] === Op.Set) throw new StatusError(no.status, "");
        if (frame[0] !== Op.Batch) return reply;
        return { ...reply, body: encodeReplies([no, no]) };
      };
    }
    await expect(c.set("k", 1)).rejects.toThrow("TooLarge");
    const both = c.batch([op.set("k", 1), op.set("j", 1)]);
    await expect(both).rejects.toThrow("TooLarge");
    await c.flush();
    for (const { ops } of [h, o])
      expect(ops.filter((x) => x !== Op.Ping)).toEqual([Op.Set, Op.Batch]);
    c.close();
  });

  test.each([
    [Status.BadRequest, false],
    [Status.TooLarge, true],
  ])("a refill refused with %d goes to others: %p", async (status, goes) => {
    const { h, o, c } = await two();
    h.fail = new StatusError(status, "");
    const refill = c.set("k", 1, { lease: 1n });
    await expect(refill).rejects.toBe(h.fail);
    await c.flush();
    expect(o.store.has("k")).toBe(goes);
    c.close();
  });

  test("is waited for by flush, and by the key's next request", async () => {
    const { o, c } = await two();
    const gate = holding(o, (x) => x === Op.Set);
    await c.set("k", 1);
    let done = false;
    const flushed = c.flush().then(() => {
      done = true;
    });
    // Without an order of its own, the transport would let these overtake.
    const later = [
      c.del("k"),
      c.batch([op.del("k"), op.del("j")]),
      c.set("k", 2),
    ];
    await Bun.sleep(5);
    expect(done).toBe(false);
    expect(o.ops.filter((x) => x !== Op.Ping)).toEqual([]);
    await until(() => {
      gate.letGo();
      return done;
    });
    await Promise.all(later);
    await flushed;
    await c.flush();
    expect(o.ops.filter((x) => x !== Op.Ping)[0]).toBe(Op.Set);
    c.close();
  });

  test("leaves the zones alike when calls overlap", async () => {
    const { h, o, c } = await two();
    const request = h.request.bind(h);
    // What is sent first arrives last, as may be over `fetch`.
    let late = 0;
    h.request = async (frame, to) => {
      if (late > 0) await Bun.sleep(late--);
      return request(frame, to);
    };
    const overlap = async (...calls: (() => Promise<unknown>)[]) => {
      late = 10;
      await Promise.all(calls.map((call) => call()));
      late = 0;
      await c.flush();
      expect(o.store.get("k")).toEqual(h.store.get("k"));
      return h.store.has("k") ? c.get<number>("k") : null;
    };
    const set = (n: number) => () => c.set("k", n);
    const batch = (n: number) => () => c.batch([op.set("k", n), op.get("j")]);
    const del = () => c.del("k");
    expect(await overlap(set(1), set(2))).toBe(2);
    expect(await overlap(batch(3), batch(4))).toBe(4);
    expect(await overlap(set(5), batch(6), set(7))).toBe(7);
    expect(await overlap(set(8), del)).toBe(null);
    expect(await overlap(del, set(9))).toBe(9);
    expect(await overlap(() => c.batch([op.del("k")]), set(10))).toBe(10);
    c.close();
  });

  test("is waited for by flush when the call itself is not", async () => {
    const { h, o, c } = await two();
    const calls: [Op, () => Promise<unknown>][] = [
      [Op.Incr, () => c.incr("n")],
      [Op.LeaseSet, () => c.set("l", 1, { lease: BigInt(1) })],
      [Op.Batch, () => c.batch([op.incr("n"), op.get("j")])],
    ];
    for (const [held, call] of calls) {
      const gate = holding(h, (x) => x === held);
      const before = o.ops.length;
      const under = call();
      let done = false;
      const flushed = c.flush().then(() => {
        done = true;
      });
      // biome-ignore lint/performance/noAwaitInLoops: one call at a time
      await Bun.sleep(5);
      expect(done).toBe(false);
      await until(() => {
        gate.letGo();
        return done;
      });
      // The other zone was told.
      expect(o.ops.length).toBeGreaterThan(before);
      await Promise.all([under, flushed]);
    }
    c.close();
  });

  test("ends for flush though others go on writing", async () => {
    const { o, c } = await two();
    const request = o.request.bind(o);
    o.request = async (frame, to) => {
      await Bun.sleep(5);
      return request(frame, to);
    };
    const stop = new AbortController();
    const writer = (async () => {
      for (let i = 0; !stop.signal.aborted; i++) {
        // biome-ignore lint/performance/noAwaitInLoops: one after another
        await c.set(`other${i}`, i);
        await Bun.sleep(1);
      }
    })();
    await Bun.sleep(10);
    await c.set("mine", 1);
    const flushed = c.flush().then(() => o.store.has("mine"));
    expect(await Promise.race([flushed, Bun.sleep(1000)])).toBe(true);
    stop.abort();
    await writer;
    c.close();
  });

  test("is a copy only if a request can hold it", async () => {
    const { h, o, c } = await two();
    const long = "k".repeat(1000);
    const small = new Uint8Array(1 << 19);
    const large = new Uint8Array(MAX_FRAME - 1000);
    o.store.set("s", encodeValue(small));
    o.store.set("l", encodeValue(large));
    o.store.set(long, encodeValue(large));
    // The large one fits alone, but not under the long key.
    const got = await c.batch([op.get("s"), op.get("l"), op.get(long)]);
    expect(got.map((v) => (v as Uint8Array).length)).toEqual([
      small.length,
      large.length,
      large.length,
    ]);
    await c.flush();
    expect(h.store.has("l")).toBe(true);
    expect(h.store.has(long)).toBe(false);
    // Nor for a lease.
    const { request } = h;
    h.request = (frame, to) =>
      frame[0] === Op.LeaseGet
        ? Promise.resolve({ status: Status.Lease, body: new Uint8Array(8) })
        : request.call(h, frame, to);
    const hit = await c.get<Uint8Array>(long, { lease: 1000 });
    expect(hit.kind === "hit" && hit.value.length).toBe(large.length);
    expect(o.ops).not.toContain(Op.LeaseGet);
    c.close();
  });

  test("a value with no room beside its TTL is asked for alone", async () => {
    const { o, c } = await two();
    const large = encodeValue(new Uint8Array(MAX_FRAME - 5));
    o.store.set("k", large);
    // As the real one does with what its answer has no room for.
    const { request } = o;
    o.request = async (frame, to) => {
      const reply = await request.call(o, frame, to);
      if (reply.body.length <= MAX_FRAME) return reply;
      const no = { status: Status.TooLarge, body: EMPTY };
      const [ttl] = decodeReplies(reply.body);
      return { ...reply, body: encodeReplies([must(ttl), no]) };
    };
    expect((await c.get<Uint8Array>("k"))?.length).toBe(MAX_FRAME - 5);
    o.store.delete("k");
    expect(await c.get("k")).toBeNull();
    c.close();
  });

  test("goes straight on over a transport that keeps order", async () => {
    const { o, c } = await two();
    Object.assign(o, { ordered: true });
    const gate = holding(o, (x) => x === Op.Set);
    await c.set("k", 1);
    expect(await c.del("k")).toBe(true);
    expect(o.ops.at(-1)).toBe(Op.Del);
    gate.letGo();
    c.close();
  });

  test("is not sent once too much is under way", async () => {
    const warn = spyOn(console, "warn").mockImplementation(() => undefined);
    const { o, c } = await two();
    const gate = holding(o, (x) => x === Op.Set);
    const big = new Uint8Array(40 << 20);
    await c.set("a", big);
    await c.set("b", big);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(gate.held()).toBe(1);
    gate.letGo();
    await c.flush();
    expect(o.store.has("a")).toBe(true);
    expect(o.store.has("b")).toBe(false);
    await c.set("b", 1);
    gate.letGo();
    await c.flush();
    expect(o.store.has("b")).toBe(true);
    warn.mockRestore();
    c.close();
  });

  test("may fail without the call failing", async () => {
    const { o, c } = await two();
    o.fail = new ClosedError();
    await c.set("k", 1);
    await c.flush();
    expect(c.live()).toEqual(["h1"]);
    await c.set("k", 2);
    expect(await c.del("k")).toBe(true);
    c.close();
  });

  test("is given up with the server it waits for", async () => {
    const { o, c } = await two();
    let asked = 0;
    // As one that fell silent.
    o.request = async () => {
      asked++;
      await Bun.sleep(50);
      throw new Error("silent");
    };
    for (let i = 0; i < 20; i++) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await c.set("k", i);
    }
    await c.flush();
    expect(asked).toBe(1);
    c.close();
  });

  test("fails with the server it waits for, not after another silence each", async () => {
    const { h, c } = await two({ failover: { failures: 2, retryMs: NEVER } });
    let asked = 0;
    h.request = async () => {
      asked++;
      await Bun.sleep(20);
      throw new Error("silent");
    };
    const calls = Array.from({ length: 5 }, (_, i) => [
      c.set("k", i),
      c.del("k"),
      c.batch([op.set("k", i)]),
    ]);
    for (const { status } of await Promise.allSettled(calls.flat()))
      expect(status).toBe("rejected");
    // As many as it takes to drop it.
    expect(asked).toBe(2);
    await c.set("k", 9);
    expect(await c.get<number>("k")).toBe(9);
    c.close();
  });

  test("fails with the call it waits for if no server is ever dropped", async () => {
    const { h, o, c } = await two({ failover: null });
    const real = h.request.bind(h);
    let asked = 0;
    let isSilent: boolean = true;
    const falling: Fake["request"] = async (frame, to) => {
      if (!isSilent) return real(frame, to);
      asked++;
      await Bun.sleep(20);
      throw timedOut("the server", 20);
    };
    const calls = () =>
      [1, 2, 3].flatMap((i) => [
        c.set("k", i),
        c.del("k"),
        c.batch([op.set("k", i)]),
      ]);
    h.request = falling;
    const [first, ...rest] = await Promise.allSettled(calls());
    // The second is one that says what it missed, which is not over yet.
    expect(asked).toBe(2);
    const { reason } = first as PromiseRejectedResult;
    expect(reason.code).toBe("ETIMEDOUT");
    for (const result of rest) {
      const late = (result as PromiseRejectedResult).reason;
      expect(late.message).toMatch(NOT_SENT);
      expect(late.cause).toBe(reason);
    }
    // One made after that finds out for itself.
    await c.flush();
    isSilent = false;
    await Promise.all(calls());
    await c.flush();
    expect(o.store.get("k")).toEqual(encodeValue(3));
    // Nor do those that nobody waits for take their turns.
    isSilent = true;
    asked = 0;
    o.request = falling;
    await Promise.allSettled(calls());
    await c.flush();
    // One each, and one that says what they missed.
    expect(asked).toBe(4);
    c.close();
  });

  test("a delete of a stale copy that is lost is repeated", async () => {
    const { o, c } = await two({ failover: { failures: 3, retryMs: NEVER } });
    const real = o.request.bind(o);
    let left = 0;
    o.request = async (frame, to) => {
      const isDel = frame[0] === Op.Del || frame[0] === Op.Batch;
      if (isDel && left-- > 0) throw new ClosedError();
      return real(frame, to);
    };
    const getdel = () => c.getdel("k");
    const batch = async () => (await c.batch([op.getdel("k")]))[0];
    for (const [take, lost, held] of [
      [getdel, 1, undefined],
      [batch, 1, undefined],
      // Flush waits for one more, and not for as long as it takes.
      [getdel, 2, encodeValue(1)],
    ] as const) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await c.set("k", 1);
      await c.flush();
      left = lost;
      expect(await take()).toBe(1);
      await c.flush();
      expect(o.store.get("k")).toEqual(held);
    }
    await until(() => !o.store.has("k"));
    c.close();
  });

  test("a batch whose server is another by now undoes no later write", async () => {
    const { h, o, c } = await two();
    // As `tcp` does: they go out in the order they were made.
    for (const fake of [h, o]) Object.assign(fake, { ordered: true });
    for (const [i, first] of [
      () => c.batch([op.set("k", 1)]),
      () => c.batch([op.del("k"), op.set("j", 1)]),
    ].entries()) {
      h.who = { ...h.who, name: `new${i}` };
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await Promise.all([first(), c.set("k", 2)]);
      await c.flush();
      expect(h.store.get("k")).toEqual(encodeValue(2));
      expect(o.store.get("k")).toEqual(encodeValue(2));
    }
    c.close();
  });

  test("nor does one to the only server there is", async () => {
    const w = new World();
    const h = w.add("a:1", "h");
    Object.assign(h, { ordered: true });
    const c = await w.cluster({ zone: "a" });
    h.who = { ...h.who, name: "new" };
    await Promise.all([
      c.batch([op.set("k", 1), op.set("j", 1)]),
      c.set("k", 2),
      c.batch([op.set("j", 2)]),
    ]);
    expect(h.store.get("k")).toEqual(encodeValue(2));
    expect(h.store.get("j")).toEqual(encodeValue(2));
    c.close();
  });

  test.each([1, 2])(
    "nor do later ones overtake what waits for it, in %d zones",
    async (zones) => {
      const w = new World();
      const fakes = ["a", "b"]
        .slice(0, zones)
        .map((z) => w.add(`${z}:1`, z, z));
      for (const fake of fakes) Object.assign(fake, { ordered: true });
      const [h] = fakes as [Fake];
      const c = await w.cluster({ zone: "a" });
      const answers = answering(h);
      h.who = { ...h.who, name: "new" };
      const calls: Promise<unknown>[] = [c.set("k", 1), c.set("j", 1)];
      await until(() => answers.length === 2);
      // Both are sent again and not answered: these wait, the batch for longer
      // than what comes after it, and the last is not to go ahead of any.
      calls.push(
        c.batch([op.set("k", 2), op.set("j", 2)]),
        c.set("k", 3),
        c.set("j", 3),
        c.batch([op.set("j", 4)]),
      );
      must(answers.shift())();
      await Bun.sleep(5);
      must(answers.shift())();
      const rest = setInterval(() => answers.shift()?.(), 1);
      await Promise.all(calls);
      await c.flush();
      clearInterval(rest);
      for (const fake of fakes) {
        expect(fake.store.get("k")).toEqual(encodeValue(3));
        expect(fake.store.get("j")).toEqual(encodeValue(4));
      }
      c.close();
    },
  );

  test("deletes no copy for a change that was not sent", async () => {
    const { h, o, c } = await two();
    h.request = async () => {
      await Bun.sleep(20);
      throw new Error("silent");
    };
    const [set, late] = await Promise.allSettled([
      c.set("k", 1),
      c.getdel("k"),
    ]);
    expect(set.status).toBe("rejected");
    expect((late as PromiseRejectedResult).reason.message).toMatch(NOT_SENT);
    await c.flush();
    expect(o.store.get("k")).toEqual(encodeValue(1));
    c.close();
  });

  test("a lease set comes before an expire made after it", async () => {
    const { h, o, c } = await two();
    const request = h.request.bind(h);
    h.request = async (frame, to) => {
      if (frame[0] === Op.LeaseSet) await Bun.sleep(10);
      return request(frame, to);
    };
    const set = c.set("k", 1, { lease: 1n });
    expect(await c.expire("k", 5000)).toBe(true);
    await set;
    await c.flush();
    expect([h.ttls.get("k"), o.ttls.get("k")]).toEqual([5000, 5000]);
    c.close();
  });

  test("a lease set does not overtake what came after it", async () => {
    const { h, o, c } = await two();
    const gate = holding(h, (x) => x === Op.LeaseSet);
    const after = async (key: string, next: () => Promise<unknown>) => {
      const set = c.set(key, 1, { lease: 1n });
      await until(() => gate.held() === 1);
      const later = next();
      gate.letGo();
      expect(await set).toBe(true);
      await later;
      await c.flush();
      return o.store.get(key);
    };
    const stored = encodeValue(1);
    expect(await after("alone", async () => undefined)).toEqual(stored);
    expect(await after("read", () => c.get("read"))).toEqual(stored);
    expect(await after("del", () => c.del("del"))).toBeUndefined();
    const batch = () => c.batch([op.del("batch")]);
    expect(await after("batch", batch)).toBeUndefined();
    const second = encodeValue(2);
    expect(await after("set", () => c.set("set", 2))).toEqual(second);
    c.close();
  });

  test("a lease set is copied if nothing replaced its value", async () => {
    const { h, o, c } = await two();
    const real = h.request.bind(h);
    let sets = 0;
    h.request = async (frame, to) => {
      if (frame[0] !== Op.LeaseSet) return real(frame, to);
      const isFirst = sets++ % 2 === 0;
      const reply = isFirst
        ? real(frame, to)
        : { status: Status.NotFound, body: new Uint8Array(0) };
      await Bun.sleep(20);
      return reply;
    };
    const stored = encodeValue(1);
    // Another one that is refused takes nothing from it.
    const twice = [1, 2].map((n) => c.set("twice", n, { lease: 1n }));
    expect(await Promise.all(twice)).toEqual([true, false]);
    // Nor does an add that finds it there.
    const add = c.set("add", 1, { lease: 1n });
    expect(await c.add("add", 2)).toBe(false);
    expect(await add).toBe(true);
    sets = 0;
    // What changes only its time goes after it.
    o.store.set("touch", encodeValue(0));
    const touched = c.set("touch", 1, { lease: 1n });
    expect(await c.expire("touch", 5000)).toBe(true);
    await touched;
    await c.flush();
    for (const { store } of [h, o])
      for (const key of ["twice", "add", "touch"])
        expect(store.get(key)).toEqual(stored);
    expect(o.ttls.get("touch")).toBe(5000);
    // What a change at home leaves is not written over.
    sets = 0;
    const gone = c.set("gone", 1, { lease: 1n });
    await c.getdel("gone");
    await gone;
    await c.flush();
    expect([h.store.has("gone"), o.store.has("gone")]).toEqual([false, false]);
    c.close();
  });

  test("a lease set away from home is copied unless home changed the key", async () => {
    const { h, o, c } = await two({ zone: "o" });
    const add = () => c.add("k", 2);
    const batch = () => c.batch([op.get("j"), op.add("k", 2)]);
    const getdel = () => c.getdel("k");
    /** What the zones have after `calls` that overlap a lease set of 1, if the
     * home zone had `old`. */
    const after = async (
      old: number | null,
      ...calls: (() => Promise<unknown>)[]
    ) => {
      h.store.clear();
      o.store.clear();
      if (old !== null) h.store.set("k", encodeValue(old));
      const set = c.set("k", 1, { lease: 1n });
      await Promise.all([set, ...calls.map((call) => call())]);
      await c.flush();
      return [h, o].map(({ store }) => {
        const value = store.get("k");
        return value && decodeValue<number>(value);
      });
    };
    expect(await after(0, add)).toEqual([1, 1]);
    expect(await after(0, batch)).toEqual([1, 1]);
    expect(await after(null, getdel)).toEqual([1, 1]);
    expect(await after(0, add, batch)).toEqual([1, 1]);
    expect(await after(null, add)).toEqual([2, undefined]);
    expect(await after(null, batch)).toEqual([2, undefined]);
    expect(await after(0, getdel)).toEqual([undefined, undefined]);
    expect(await after(0, add, getdel)).toEqual([undefined, undefined]);
    expect(await after(0, add, () => c.set("k", 3))).toEqual([3, 3]);
    c.close();
  });

  test("a delete fails if a zone that is up does not confirm it", async () => {
    const { h, o, c } = await two();
    await c.batch([op.set("k", 1), op.set("j", 1)]);
    await c.flush();
    o.fail = new ClosedError();
    await expect(c.del("k")).rejects.toBeInstanceOf(ClosedError);
    expect(h.store.has("k")).toBe(false);
    // Known to be down, it is not asked.
    expect(await c.del("j")).toBe(true);
    // None is up: the own one is asked.
    h.fail = new ClosedError();
    await expect(c.get("k")).rejects.toBeInstanceOf(ClosedError);
    await expect(c.del("k")).rejects.toBeInstanceOf(ClosedError);
    await expect(c.batch([op.del("k")])).rejects.toBeInstanceOf(ClosedError);
    h.fail = null;
    expect(await c.batch([op.del("k")])).toEqual([false]);
    c.close();
  });

  test("a change whose answer is lost leaves no stale copy", async () => {
    const error = (e: Error, ordered: boolean) => async () => {
      const { h, o, c } = await two();
      Object.assign(h, { ordered });
      for (const batch of [false, true]) {
        // biome-ignore lint/performance/noAwaitInLoops: one case at a time
        await c.set("k", 1);
        await c.flush();
        h.fail = e;
        await expect(
          batch ? c.batch([op.incr("k")]) : c.incr("k"),
        ).rejects.toBe(e);
        h.fail = null;
        await c.ping();
        await c.flush();
      }
      c.close();
      return o.ops.filter((x) => x === Op.Del || x === Op.Batch).length;
    };
    expect(await error(new ClosedError(), true)()).toBe(2);
    expect(await error(new DecodeError("bad"), true)()).toBe(2);
    // `tcp` would have said so; `fetch` cannot tell.
    expect(await error(new Error("refused"), true)()).toBe(0);
    expect(await error(new Error("fetch failed"), false)()).toBe(2);
  });

  test("a read that fails in the own zone is answered by the other", async () => {
    const { h, o, c } = await two();
    o.store.set("k", encodeValue(1));
    h.fail = new ClosedError();
    expect(await c.batch([op.get("k"), op.get("no")])).toEqual([1, null]);
    // Both fail: the own zone's error, as the other's adds nothing.
    o.fail = new Error("other");
    await expect(c.get("k")).rejects.toBe(o.fail);
    c.close();
    // A miss stands if the other zone fails.
    const again = await two();
    again.o.fail = new Error("other");
    expect(await again.c.get("k")).toBeNull();
    again.c.close();
  });
});

describe("batches over servers that move", () => {
  test("are split anew over those of the zone", async () => {
    const w = new World();
    const one = w.add("a:1", "n1");
    w.add("a:2", "n2");
    const c = await w.cluster();
    const keys = Array.from({ length: 40 }, (_, i) => `k${i}`).filter(
      (k) => c.nodeFor(k) === "n1",
    );
    one.who = { name: "n3", zone: "a", instance: "1" };
    await c.batch(keys.map((k, i) => op.set(k, i)));
    expect(c.live()).toEqual(["n3", "n2"]);
    expect(await c.batch(keys.map((k) => op.get<number>(k)))).toEqual(
      keys.map((_, i) => i),
    );
    c.close();
  });

  test("go whole to the only server there is, whatever it is called", async () => {
    const w = new World();
    const one = w.add("a:1", "n1");
    const c = await w.cluster();
    one.who = { name: "n2", zone: "a", instance: "1" };
    expect(await c.batch([op.set("k", 1), op.get("k")])).toEqual([
      undefined,
      1,
    ]);
    // In another zone, it is no server of the one that was asked.
    one.who = { name: "n2", zone: "b", instance: "2" };
    await expect(c.batch([op.get("k")])).rejects.toBeInstanceOf(MovedError);
    expect(await c.batch([op.get("k")])).toEqual([1]);
    c.close();
  });

  test("wait for the servers together when many find that out at once", async () => {
    const w = new World();
    w.add("a:1", "n1");
    const two = w.add("a:2", "n2");
    let asked = 0;
    w.dress = (addr, t) => {
      const ping = t.ping.bind(t);
      if (addr === "a:1")
        t.ping = async () => {
          if (two.who.name === "n1") asked++;
          await ping();
        };
      return t;
    };
    const c = await w.cluster();
    const all = Array.from({ length: 100 }, (_, i) => `k${i}`);
    const keys = all.filter((k) => c.nodeFor(k) === "n2");
    // Until it answers no longer at its old address, that is asked each time.
    two.who = { name: "n1", zone: "a", instance: "1" };
    await Promise.allSettled(keys.map((k) => c.get(k)));
    expect(asked).toBeGreaterThan(0);
    expect(asked).toBeLessThan(5);
    c.close();
  });

  test("have nothing done twice where a server says who it is with its answer", async () => {
    // As `http` does: by then it has done the request.
    const w = new World();
    const [one, two] = [w.add("a:1", "n1"), w.add("a:2", "n2")];
    const ask = one.request.bind(one);
    one.request = async (frame, to) => {
      const answer = await ask(frame);
      if (to === undefined || isSame(one.who, to)) return answer;
      throw new MovedError(one.who, to, answer);
    };
    const c = await w.cluster();
    const all = Array.from({ length: 400 }, (_, i) => `k${i}`);
    const keys = all.filter((k) => c.nodeFor(k) === "n1");
    const move = async (name: string) => {
      one.who = { name, zone: "a", instance: name };
      one.counters.clear();
      two.counters.clear();
    };
    const ones = keys.map(() => 1);
    await move("n3");
    expect(await c.batch(keys.map((k) => op.incr(k)))).toEqual(ones);
    // Some are of the other one by now, and that one has to do them.
    const at = keys.map((k) => c.nodeFor(k));
    expect(new Set(at)).toEqual(new Set(["n2", "n3"]));
    expect(two.counters.size).toBe(at.filter((n) => n === "n2").length);
    const [key] = keys.filter((k) => c.nodeFor(k) === "n3") as [string];
    await move("n1");
    expect(await c.incr(key)).toBe(1);
    expect(one.counters.get(key)).toBe(1);
    c.close();

    // The only server there is.
    const only = await w.cluster({ servers: ["a:1"] });
    await move("n3");
    expect(await only.batch([op.incr("k"), op.incr("k")])).toEqual([1, 2]);
    expect(one.counters.get("k")).toBe(2);
    only.close();
  });

  test.each([
    ["alone", "own"],
    ["alone", "other"],
    ["in a batch", "own"],
    ["in a batch", "other"],
  ])(
    "writes %s that overlap one leave the zones alike: the %s moves",
    async (how, moving) => {
      const w = new World();
      const one = w.add("a:1", "n1", "a", "1");
      const other = w.add("b:1", "n2", "b", "1");
      // One of the name it takes, so that who has it is asked first.
      const twin = w.add("a:2", "n3", "a", "2");
      for (const fake of [one, other, twin])
        Object.assign(fake, { ordered: true });
      const near = await w.cluster({ zone: "a" });
      const [key, also] = Array.from({ length: 99 }, (_, i) => `k${i}`).filter(
        (k) => near.nodeFor(k) === "n1",
      ) as [string, string];
      near.close();
      const c = await w.cluster({ zone: moving === "own" ? "a" : "b" });
      twin.fail = new ClosedError();
      const gate = holding(twin, (op) => op === Op.Ping);
      one.who = { name: "n3", zone: "a", instance: "3" };
      const set = (n: number) =>
        how === "alone"
          ? c.set(key, n)
          : c.batch([op.set(key, n), op.set(also, n)]);
      const first = set(1);
      await until(() => gate.held() > 0);
      const second = set(2);
      // The next one knows where to go before the second has been sent again.
      gate.letGo();
      await until(() => c.live().includes("n3"));
      await Bun.sleep(1);
      const third = set(3);
      await Bun.sleep(1);
      gate.letGo();
      await Promise.all([first, second, third]);
      await c.flush();
      for (const fake of [one, other])
        expect(decodeValue(must(fake.store.get(key)))).toBe(3);
      c.close();
    },
  );

  test.each([1, 2])(
    "what nobody waits for reaches the one there now, %d at once",
    async (n) => {
      const w = new World();
      w.add("a:1", "n1");
      const other = w.add("b:1", "n2", "b");
      const c = await w.cluster({ zone: "a" });
      const keys = Array.from({ length: n }, (_, i) => `k${i}`);
      const stale = encodeValue(1);
      for (const key of keys) other.store.set(key, stale);
      other.who = { name: "n3", zone: "b", instance: "1" };
      await c.batch(keys.map((k) => op.incr(k)));
      await c.flush();
      expect(other.store.size).toBe(0);
      other.who = { name: "n4", zone: "b", instance: "2" };
      if (n === 1) await c.set(must(keys[0]), 1);
      else await c.batch(keys.map((k) => op.set(k, 1)));
      await c.flush();
      expect(other.store.size).toBe(n);
      c.close();
    },
  );

  test.each([1, 2])(
    "deletes of copies that moved and were lost are repeated, %d at once",
    async (n) => {
      const w = new World();
      w.add("a:1", "n1");
      const other = w.add("b:1", "n2", "b");
      const failover = { failures: 3, retryMs: NEVER };
      const c = await w.cluster({ zone: "a", failover });
      const keys = Array.from({ length: n }, (_, i) => `k${i}`);
      for (const key of keys) other.store.set(key, encodeValue(1));
      other.who = { name: "n3", zone: "b", instance: "1" };
      const real = other.request.bind(other);
      let lost = 0;
      other.request = (frame, to) =>
        to?.name === "n3" && lost++ === 0
          ? Promise.reject(new ClosedError())
          : real(frame, to);
      if (n === 1) await c.incr(must(keys[0]));
      else await c.batch(keys.map((k) => op.incr(k)));
      await c.flush();
      expect(lost).toBe(2);
      expect(other.store.size).toBe(0);
      c.close();
    },
  );

  test("a delete of a copy leaves what is the home zone by now", async () => {
    const w = new World();
    const home = w.add("a:1", "n1");
    const other = w.add("b:1", "n2", "b");
    const c = await w.cluster({ zone: "b" });
    const gate = holding(
      other,
      (op) => op === Op.Del && other.who.name === "n2",
    );
    await c.incr("k");
    await until(() => gate.held() > 0);
    home.who = { name: "n1", zone: "z", instance: "1" };
    other.who = { name: "n3", zone: "b", instance: "1" };
    await c.ping();
    expect(c.zones()).toEqual(["b", "z"]);
    other.store.set("k", encodeValue(1));
    gate.letGo();
    await c.flush();
    expect(other.store.has("k")).toBe(true);
    c.close();
  });

  test("a server that keeps changing is a failure in the end", async () => {
    const w = new World();
    const one = w.add("a:1", "n0");
    w.add("a:2", "other");
    const c = await w.cluster();
    let n = 0;
    const real = one.request.bind(one);
    one.request = (frame, to): Promise<Reply> => {
      n++;
      one.who = { name: `n${n}`, zone: "a", instance: "0" };
      return real(frame, to);
    };
    const keys = Array.from({ length: 400 }, (_, i) => `k${i}`);
    await expect(c.batch(keys.map((k) => op.get(k)))).rejects.toBeInstanceOf(
      MovedError,
    );
    one.request = real;
    expect(await c.get("k")).toBeNull();
    expect(Status.Ok).toBe(0);
    c.close();
  });
});
