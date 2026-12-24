/**
 * What a client of several servers does about one that fails and comes back:
 * each test is a failure that once went wrong. Over real servers, by both
 * transports, and over fake ones for what a real one does only by accident. The
 * Rust client's `tests/resilience.rs` has the same.
 */
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { createServer, connect as dialUp, type Socket } from "node:net";
import {
  type Client,
  ClosedError,
  type ClusterOptions,
  cluster,
  DecodeError,
  decodeValue,
  encodeValue,
  Op,
  op,
  Status,
  UnconfirmedError,
} from "../src/index";
import { Changes, Missed } from "../src/missed";
import { hash } from "../src/ring";
import { http } from "../src/transport/http";
import { tcp } from "../src/transport/tcp";
import { Fake } from "./fake";
import { keyOn, must, until } from "./must";
import { connect, startServer, type TestServer } from "./server";

const HOUR = 3_600_000;
const MINUTE = 60_000;
/** Longer than any test. */
const NEVER = HOUR;
const RETRY = 100;
const SILENCE = 500;
const CONFIRM = /confirm must be/;

type Kind = "tcp" | "http";

/** How a {@link Line} is: `hung` takes connections and nothing comes of them;
 * `cut` closes every one at once. */
type State = "up" | "hung" | "cut";

/** A way to a server that can fail. */
class Line {
  private state: State = "up";
  private readonly sockets = new Set<Socket>();
  private readonly listener;

  constructor(private readonly to: number) {
    this.listener = createServer((client) => {
      this.sockets.add(client);
      client.on("error", () => undefined);
      client.on("close", () => this.sockets.delete(client));
      if (this.state === "cut") client.destroy();
      if (this.state !== "up") return;
      const server = dialUp(this.to, "127.0.0.1");
      this.sockets.add(server);
      server.on("error", () => undefined);
      server.on("close", () => {
        this.sockets.delete(server);
        client.destroy();
      });
      client.on("close", () => server.destroy());
      client.on("data", (d) => this.state === "up" && server.write(d));
      server.on("data", (d) => this.state === "up" && client.write(d));
    });
  }

  async listen(): Promise<number> {
    await new Promise<void>((done) =>
      this.listener.listen(0, "127.0.0.1", done),
    );
    return (this.listener.address() as { port: number }).port;
  }

  set(state: State): void {
    // What hung does not go on later.
    if (state !== "hung") for (const s of this.sockets) s.destroy();
    this.state = state;
  }

  close(): void {
    this.set("cut");
    this.listener.close();
  }
}

describe.each(["tcp", "http"] as const)("over %s", (kind: Kind) => {
  let servers: TestServer[] = [];
  let open: { close(): unknown }[] = [];

  afterEach(async () => {
    for (const c of open) c.close();
    open = [];
    await Promise.all(servers.map((s) => s.stop()));
    servers = [];
  });

  /** A server in each of `zones`. */
  async function start(...zones: string[]): Promise<TestServer[]> {
    servers = await Promise.all(
      zones.map((zone) => startServer({ OXICACHE_ZONE: zone })),
    );
    return servers;
  }

  function portOf(s: TestServer): number {
    return kind === "tcp" ? s.port : s.httpPort;
  }

  /** A line to a server, and that server as it is behind it. */
  async function line(s: TestServer): Promise<[Line, TestServer]> {
    const way = new Line(portOf(s));
    const port = await way.listen();
    open.push(way);
    return [way, { ...s, port, httpPort: port }];
  }

  async function client(
    to: readonly TestServer[],
    zone: string,
    options: Partial<ClusterOptions> = {},
  ): Promise<Client> {
    const via = kind === "tcp" ? tcp : http;
    const c = await cluster({
      servers: to.map((s) => ({
        name: s.name,
        zone: s.zone,
        addr: `127.0.0.1:${portOf(s)}`,
      })),
      open: (host, port) =>
        via({ host, port, token: "any", silenceMs: SILENCE }),
      zone,
      failover: { failures: 1, retryMs: RETRY },
      ...options,
    } as ClusterOptions);
    open.push(c);
    return c;
  }

  /** What each server holds under `key`, asked directly. */
  async function held(of: readonly TestServer[], key: string) {
    return Promise.all(
      of.map(async (s) => {
        const c = await connect(s);
        const got = await c.get(key);
        c.close();
        return got;
      }),
    );
  }

  /** Start one anew at the address of `s`, which was stopped: it is empty. */
  async function restart(s: TestServer): Promise<TestServer> {
    const fresh = await startServer(
      {
        OXICACHE_ZONE: s.zone,
        OXICACHE_NAME: s.name,
        OXICACHE_HTTP_ADDR: `127.0.0.1:${s.httpPort}`,
      },
      s.port,
    );
    servers.push(fresh);
    return fresh;
  }

  test("an empty zone is filled from the other", async () => {
    const [a, b] = (await start("a", "b")) as [TestServer, TestServer];
    const writer = await client([a, b], "a");
    const keys = Array.from({ length: 60 }, (_, i) => `key:${i}`);
    const ttls = [undefined, HOUR, 20_000];
    for (const [i, key] of keys.entries()) {
      const ttl = ttls[i % 3];
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await writer.set(key, "v", ttl === undefined ? {} : { ttl });
    }
    await writer.flush();
    await b.stop();
    const back = await restart(b);
    expect(await held([back], "key:0")).toEqual([null]);

    const c = await client([a, back], "b");
    const leased = await Promise.all(
      keys.slice(0, 20).map((key) => c.get(key, { lease: HOUR })),
    );
    // Not one is asked of the source.
    for (const got of leased) expect(got).toEqual({ kind: "hit", value: "v" });
    for (const key of keys.slice(20, 40)) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      expect(await c.get(key)).toBe("v");
    }
    const batch = await c.batch(keys.slice(40).map((key) => op.get(key)));
    expect(batch).toEqual(Array(20).fill("v"));

    await c.flush();
    const direct = await connect(back);
    for (const [i, key] of keys.entries()) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      expect(await direct.get(key)).toBe("v");
      const left = must(await direct.ttl(key));
      const most = i % 3 === 2 ? 20_000 : MINUTE;
      expect(left).toBeLessThanOrEqual(most);
      expect(left).toBeGreaterThan(most - 15_000);
    }
    direct.close();
    // What a copy has left is not what the key has.
    expect(await c.ttl("key:0")).toBe(Number.POSITIVE_INFINITY);
    expect(await c.batch([op.ttl("key:0")])).toEqual([
      Number.POSITIVE_INFINITY,
    ]);
    expect(must(await c.ttl("key:1"))).toBeGreaterThan(2 * MINUTE);
  });

  test("what may be a counter is not copied", async () => {
    const [a, b] = (await start("a", "b")) as [TestServer, TestServer];
    const c = await client([a, b], "b");
    expect(await c.incr("n", 5)).toBe(5);
    expect(await c.get("n")).toBe(5);
    expect(await c.batch([op.get("n")])).toEqual([5]);
    await c.flush();
    expect(await held([b], "n")).toEqual([null]);

    // Nor does the home zone get one back that would soon be gone, counted on or
    // not: whoever has the lease stores it for good.
    const home = await client([a, b], "a");
    await home.set("m", 100);
    await home.flush();
    const direct = await connect(a);
    await direct.del("m");
    direct.close();
    expect(await home.get("m")).toBe(100);
    const lease = await home.get("m", { lease: HOUR });
    if (lease.kind !== "won") throw new Error("the home zone has it");
    expect(await home.set("m", 100, { lease: lease.token })).toBe(true);
    expect(await home.incr("m")).toBe(101);
    expect(await home.ttl("m")).toBe(Number.POSITIVE_INFINITY);
  });

  test("no request waits for a server that is known to hang", async () => {
    const [a, b] = (await start("a", "b")) as [TestServer, TestServer];
    const [way, via] = await line(b);
    const c = await client([a, via], "b");
    await c.set("k", "v");
    await c.flush();
    const lease = await c.get("leased", { lease: HOUR });
    if (lease.kind !== "won") throw new Error("nobody has it");
    way.set("hung");
    expect(await c.get("k")).toBe("v");
    expect(c.live()).toEqual([a.name]);
    const taken = async (f: () => Promise<unknown>) => {
      const start = performance.now();
      await f();
      return performance.now() - start;
    };
    // Its lease is as good as gone.
    const set = () => c.set("leased", "v", { lease: lease.token });
    expect(
      await taken(async () => expect(await set()).toBe(false)),
    ).toBeLessThan(250);
    // Longer than it takes for several pings to fail.
    const since = performance.now();
    let longest = 0;
    while (performance.now() - since < 1500) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      const ms = await taken(async () => {
        expect(await c.get("k")).toBe("v");
        await c.set("other", "v");
        await c.del("other");
      });
      longest = Math.max(longest, ms);
      await Bun.sleep(5);
    }
    expect(longest).toBeLessThan(250);
    // Nobody asks for anything, and still it is back.
    way.set("up");
    await until(() => c.live().length === 2);
    expect(c.nodeFor("k")).toBe(b.name);
  });

  test("a dead server's keys are read by the other zone's own ring", async () => {
    const all = await start("b", "b", "a", "a", "a");
    const [dying, neighbour] = all as [TestServer, TestServer];
    const c = await client(all, "b");
    const keys = Array.from({ length: 60 }, (_, i) => `key:${i}`);
    await Promise.all(keys.map((key) => c.set(key, "1")));
    await c.flush();
    const lost = keys.filter((key) => c.nodeFor(key) === dying.name);
    expect(lost.length).toBeGreaterThan(5);
    await dying.stop();
    for (const key of keys) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      expect(await c.get(key)).toBe("1");
      expect((await c.get(key, { lease: HOUR })).kind).toBe("hit");
    }
    for (const key of lost) {
      expect(c.nodeFor(key)).toBe(must(c.nodeIn("a", key)));
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await c.set(key, "2");
      expect(await c.get(key)).toBe("2");
    }
    await c.flush();
    for (const key of lost) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      expect(await held([neighbour], key)).toEqual([null]);
    }
    // Back, it has none of them, and neither has the other zone.
    await restart(dying);
    await until(() => c.live().length === 5);
    await c.flush();
    for (const key of keys) {
      const is = lost.includes(key) ? null : "1";
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      expect([key, await c.get(key)]).toEqual([key, is]);
    }
  });

  test("at home the neighbours take over", async () => {
    const all = await start("a", "a", "b");
    const [dying] = all as [TestServer];
    const c = await client(all, "b");
    const key = must(
      Array.from({ length: 1000 }, (_, i) => `n:${i}`).find(
        (k) => c.nodeIn("a", k) === dying.name,
      ),
    );
    await dying.stop();
    // One call finds out.
    await expect(c.incr(key)).rejects.toThrow();
    expect(await c.incr(key)).toBe(1);
    expect(await c.incr(key)).toBe(2);
    expect(await c.add(key, "lock")).toBe(false);
    expect(await c.get(key)).toBe(2);
  });

  test("a zone that was cut off forgets what it missed", async () => {
    const [a, b] = (await start("a", "b")) as [TestServer, TestServer];
    const [way, via] = await line(b);
    const c = await client([a, via], "a");
    const other = await client([a, b], "a");
    const keys = ["del", "set", "expire", "persist", "batch", "leased"];
    await Promise.all([...keys, "untouched"].map((key) => c.set(key, "old")));
    await c.flush();
    await (await connect(a)).del("leased");
    way.set("cut");
    // That the zone does not confirm it is an error once.
    await expect(c.del("del")).rejects.toThrow();
    await until(() => c.live().length === 1);
    await c.set("set", "new");
    await c.expire("expire", HOUR);
    await c.persist("persist");
    await c.batch([op.del("batch")]);
    const lease = await c.get("leased", { lease: HOUR });
    if (lease.kind !== "won") throw new Error("nobody has it");
    expect(await c.set("leased", "new", { lease: lease.token })).toBe(true);
    await c.flush();

    // Another client still finds the old one there, and copies it.
    expect(await other.get("del")).toBe("old");
    await other.flush();
    expect(await held([a, b], "del")).toEqual(["old", "old"]);

    way.set("up");
    await until(() => c.live().length === 2);
    await c.flush();
    for (const key of keys) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      expect(await held([a, b], key)).toEqual([null, null]);
    }
    expect(await held([a, b], "untouched")).toEqual(["old", "old"]);
  });

  test("an empty server leaves locks and counters alone", async () => {
    const [a, b] = (await start("a", "b")) as [TestServer, TestServer];
    const c = await client([a, b], "a");
    await b.stop();
    await c.del("nothing").catch(() => undefined);
    await until(() => c.live().length === 1);
    await c.set("k", "v");
    await c.set("n", 1);
    expect(await c.incr("n")).toBe(2);
    expect(await c.add("lock", "me")).toBe(true);
    const back = await restart(b);
    await until(() => c.live().length === 2);
    await c.flush();
    // What it missed is deleted in every zone, whether it still had it or not.
    expect(await held([a, back], "k")).toEqual([null, null]);
    expect(await held([a, back], "lock")).toEqual(["me", null]);
    expect(await c.get("n")).toBe(2);
  });

  test("what has run out is not deleted elsewhere", async () => {
    const [a, b] = (await start("a", "b")) as [TestServer, TestServer];
    const [way, via] = await line(b);
    const c = await client([a, via], "a");
    const ways = ["set", "early", "batch", "leased"];
    const keys = ways.flatMap((k) => [`short:${k}`, `long:${k}`]);
    const [atA, atB] = [await connect(a), await connect(b)];
    await Promise.all(keys.map((key) => atB.set(key, "old")));
    way.set("cut");
    await c.del("nothing").catch(() => undefined);
    await until(() => c.live().length === 1);
    const brief = 100;
    const write = async (of: string, ttl: number) => {
      await c.set(`${of}:set`, "v", { ttl });
      await c.set(`${of}:early`, "v", { ttl, early: ttl / 2 });
      await c.batch([op.set(`${of}:batch`, "v", { ttl })]);
      const lease = await c.get(`${of}:leased`, { lease: HOUR });
      if (lease.kind !== "won") throw new Error("nobody has it");
      const { token } = lease;
      expect(await c.set(`${of}:leased`, "v", { ttl, lease: token })).toBe(
        true,
      );
    };
    await write("short", brief);
    await write("long", HOUR);
    await c.flush();
    await Bun.sleep(2 * brief);
    // By somebody else.
    await Promise.all(keys.map((key) => atA.set(key, "new")));
    way.set("up");
    await until(() => c.live().length === 2);
    await c.flush();
    for (const key of keys) {
      const kept = key.startsWith("short") ? "new" : null;
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      expect([key, ...(await held([a, b], key))]).toEqual([key, kept, null]);
    }
  });

  test("a busy client gets its server back", async () => {
    const [a, b] = (await start("a", "b")) as [TestServer, TestServer];
    const [way, via] = await line(b);
    const c = await client([a, via], "a");
    way.set("cut");
    await c.del("nothing").catch(() => undefined);
    await until(() => c.live().length === 1);
    let isBusy: boolean = true;
    const writers = Array.from({ length: 64 }, async (_, w) => {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      for (let i = 0; isBusy; i++) await c.set(`${w}:${i}`, "v");
    });
    await Bun.sleep(200);
    way.set("up");
    const since = performance.now();
    while (c.live().length < 2 && performance.now() - since < 4000)
      // biome-ignore lint/performance/noAwaitInLoops: until then
      await Bun.sleep(5);
    const took = performance.now() - since;
    isBusy = false;
    await Promise.all(writers);
    expect(took).toBeLessThan(2000);
  });

  test("the servers of one zone forget what they missed", async () => {
    const [one, two] = (await start("a", "a")) as [TestServer, TestServer];
    const [way, via] = await line(one);
    const c = await client([via, two], "a");
    const key = keyOn(c, one.name);
    await c.set(key, "old");
    way.set("cut");
    await c.get(key).catch(() => undefined);
    await until(() => c.live().length === 1);
    await c.set(key, "new");
    expect(await c.batch([op.get(key)])).toEqual(["new"]);
    expect(await held([two], key)).toEqual(["new"]);
    way.set("up");
    await until(() => c.live().length === 2);
    await c.flush();
    expect(await c.get(key)).toBeNull();
    expect(await held([one, two], key)).toEqual([null, null]);
  });

  test("a change can wait for as many zones as are asked for", async () => {
    const all = await start("a", "b", "c");
    const [a, b, third] = all as [TestServer, TestServer, TestServer];
    const failover = { failures: 1, retryMs: NEVER };
    const [every, two, three, four] = (await Promise.all(
      (["all", 2, 3, 4] as const).map((confirm) =>
        client(all, "a", { confirm, failover }),
      ),
    )) as [Client, Client, Client, Client];
    // Without a flush: it waited for them.
    await every.set("k", "1");
    expect(await held(all, "k")).toEqual(["1", "1", "1"]);
    await three.set("k", "2");
    expect(await held(all, "k")).toEqual(["2", "2", "2"]);
    expect(await every.del("k")).toBe(true);
    expect(await every.del("k")).toBe(false);
    /** The zones a call that failed was missed by. */
    const missing = async (call: Promise<unknown>) => {
      const e = await call.then(
        () => null,
        (failed) => failed,
      );
      if (e === null) return null;
      if (e instanceof UnconfirmedError) return e.zones;
      throw e;
    };
    expect(await missing(four.set("k", "3"))).toEqual([]);

    await b.stop();
    for (const c of [every, two, three]) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await c.set("found out", "x").catch(() => undefined);
      await until(() => c.live().length === 2);
    }
    for (const [c, want] of [
      [every, ["b"]],
      [two, null],
      [three, ["b"]],
    ] as const) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      expect(await missing(c.set("k", "4"))).toEqual(want);
      expect(await held([a, third], "k")).toEqual(["4", "4"]);
      expect(await missing(c.expire("k", HOUR))).toEqual(want);
      expect(await missing(c.persist("k"))).toEqual(want);
      expect(await missing(c.batch([op.set("k", "5")]))).toEqual(want);
      expect(await missing(c.del("k"))).toEqual(want);
      const lease = await c.get("k", { lease: HOUR });
      if (lease.kind !== "won") throw new Error("it was deleted");
      const { token } = lease;
      expect(await missing(c.set("k", "6", { lease: token }))).toEqual(want);
      // What only one zone decides is not up to the others.
      expect(await c.incr("n")).toBeGreaterThan(0);
      await c.del("k").catch(() => undefined);
    }
  });
});

describe("with a server that hangs", () => {
  test("a read waits for it once, if there is another zone", async () => {
    const a = await startServer({ OXICACHE_ZONE: "a" });
    const b = await startServer({ OXICACHE_ZONE: "b" });
    const line = new Line(b.port);
    const port = await line.listen();
    const c = await cluster({
      servers: [`127.0.0.1:${a.port}`, `127.0.0.1:${port}`],
      open: (host, at) =>
        tcp({ host, port: at, token: "any", silenceMs: 2000 }),
      zone: "b",
    });
    await c.set("k", "v");
    await c.flush();
    // Until nothing it heard before counts.
    await Bun.sleep(700);
    line.set("hung");
    const start = performance.now();
    expect(await c.get("k")).toBe("v");
    // It looks every 500 ms, and gives one look more than the 2000 ms.
    const took = performance.now() - start;
    expect(took).toBeGreaterThan(1900);
    expect(took).toBeLessThan(2900);
    c.close();
    line.close();
    await Promise.all([a.stop(), b.stop()]);
  });

  test("over http a ping is given up when nobody waits for it any more", async () => {
    const line = new Line(1);
    line.set("hung");
    const port = await line.listen();
    const t = http({ host: "127.0.0.1", port, token: "any", silenceMs: 2000 });
    await expect(t.ping(50)).rejects.toThrow("for 50 ms");
    t.close();
    line.close();
  });
});

describe("the list of what servers missed", () => {
  const bytes = (s: string) => new TextEncoder().encode(s);
  const k = bytes("k");

  test("tells a change from those before and after it", () => {
    const changes = new Changes();
    const start = changes.now;
    expect(changes.isSame(k, start)).toBe(true);
    const set = changes.changed(k, true);
    expect(changes.isSame(k, start)).toBe(false);
    expect(changes.isReplaced(k, start, "s")).toBe(true);
    expect(changes.isSame(k, set)).toBe(true);
    expect(changes.isReplaced(k, set, "s")).toBe(false);
    // An expire leaves the value.
    changes.changed(k, false);
    expect(changes.isSame(k, set)).toBe(false);
    expect(changes.isReplaced(k, set, "s")).toBe(false);
    // Another key at the same place leaves it open what became of this one.
    const place = (key: Uint8Array) => hash(key) % 1024;
    // One that was not told has missed it, though others were.
    const last = changes.now;
    const number = changes.changedAt("s", k, true);
    expect(changes.isReplaced(k, last, "s")).toBe(true);
    expect(changes.isReplaced(k, last, "other")).toBe(false);
    changes.goesTo("other", k, number);
    expect(changes.isReplaced(k, last, "other")).toBe(true);
    // Nor does it count what an earlier change went to.
    changes.changedAt(null, k, true);
    changes.goesTo("s", k, number);
    expect(changes.isReplaced(k, last, "s")).toBe(false);
    // With very many servers some never pass for told, and none for another.
    const names = Array.from({ length: 100 }, (_, i) => `server ${i}`);
    for (const name of names) {
      changes.changedAt(name, k, true);
      const told = names.filter((n) => changes.isReplaced(k, last, n));
      expect(told.every((n) => n === name)).toBe(true);
    }
    const all = changes.changedAt(null, k, true);
    for (const name of names) changes.goesTo(name, k, all);
    expect(changes.isReplaced(k, last, "server 99")).toBe(false);
    const other = must(
      Array.from({ length: 100_000 }, (_, i) => bytes(`k${i}`)).find(
        (key) => place(key) === place(k),
      ),
    );
    const before = changes.now;
    changes.changed(k, true);
    changes.changed(other, true);
    expect(changes.isSame(k, before)).toBe(false);
    expect(changes.isReplaced(k, before, "s")).toBe(false);
  });

  test("has a key once, and has a limit", () => {
    const warn = spyOn(console, "warn").mockImplementation(() => undefined);
    const missed = new Missed(undefined, 4000);
    const miss = { isCopy: false, since: 0 };
    missed.add("s", k, miss);
    missed.add("s", k, { isCopy: true, since: 1 }, 7);
    // One that was made earlier and failed later.
    missed.add("s", k, miss);
    // The last way it was missed is the one that counts.
    expect(missed.take("s")).toEqual([
      { key: k, miss: { isCopy: true, since: 1 }, until: 7 },
    ]);
    missed.tidy("s");
    expect(missed.isEmpty).toBe(true);
    const long = (i: number) => {
      const key = new Uint8Array(1000);
      key[0] = i;
      return key;
    };
    for (let i = 0; i < 9; i++) missed.add("s", long(i), miss);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(missed.names()).toEqual(["s"]);
    let taken = 0;
    for (let n = 1; n > 0; taken += n) n = missed.take("s").length;
    expect(taken).toBe(3);
    // There is room again.
    missed.add("s", k, miss);
    const later = { key: k, miss: { isCopy: true, since: 1 }, until: 7 };
    missed.putBack("s", [later]);
    expect(missed.take("s")).toEqual([
      { key: k, miss, until: Number.POSITIVE_INFINITY },
    ]);
    missed.putBack("s", [later]);
    expect(missed.take("s")).toEqual([later]);
    warn.mockRestore();
  });

  test("forgets servers that are gone for want of room", () => {
    const warn = spyOn(console, "warn").mockImplementation(() => undefined);
    const missed = new Missed((name) => name !== "gone", 4000);
    const miss = { isCopy: false, since: 0 };
    const long = (i: number) => new Uint8Array(1000).fill(i);
    for (const [i, name] of ["here", "gone", "gone"].entries())
      missed.add(name, long(i), miss);
    missed.add("here", long(3), miss);
    expect(missed.names()).toEqual(["here"]);
    missed.add("here", long(4), miss);
    expect(missed.take("here").length).toBe(3);
    expect(warn).not.toHaveBeenCalled();
    warn.mockRestore();
  });
});

describe("with servers that fail at will", () => {
  /** A client of one fake server in each of `zones`, whose addresses are
   * `<zone>:1`; `null` for one that is not there. */
  async function fakes(
    zones: Record<string, Fake | null>,
    options: Partial<ClusterOptions> = {},
  ): Promise<Client> {
    return cluster({
      servers: Object.keys(zones).map((zone) => `${zone}:1`),
      open: async (host) => {
        const fake = zones[host];
        if (!fake) throw new Error("not there");
        return fake;
      },
      failover: { failures: 1, retryMs: RETRY },
      ...options,
    } as ClusterOptions);
  }

  test("a copy replaces nothing", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "b" });
    const real = a.request.bind(a);
    let go: () => void = () => undefined;
    let asked = false;
    a.request = async (frame, to) => {
      const reply = await real(frame, to);
      if (frame[0] === Op.Batch) {
        // Its answer is on the way while things change.
        await new Promise<void>((done) => {
          go = done;
          asked = true;
        });
      }
      return reply;
    };
    // What another writes there meanwhile, this client writes, and deletes.
    for (const [change, want] of [
      [() => b.store.set("k", encodeValue("new")), "new"],
      [() => c.set("k", "new"), "new"],
      [() => c.del("k"), null],
    ] as const) {
      a.store.set("k", encodeValue("old"));
      asked = false;
      const read = c.get("k");
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await until(() => asked);
      const changed = change();
      await Bun.sleep(1);
      go();
      expect(await read).toBe("old");
      await changed;
      await c.flush();
      const got = b.store.get("k");
      expect(got === undefined ? null : decodeValue(got)).toBe(want);
      await c.del("k");
    }
    c.close();
  });

  test("a value is found though the other zone cannot say more", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "b" });
    b.store.set("k", encodeValue("v"));
    b.ttls.set("k", 5);
    a.fail = new ClosedError();
    // Neither the read nor the time left fails with it.
    expect(await c.ttl("k")).toBe(5);
    expect(await c.get("none")).toBeNull();
    c.close();
  });

  test("a lease is the caller's unless its value is known to be gone", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "b", failover: null });
    a.store.set("k", encodeValue("v"));
    const real = b.request.bind(b);
    let isLost: boolean = true;
    b.request = async (frame, to) => {
      if (frame[0] === Op.LeaseGet)
        return { status: Status.Lease, body: new Uint8Array(8) };
      if (frame[0] === Op.Ttl && isLost) throw new ClosedError();
      return real(frame, to);
    };
    // It may be there still, and this the one that is to refresh it.
    expect((await c.get("k", { lease: HOUR })).kind).toBe("won");
    isLost = false;
    expect((await c.get("k", { lease: HOUR })).kind).toBe("hit");
    await c.flush();
    b.store.set("k", encodeValue("v"));
    expect((await c.get("k", { lease: HOUR })).kind).toBe("won");
    c.close();
  });

  test("a read fails once no zone answers", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "b" });
    const first = new ClosedError();
    b.fail = first;
    a.fail = new ClosedError();
    // The own zone's failure is the one that counts.
    const e = await c.get("k").catch((failed) => failed);
    expect(e).toBe(first);
    c.close();
  });

  test("large copies go in several requests", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "b" });
    const big = new Uint8Array(700_000);
    const keys = ["1", "2", "3", "4", "5"];
    for (const key of keys) a.store.set(key, encodeValue(big));
    const before = b.ops.length;
    await c.batch(keys.map((key) => op.get(key)));
    await c.flush();
    expect(b.store.size).toBe(5);
    // The read, two each, and the one that is left.
    expect(b.ops.slice(before)).toEqual([Op.Batch, Op.Batch, Op.Batch, Op.Add]);
    c.close();
  });

  test("the only server is told what it missed, batches and all", async () => {
    const a = new Fake("a1", "a");
    const c = await fakes({ a }, { failover: null });
    await c.batch([op.set("k", "old"), op.set("j", "old"), op.set("i", "old")]);
    a.fail = new ClosedError();
    await expect(
      c.batch([op.del("k"), op.set("j", "new"), op.get("i")]),
    ).rejects.toBeInstanceOf(ClosedError);
    a.fail = null;
    // A batch that comes before that is not undone.
    await c.batch([op.set("j", "newer")]);
    await until(() => !a.store.has("k"));
    expect(await c.batch([op.get("j"), op.get("i")])).toEqual(["newer", "old"]);
    c.close();
  });

  test("what a server missed is nothing to the one that takes its place", async () => {
    // Before it is asked whether it is back, and after.
    for (const when of [Op.Ping, Op.Batch]) {
      const a = new Fake("a1", "a");
      const b = new Fake("b1", "b");
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      const c = await fakes({ a, b }, { zone: "a", failover: null });
      b.fail = new ClosedError();
      await c.set("k", 1);
      await c.flush();
      const real = b.request.bind(b);
      b.request = (frame, to) => {
        if (frame[0] === when) b.who = { ...b.who, name: "b2" };
        return real(frame, to);
      };
      b.fail = null;
      // Told what it missed, it says that it is another.
      await until(() => c.live().includes("b2"));
      expect(c.live()).toEqual(["a1", "b2"]);
      await c.set("k", 2);
      await c.flush();
      expect(b.store.get("k")).toEqual(encodeValue(2));
      c.close();
    }
  });

  test("a copy that gets nowhere is no failure of the read", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "b" });
    a.store.set("k", encodeValue("v"));
    const real = b.request.bind(b);
    b.request = async (frame, to) => {
      if (frame[0] === Op.Add) throw new DecodeError("not an answer");
      return real(frame, to);
    };
    expect(await c.get("k")).toBe("v");
    await c.flush();
    expect(b.store.has("k")).toBe(false);
    c.close();
  });

  test("is asked with the next request if no timer runs", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "a" });
    b.fail = new ClosedError();
    // As where a process is frozen between two requests.
    const { setTimeout: real } = globalThis;
    const timers = spyOn(globalThis, "setTimeout").mockImplementation(((
      f: () => void,
      ms: number,
    ) => real(f, ms === 0 ? 0 : NEVER)) as typeof setTimeout);
    try {
      await c.set("k", 1);
      await c.flush();
      expect(c.live()).toEqual(["a1"]);
      b.fail = null;
      await Bun.sleep(RETRY + 20);
      expect(c.live()).toEqual(["a1"]);
      await c.get("k");
      await until(() => c.live().length === 2);
    } finally {
      timers.mockRestore();
    }
    c.close();
  });

  test("every zone is told at once", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const d = new Fake("d1", "d");
    const c = await fakes({ a, b, d }, { zone: "a" });
    b.fail = new ClosedError();
    await c.set("k", "v");
    await c.flush();
    expect(a.store.has("k") && d.store.has("k")).toBe(true);
    const real = b.request.bind(b);
    let answer: () => void = () => undefined;
    const held = new Promise<void>((resolve) => {
      answer = resolve;
    });
    b.request = async (frame, to) => {
      if (frame[0] === Op.Batch) await held;
      return real(frame, to);
    };
    b.fail = null;
    // The others do not wait for what it answers.
    await until(() => !a.store.has("k") && !d.store.has("k"));
    expect(c.live()).toEqual(["a1", "d1"]);
    answer();
    await until(() => c.live().length === 3);
    c.close();
  });

  test("there is a moment between two pings, however long one takes", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "a" });
    b.fail = new ClosedError();
    // Without it there is always one under way, and Node does not exit.
    const gaps: number[] = [];
    let ended = Number.NaN;
    b.ping = async () => {
      if (!Number.isNaN(ended)) gaps.push(performance.now() - ended);
      await Bun.sleep(2 * RETRY);
      ended = performance.now();
      throw new ClosedError();
    };
    await c.set("k", "v");
    await until(() => gaps.length === 2);
    expect(Math.min(...gaps)).toBeGreaterThan(RETRY / 2);
    c.close();
  });

  test("nothing is deleted before the server answers", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "a", failover: null });
    b.fail = new ClosedError();
    await c.set("k", "v");
    await c.flush();
    // It is asked every second.
    await Bun.sleep(1200);
    expect(a.store.has("k")).toBe(true);
    b.fail = null;
    await until(() => !a.store.has("k"));
    c.close();
  });

  test("what comes last is told again if it is lost", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "a" });
    await c.set("late", "old");
    await c.flush();
    b.fail = new ClosedError();
    await c.set("k", "v");
    await c.flush();
    const real = b.request.bind(b);
    let told = 0;
    b.request = async (frame, to) => {
      if (frame[0] !== Op.Batch) return real(frame, to);
      told++;
      // Missed while it is told the rest, and so it is the last.
      if (told === 1) await c.set("late", "new");
      // No reason not to use it.
      if (told === 2) throw new DecodeError("not an answer");
      return real(frame, to);
    };
    b.fail = null;
    await until(() => !b.store.has("late"));
    expect(told).toBe(3);
    expect(c.live()).toEqual(["a1", "b1"]);
    c.close();
  });

  test("one that is used before it was told is told again", async () => {
    const a = new Fake("a1", "a");
    const c = await fakes({ a }, { zone: "a" });
    await c.set("k", "old");
    a.fail = new ClosedError();
    await expect(c.set("k", "new")).rejects.toThrow(ClosedError);
    expect(c.live()).toEqual([]);
    const real = a.request.bind(a);
    let lose: (() => void) | null = null;
    a.request = (frame, to) =>
      frame[0] === Op.Batch && lose === null
        ? new Promise((_, reject) => {
            lose = () => reject(new ClosedError());
          })
        : real(frame, to);
    a.fail = null;
    await until(() => lose !== null);
    // The answer to something else.
    expect(await c.get("other")).toBeNull();
    expect(c.live()).toEqual(["a1"]);
    must(lose as (() => void) | null)();
    await until(() => !a.store.has("k"));
    c.close();
  });

  test("is not used before it was told what it missed", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "b" });
    await c.set("k", "old");
    await c.flush();
    b.fail = new ClosedError();
    await c.del("k").catch(() => undefined);
    const real = b.request.bind(b);
    let refused = 0;
    b.request = async (frame, to) => {
      if (frame[0] === Op.Batch && refused++ < 2) throw new ClosedError();
      return real(frame, to);
    };
    b.fail = null;
    // It answers pings by now.
    await until(() => refused > 0);
    expect(c.live()).toEqual(["a1"]);
    expect(await c.get("k")).toBeNull();
    await until(() => c.live().length === 2);
    expect(refused).toBe(3);
    expect(b.store.has("k")).toBe(false);
    c.close();
  });

  test("one that is up is told again until it confirms", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "a", failover: null });
    await c.set("k", "old");
    await c.flush();
    const real = b.request.bind(b);
    let isLost: boolean = true;
    let told = 0;
    b.request = async (frame, to) => {
      if (frame[0] === Op.Batch) told++;
      // It answers a ping all the same.
      if (isLost && frame[0] !== Op.Ping) throw new ClosedError();
      return real(frame, to);
    };
    await expect(c.del("k")).rejects.toBeInstanceOf(ClosedError);
    await c.flush();
    expect(told).toBe(1);
    // Missed once more while it is being told.
    await expect(c.del("k")).rejects.toBeInstanceOf(ClosedError);
    expect(b.store.has("k")).toBe(true);
    isLost = false;
    await until(() => !b.store.has("k"));
    // One that answers something else has confirmed nothing.
    b.request = async (frame, to) => {
      const reply = await real(frame, to);
      return frame[0] === Op.Set
        ? Promise.reject(new DecodeError("not an answer"))
        : reply;
    };
    await c.set("k", "new");
    await c.flush();
    expect(b.store.has("k")).toBe(false);
    c.close();
  });

  test("what was set anew since is left alone", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "a" });
    b.fail = new ClosedError();
    await c.set("k", "missed");
    await c.set("j", "missed");
    await c.flush();
    b.store.set("j", encodeValue("older"));
    // Back, by a request that finds out before any ping does.
    b.fail = null;
    await c.ping();
    await c.set("k", "new");
    await c.flush();
    expect(b.store.get("k")).toEqual(encodeValue("new"));
    expect(b.store.has("j")).toBe(false);
    c.close();
  });

  test("a server that never said its zone has confirmed nothing", async () => {
    const a = new Fake("a1", "a");
    const failover = { failures: 1, retryMs: NEVER };
    const c = await fakes({ a, b: null }, { confirm: "all", failover });
    const e = await c.set("k", 1).catch((failed) => failed);
    expect(e).toBeInstanceOf(UnconfirmedError);
    expect((e as UnconfirmedError).zones).toEqual(["b:1"]);
    expect(a.store.has("k")).toBe(true);
    c.close();
    for (const confirm of [0, 1.5, Number.NaN]) {
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await expect(fakes({ a }, { confirm })).rejects.toThrow(CONFIRM);
    }
  });

  /** What `fake` has under `key`. */
  function has(fake: Fake, key: string): unknown {
    const got = fake.store.get(key);
    return got === undefined ? null : decodeValue(got);
  }

  /** Have each `op` that `fake` is asked for wait until the caller lets it go
   * on: `asked` is how many do, or did. */
  function hold(fake: Fake, ...ops: Op[]): { asked: number; go(): void } {
    const real = fake.request.bind(fake);
    let go: () => void = () => undefined;
    const isFree = new Promise<void>((resolve) => {
      go = resolve;
    });
    const held = { asked: 0, go };
    fake.request = async (frame, to) => {
      if (ops.includes(frame[0] as Op)) {
        held.asked++;
        await isFree;
      }
      return real(frame, to);
    };
    return held;
  }

  /** A key of the first of `names`, which are of one zone, that goes to the next
   * of them while those before it are down. */
  async function keyOver(...names: string[]): Promise<string> {
    const without = names.map((_, i) => names.slice(i));
    const all = await Promise.all(
      without.map((left) =>
        fakes(Object.fromEntries(left.map((n) => [n, new Fake(n, "a")]))),
      ),
    );
    const keys = Array.from({ length: 10_000 }, (_, i) => `key:${i}`);
    const key = keys.find((k) =>
      all.every((c, i) => c.nodeFor(k) === names[i]),
    );
    for (const c of all) c.close();
    return must(key);
  }

  test("what a stand-in decides does not undo what a server missed", async () => {
    const a1 = new Fake("a1", "a");
    const a2 = new Fake("a2", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a1, a2, b }, { zone: "a" });
    const k = keyOn(c, "a1");
    await c.set(k, "old");
    await c.flush();
    a1.fail = new ClosedError();
    await c.set(k, "new").catch(() => undefined);
    await c.set(k, "new");
    expect(await c.getdel(k)).toBe("new");
    a1.fail = null;
    await until(() => c.live().length === 3);
    await c.flush();
    expect(has(a1, k)).toBeNull();
    c.close();
  });

  test("a lease does not undo what a server missed", async () => {
    const a1 = new Fake("a1", "a");
    const a2 = new Fake("a2", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a1, a2, b }, { zone: "a" });
    const k = keyOn(c, "a1");
    let isRefused: boolean = true;
    for (const fake of [a1, a2]) {
      const real = fake.request.bind(fake);
      fake.request = async (frame, to) => {
        if (frame[0] === Op.LeaseGet)
          return { status: Status.Lease, body: new Uint8Array(8) };
        if (frame[0] === Op.LeaseSet && isRefused)
          return { status: Status.NotFound, body: new Uint8Array(0) };
        return real(frame, to);
      };
    }
    const lease = async () => {
      const got = await c.get(k, { lease: HOUR });
      return got.kind === "won" ? got.token : expect.unreachable();
    };
    // One that is refused changes nothing anywhere.
    await c.set(k, "old");
    await c.flush();
    b.fail = new ClosedError();
    await expect(c.del(k)).rejects.toBeInstanceOf(ClosedError);
    expect(await c.set(k, "leased", { lease: await lease() })).toBe(false);
    b.fail = null;
    await until(() => c.live().length === 3);
    await c.flush();
    expect(has(b, k)).toBeNull();
    // One that a stand-in takes was missed by the key's own server.
    isRefused = false;
    a1.store.set(k, encodeValue("old"));
    const token = await lease();
    a1.fail = new ClosedError();
    await c.get(k);
    expect(await c.set(k, "leased", { lease: token })).toBe(true);
    await c.flush();
    a1.fail = null;
    await until(() => c.live().length === 3);
    await c.flush();
    expect(has(a1, k)).toBeNull();
    c.close();
  });

  test("a delete reaches each of two servers that missed it", async () => {
    const k = await keyOver("a1", "a2", "a3");
    for (const isFirst of [true, false]) {
      const a1 = new Fake("a1", "a");
      const a2 = new Fake("a2", "a");
      const a3 = new Fake("a3", "a");
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      const c = await fakes({ a1, a2, a3 }, { zone: "a" });
      const down = isFirst ? [a1, a2] : [a2, a1];
      for (const fake of down) {
        fake.store.set(k, encodeValue("old"));
        fake.fail = new ClosedError();
      }
      await c.get(k).catch(() => undefined);
      await c.get(k).catch(() => undefined);
      await c.del(k);
      for (const [i, fake] of down.entries()) {
        fake.fail = null;
        // biome-ignore lint/performance/noAwaitInLoops: one after another
        await until(() => c.live().length === 2 + i);
        await c.flush();
      }
      expect([a1, a2, a3].map((fake) => has(fake, k))).toEqual([
        null,
        null,
        null,
      ]);
      c.close();
    }
  });

  test("a server is told all it has missed before it is used", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "b" });
    // More than go with one request.
    const keys = Array.from({ length: 9000 }, (_, i) => `${i}`);
    for (const key of keys) b.store.set(key, encodeValue("old"));
    b.fail = new ClosedError();
    await c.get("k");
    await c.set("k", "v");
    const held = hold(b, Op.Batch);
    b.fail = null;
    // Being told of that one it misses more.
    await until(() => held.asked > 0);
    await c.batch(keys.map((key) => op.del(key)));
    expect(c.live()).toEqual(["a1"]);
    held.go();
    // biome-ignore lint/performance/noAwaitInLoops: right when it is used
    while (c.live().length < 2) await Promise.resolve();
    const got = await c.batch(keys.map((key) => op.get(key)));
    expect(got.filter((value) => value !== null)).toEqual([]);
    c.close();
  });

  test("a server that is asked while it is down is told first", async () => {
    const failover = { failures: 1, retryMs: NEVER };
    // Over one connection, and with a request each.
    for (const ordered of [true, false]) {
      const a = Object.assign(new Fake("a1", "a"), { ordered });
      const b = Object.assign(new Fake("b1", "b"), { ordered });
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      const c = await fakes({ a, b }, { zone: "a", failover });
      const real = a.request.bind(a);
      // With a request each, one may overtake another.
      if (!ordered)
        a.request = async (frame, to) => {
          if (a.fail === null && frame[0] === Op.Batch) await Bun.sleep(5);
          return real(frame, to);
        };
      const keys = ["get", "batch", "set", "add", "getdel", "late"];
      const miss = async () => {
        for (const key of keys) a.store.set(key, encodeValue("old"));
        a.fail = new ClosedError();
        b.fail = null;
        // By its answer, or with the first read.
        await c.ping().catch(() => undefined);
        await c.get("k");
        await c.batch(keys.map((key) => op.del(key)));
        b.fail = new ClosedError();
        await c.get("k").catch(() => undefined);
        expect(c.live()).toEqual([]);
      };
      // Each with what it writes.
      const all: [ask: () => Promise<unknown>, written: string[]][] = [
        [async () => expect(await c.get("get")).toBeNull(), []],
        [
          async () => {
            const items = [op.get("batch"), op.set("set", "new")];
            expect(await c.batch(items)).toEqual([null, undefined]);
          },
          ["set"],
        ],
        [() => c.set("set", "new"), ["set"]],
        [async () => expect(await c.add("add", "new")).toBe(true), ["add"]],
        [async () => expect(await c.getdel("getdel")).toBeNull(), []],
      ];
      for (const [ask, written] of all) {
        // biome-ignore lint/performance/noAwaitInLoops: one after another
        await miss();
        // It is not back yet.
        await expect(ask()).rejects.toBeInstanceOf(ClosedError);
        a.fail = null;
        await ask();
        expect(c.live()).toEqual(["a1"]);
        await c.flush();
        // That was the end of the old ones, and of nothing else.
        const left = keys.filter((key) => has(a, key) !== null);
        expect(left).toEqual(written);
        expect(written.every((key) => has(a, key) === "new")).toBe(true);
      }
      // Another server has nothing to do with that.
      await miss();
      a.who = { ...a.who, name: "a2" };
      a.fail = null;
      expect(await c.get("late")).toBe("old");
      c.close();
    }
  });

  test("a server that is told first is not the only one", async () => {
    const k = await keyOver("a1", "a2");
    const a1 = new Fake("a1", "a");
    const a2 = new Fake("a2", "a");
    const failover = { failures: 1, retryMs: NEVER };
    const c = await fakes({ a1, a2 }, { zone: "a", failover });
    a1.fail = new ClosedError();
    await c.get(k).catch(() => undefined);
    // At the other, which stands in.
    await c.set(k, "old");
    a2.fail = new ClosedError();
    await c.get(k).catch(() => undefined);
    expect(c.live()).toEqual([]);
    a1.fail = null;
    await c.set(k, "new");
    a2.fail = null;
    await c.ping();
    await c.flush();
    expect(has(a1, k)).toBe("new");
    expect(has(a2, k)).toBeNull();
    c.close();
  });

  test("a lease that was taken does not undo what was asked meanwhile", async () => {
    const k = await keyOver("a1", "a2");
    const a1 = new Fake("a1", "a");
    const a2 = Object.assign(new Fake("a2", "a"), { ordered: true });
    const failover = { failures: 2, retryMs: NEVER };
    const c = await fakes({ a1, a2 }, { zone: "a", failover });
    a1.fail = new ClosedError();
    await c.get(k).catch(() => undefined);
    await c.get(k).catch(() => undefined);
    await c.del(k);
    const real = a2.request.bind(a2);
    const isStored = Promise.withResolvers<void>();
    const isLost = Promise.withResolvers<void>();
    let dels = 0;
    a2.request = async (frame, to) => {
      if (frame[0] === Op.Del && dels++ === 0) {
        // As it stood in it is to delete the key, and that is lost.
        await isLost.promise;
        throw new ClosedError();
      }
      const reply = await real(frame, to);
      if (frame[0] === Op.LeaseSet) await isStored.promise;
      return reply;
    };
    const set = c.set(k, "leased", { lease: 1n });
    a1.fail = null;
    await c.ping();
    await until(() => dels > 0);
    isStored.resolve();
    await set;
    isLost.resolve();
    await c.flush();
    expect(has(a2, k)).toBeNull();
    c.close();
  });

  test("a lease whose own server is back by the answer is not left behind", async () => {
    const k = await keyOver("a1", "a2");
    const a1 = new Fake("a1", "a");
    const a2 = new Fake("a2", "a");
    const failover = { failures: 1, retryMs: NEVER };
    const c = await fakes({ a1, a2 }, { zone: "a", failover });
    a1.fail = new ClosedError();
    await c.get(k).catch(() => undefined);
    const held = hold(a2, Op.LeaseSet);
    const set = c.set(k, "leased", { lease: 1n });
    a1.fail = null;
    await c.ping();
    held.go();
    expect(await set).toBe(true);
    await c.flush();
    expect(has(a2, k)).toBeNull();
    c.close();
  });

  test("what is set meanwhile does not undo a delete that is lost", async () => {
    const k = await keyOver("a1", "a2");
    // One that was missed, or of what a server had that stood in.
    for (const isMissed of [true, false]) {
      const a1 = new Fake("a1", "a");
      const a2 = Object.assign(new Fake("a2", "a"), { ordered: true });
      const failover = { failures: 1, retryMs: NEVER };
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      const c = await fakes({ a1, a2 }, { zone: "a", failover });
      a1.fail = new ClosedError();
      await c.get(k).catch(() => undefined);
      await c.set(k, "old");
      if (isMissed) {
        a2.fail = new ClosedError();
        await c.del(k).catch(() => undefined);
        a2.fail = null;
      }
      const real = a2.request.bind(a2);
      const isLost = Promise.withResolvers<void>();
      let dels = 0;
      a2.request = async (frame, to) => {
        if (![Op.Del, Op.Batch].includes(frame[0] as Op) || dels++ > 0)
          return real(frame, to);
        await isLost.promise;
        throw new ClosedError();
      };
      a1.fail = null;
      await c.ping();
      await until(() => dels > 0);
      await c.set(k, "new");
      isLost.resolve();
      await c.flush();
      await c.ping();
      await c.flush();
      expect(has(a1, k)).toBe("new");
      expect(has(a2, k)).toBeNull();
      c.close();
    }
  });

  test("an add that finds something deletes only what was missed", async () => {
    // The delete ahead of it got there, or not.
    for (const isLost of [false, true]) {
      const a = Object.assign(new Fake("a1", "a"), { ordered: true });
      const failover = { failures: 1, retryMs: NEVER };
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      const c = await fakes({ a }, { failover });
      a.store.set("k", encodeValue("old"));
      a.fail = new ClosedError();
      await c.del("k").catch(() => undefined);
      a.fail = null;
      const real = a.request.bind(a);
      let isFirst = true;
      a.request = async (frame, to) => {
        const isDel = frame[0] === Op.Batch && isFirst;
        if (isDel) isFirst = false;
        if (isDel && isLost) throw new ClosedError();
        const reply = real(frame, to);
        // Right after it comes another client.
        if (isDel) a.store.set("k", encodeValue("other"));
        return reply;
      };
      expect(await c.add("k", "new")).toBe(false);
      await c.flush();
      expect(has(a, "k")).toBe(isLost ? null : "other");
      c.close();
    }
  });

  test("a server that joins again is told before it is used", async () => {
    const zones = { a: new Fake("a1", "a"), b: new Fake("b1", "b") };
    let found = ["a:1", "b:1"];
    const c = await cluster({
      discover: {
        lookup: async () => found,
        refreshMs: 20,
        removeAfter: 1,
        onError: () => undefined,
      },
      open: async (host: string) => zones[host as "a" | "b"],
      zone: "b",
      failover: { failures: 1, retryMs: NEVER },
    } as unknown as ClusterOptions);
    const { b } = zones;
    await c.set("k", "old");
    await c.flush();
    b.fail = new ClosedError();
    await c.get("k");
    await c.del("k");
    found = ["a:1"];
    await until(() => !c.zones().includes("b"));
    b.fail = null;
    b.isOpen = true;
    // No ping but the one it joins with is answered soon.
    let pings = 0;
    b.ping = () => (pings++ === 0 ? Promise.resolve() : Bun.sleep(500));
    found = ["a:1", "b:1"];
    await until(() => c.live().length === 2);
    expect(await c.get("k")).toBeNull();
    c.close();
  });

  test("what fails on the way to where a server was it is told where it is", async () => {
    const zones = { old: new Fake("a1", "a"), new: new Fake("a1", "a") };
    let found = ["old:1"];
    const c = await cluster({
      discover: {
        lookup: async () => found,
        refreshMs: 20,
        removeAfter: 1,
        onError: () => undefined,
      },
      open: async (host: string) => zones[host as "old" | "new"],
      failover: { failures: 1, retryMs: NEVER },
    } as unknown as ClusterOptions);
    const held = hold(zones.old, Op.Set);
    const set = c.set("k", "new");
    await until(() => held.asked > 0);
    zones.new.store.set("k", encodeValue("old"));
    found = ["new:1"];
    await until(() => zones.new.seen > 0);
    // It is used, as the other was.
    while (!zones.new.ops.includes(Op.Get))
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await c.get("other");
    zones.old.fail = new ClosedError();
    held.go();
    await expect(set).rejects.toThrow(ClosedError);
    await until(() => !zones.new.store.has("k"));
    c.close();
  });

  test("what a server missed that is gone makes room", async () => {
    const zones = { a: new Fake("a1", "a"), b: new Fake("b1", "b") };
    let found = ["a:1", "b:1"];
    const c = await cluster({
      discover: {
        lookup: async () => found,
        refreshMs: 20,
        removeAfter: 1,
        onError: () => undefined,
      },
      open: async (host: string) => zones[host as "a" | "b"],
      zone: "b",
      failover: { failures: 1, retryMs: NEVER },
    } as unknown as ClusterOptions);
    const warn = spyOn(console, "warn").mockImplementation(() => undefined);
    zones.b.fail = new ClosedError();
    await c.get("k");
    const large = Array.from({ length: 33 }, (_, i) => `${i}`.padEnd(1 << 20));
    await Promise.all(large.map((key) => c.del(key)));
    expect(warn).toHaveBeenCalledTimes(1);
    found = ["a:1"];
    await until(() => !c.zones().includes("b"));
    zones.b = new Fake("b2", "b");
    found = ["a:1", "b:1"];
    await until(() => c.live().length === 2);
    await c.set("k", "old");
    await c.flush();
    zones.b.fail = new ClosedError();
    await c.get("k");
    await c.del("k");
    zones.b.fail = null;
    await c.ping();
    expect(await c.get("k")).toBeNull();
    warn.mockRestore();
    c.close();
  }, 30_000);

  test("another server at the address is no reason to delete anything", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "a" });
    b.fail = new ClosedError();
    await c.set("k", "v");
    await c.flush();
    b.who = { ...b.who, name: "b2" };
    b.fail = null;
    await until(() => c.live().includes("b2"));
    await c.flush();
    expect(has(a, "k")).toBe("v");
    c.close();
  });

  test("a delete finds what only the home zone has, whoever confirms", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const d = new Fake("d1", "d");
    const c = await fakes({ a, b, d }, { zone: "b", confirm: 1 });
    a.store.set("k", encodeValue("v"));
    const held = hold(a, Op.Del);
    const deleted = c.del("k");
    await until(() => held.asked > 0 && d.ops.includes(Op.Del));
    await Bun.sleep(1);
    held.go();
    expect(await deleted).toBe(true);
    c.close();
  });

  test("flush waits until a server that is back was told", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "a" });
    b.fail = new ClosedError();
    await c.set("k", "v");
    await c.flush();
    const held = hold(b, Op.Del, Op.Batch);
    b.fail = null;
    await until(() => held.asked > 0);
    let isOver = false;
    const flushed = c.flush().then(() => {
      isOver = true;
    });
    await Bun.sleep(20);
    expect(isOver).toBe(false);
    held.go();
    await flushed;
    c.close();
  });

  test("a copy does not outlive the original", async () => {
    const a = new Fake("a1", "a");
    const b = new Fake("b1", "b");
    const c = await fakes({ a, b }, { zone: "b" });
    for (const key of ["one", "batch", "over"]) {
      a.store.set(key, encodeValue("v"));
      a.ttls.set(key, key === "over" ? 5 : 10_000);
    }
    const real = a.request.bind(a);
    a.request = async (frame, to) => {
      const reply = await real(frame, to);
      await Bun.sleep(50);
      return reply;
    };
    expect(await c.get("one")).toBe("v");
    expect(await c.batch([op.get("batch"), op.get("none")])).toEqual([
      "v",
      null,
    ]);
    expect(await c.get("over")).toBe("v");
    await c.flush();
    // The time its answer took is over.
    expect(must(b.ttls.get("one"))).toBeLessThan(9_960);
    expect(must(b.ttls.get("batch"))).toBeLessThan(9_960);
    expect(b.ttls.get("over")).toBe(1);
    c.close();
  });

  test("what a stand-in is about to take goes with the rest", async () => {
    // With one zone and with two, on its own and in a batch.
    for (const isAlone of [true, false])
      for (const isBatch of [true, false]) {
        const a1 = new Fake("a1", "a");
        const a2 = new Fake("a2", "a");
        const b = new Fake("b1", "b");
        const zones = isAlone ? { a1, a2 } : { a1, a2, b };
        // biome-ignore lint/performance/noAwaitInLoops: one after another
        const c = await fakes(zones, { zone: "a" });
        const k = keyOn(c, "a1");
        a1.fail = new ClosedError();
        await c.set(k, "first").catch(() => undefined);
        await c.set(k, "second");
        await c.flush();
        const held = hold(a2, Op.Set, Op.Batch);
        const last = isBatch
          ? c.batch([op.set(k, "last"), op.get(k)])
          : c.set(k, "last");
        await until(() => held.asked > 0);
        a1.fail = null;
        const before = a1.ops.length;
        await until(() => a1.ops.length > before);
        // It is told what it missed now, or waits for its turn to be.
        await Bun.sleep(5);
        held.go();
        await last;
        await c.flush();
        // The key is read from its own server from now on, and what is left at the
        // other would be old once that takes over again.
        expect(has(a2, k)).toBeNull();
        c.close();
      }
  });

  test("a write that waited until its server was gone is one it missed", async () => {
    for (const isLast of [true, false]) {
      const a1 = new Fake("a1", "a");
      const a2 = new Fake("a2", "a");
      const b = new Fake("b1", "b");
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      const c = await fakes({ a1, a2, b }, { zone: "a" });
      const k = keyOn(c, "a1");
      const first = hold(a1, Op.Set);
      const second = hold(a2, Op.Set);
      const lost = c.set(k, "first").catch(() => undefined);
      const waits = c.set(k, "second");
      await until(() => first.asked > 0);
      a1.store.set(k, encodeValue("old"));
      a1.fail = new ClosedError();
      first.go();
      await lost;
      await until(() => second.asked > 0);
      a1.fail = null;
      await until(() => c.live().includes("a1"));
      const third = isLast ? null : c.set(k, "third");
      second.go();
      await Promise.all([waits, third]);
      await c.flush();
      expect(has(a1, k)).toBe(isLast ? null : "third");
      expect(has(a2, k)).toBeNull();
      c.close();
    }
  });

  test("a stand-in that is down when it is over is told later", async () => {
    const a1 = new Fake("a1", "a");
    const a2 = new Fake("a2", "a");
    const c = await fakes({ a1, a2 }, { zone: "a" });
    const k = keyOn(c, "a1");
    a1.fail = new ClosedError();
    await c.set(k, "v").catch(() => undefined);
    await c.set(k, "v");
    a2.fail = new ClosedError();
    await c.get(k).catch(() => undefined);
    a1.fail = null;
    await until(() => c.live().includes("a1"));
    expect(has(a2, k)).toBe("v");
    a2.fail = null;
    await until(() => c.live().length === 2);
    await c.flush();
    expect(has(a2, k)).toBeNull();
    c.close();
  });

  test("a stand-in that is down too misses what comes next", async () => {
    const a1 = new Fake("a1", "a");
    const a2 = new Fake("a2", "a");
    const b1 = new Fake("b1", "b");
    const c = await fakes({ a1, a2, b1 }, { zone: "a" });
    const [k, j] = [keyOn(c, "a1"), keyOn(c, "a2")];
    a1.fail = new ClosedError();
    await c.get(k);
    await c.set(k, "old");
    await c.flush();
    expect([has(a2, k), has(b1, k)]).toEqual(["old", "old"]);
    a2.fail = new ClosedError();
    await c.get(j);
    expect(c.live()).toEqual(["b1"]);
    expect(await c.del(k)).toBe(true);
    a2.fail = null;
    await until(() => c.live().includes("a2"));
    expect(await c.get(k)).toBeNull();
    c.close();
  });

  test("what a server was given since is not deleted with what another missed", async () => {
    const a1 = new Fake("a1", "a");
    const a2 = new Fake("a2", "a");
    const a3 = new Fake("a3", "a");
    const k = await keyOver("a1", "a2", "a3");
    const c = await fakes({ a1, a2, a3 }, { zone: "a" });
    a1.fail = new ClosedError();
    a2.fail = new ClosedError();
    for (let i = 0; i < 2; i++)
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await c.set(k, "v").catch(() => undefined);
    await c.set(k, "v");
    expect(has(a3, k)).toBe("v");
    a1.fail = null;
    await until(() => c.live().includes("a1"));
    await c.set(k, "new");
    a2.fail = null;
    await until(() => c.live().length === 3);
    await c.flush();
    expect(has(a1, k)).toBe("new");
    c.close();
  });

  test("a stand-in for two is told, whichever of them is back first", async () => {
    const a1 = new Fake("a1", "a");
    const a2 = new Fake("a2", "a");
    const a3 = new Fake("a3", "a");
    const k = await keyOver("a1", "a2", "a3");
    const failover = { failures: 2, retryMs: RETRY };
    const c = await fakes({ a1, a2, a3 }, { zone: "a", failover });
    const j = keyOn(c, "a2");
    // One answer of the second is on its way while it is dropped.
    const held = hold(a2, Op.Get);
    const slow = c.get(j);
    await until(() => held.asked > 0);
    const real = a2.request.bind(a2);
    let isLost: boolean = true;
    a2.request = (frame, to) =>
      isLost && frame[0] !== Op.Get
        ? Promise.reject(new ClosedError())
        : real(frame, to);
    await c.set(j, "v").catch(() => undefined);
    await until(() => !c.live().includes("a2"));
    a1.fail = new ClosedError();
    for (let i = 0; i < 2; i++)
      // biome-ignore lint/performance/noAwaitInLoops: one after another
      await c.set(k, "v").catch(() => undefined);
    await c.set(k, "v");
    expect(has(a3, k)).toBe("v");
    held.go();
    await slow;
    // It is up again, and was not told yet, when the first is back.
    expect(c.live()).toEqual(["a2", "a3"]);
    a1.fail = null;
    await until(() => c.live().length === 3);
    isLost = false;
    await until(() => !a3.store.has(k));
    c.close();
  });
});
