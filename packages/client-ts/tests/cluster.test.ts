/**
 * A cluster over fake servers (every routing and failure path, deterministic)
 * and over real ones (the same thing end to end, with a server killed under
 * the client).
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import {
  type BatchOp,
  type Bucket,
  type Client,
  ClosedError,
  type ClusterOptions,
  cluster,
  DEFAULT_FAILOVER,
  DecodeError,
  type Opening,
  op,
  Status,
  StatusError,
  type Transport,
} from "../src/index";
import { http } from "../src/transport/http";
import { tcp } from "../src/transport/tcp";
import { HEADER_LEN } from "../src/wire";
import { Fake } from "./fake";
import { keyOn, must, until } from "./must";
import { over } from "./over";
import {
  CA_PEM,
  freePort,
  SERVER_PEM,
  startServer,
  type TestServer,
} from "./server";

const REPLIES = /replies/;
const AT_LEAST_ONE = /at least one/;
const DUPLICATE = /duplicate/;
const REFUSED = /refused/;
const AT_LEAST_ONE_FAILURE = /failover.failures/;
const NOT_NEGATIVE = /failover.retryMs/;
const HOME_AFTER = /failover.homeAfterMs/;
const MIN_UP = /failover.minUp/;
const UNAUTHORIZED = /Unauthorized/;

/** A server of a test cluster: its `host:port` (its name too), and how to open it. */
interface Node {
  name: string;
  open(): Transport | Promise<Transport>;
}

/** The cluster options for `nodes`: their addresses, and an `open` that finds
 * the node a `host` and `port` belong to. */
function opts(
  nodes: Node[],
): Pick<ClusterOptions, "open"> & { servers: string[] } {
  return {
    servers: nodes.map((n) => n.name),
    open: (host, port) => {
      const name = host.includes(":") ? `[${host}]:${port}` : `${host}:${port}`;
      return must(nodes.find((n) => n.name === name)).open();
    },
  };
}

/** `n` fake servers under the names a cluster knows them by. */
function fakes(n: number): { fakes: Fake[]; nodes: Node[] } {
  const made = Array.from(
    { length: n },
    (_, i) => new Fake(`10.0.0.${i}:4433`),
  );
  return {
    fakes: made,
    nodes: made.map((f, i) => ({ name: `10.0.0.${i}:4433`, open: () => f })),
  };
}

/** A cluster over three fake servers. */
async function open(options: Partial<ClusterOptions> = {}) {
  const { fakes: servers, nodes } = fakes(3);
  const c = await cluster({ ...opts(nodes), ...options } as ClusterOptions);
  return { servers, nodes, c };
}

/** Each of `keys` is on the server the ring names, and only there. */
function onlyOnOwners(
  c: Client,
  servers: Fake[],
  nodes: Node[],
  keys: string[],
): void {
  for (const key of keys) {
    const holders = nodes.filter((_, i) => must(servers[i]).store.has(key));
    expect(holders.map((n) => n.name)).toEqual([c.nodeFor(key)]);
  }
}

/** A cluster that drops a server after one failure. */
const quick = { failures: 1, retryMs: 50 };

/** Opening a cluster pings every server; forget those, so a test that counts
 * requests counts only the ones it sent itself. */
function counted(servers: Fake[]): void {
  for (const s of servers) s.seen = 0;
}

describe("routing", () => {
  test("every key goes to the server the ring names, and only there", async () => {
    const { servers, nodes, c } = await open();
    const keys = Array.from({ length: 200 }, (_, i) => `user:${i}`);
    await Promise.all(keys.map((k, i) => c.set(k, i)));
    onlyOnOwners(c, servers, nodes, keys);
    expect(await c.get<number>("user:7")).toBe(7);
    expect(servers.every((s) => s.store.size > 0)).toBe(true);
    expect(c.live()).toEqual(nodes.map((n) => n.name));
    expect(c.isOpen).toBe(true);
  });

  test("one server takes everything, ring or no ring", async () => {
    const { fakes: servers, nodes } = fakes(1);
    const c = await cluster({ ...opts(nodes) });
    await c.set("a", 1);
    await c.set("b", 2);
    expect(c.nodeFor("anything")).toBe("10.0.0.0:4433");
    expect(must(servers[0]).store.size).toBe(2);
    expect(await c.del("a")).toBe(true);
    expect(await c.del("a")).toBe(false);
    await c.ping();
  });

  test("keys are bytes, not only strings", async () => {
    const { nodes } = fakes(3);
    const c = await cluster({ ...opts(nodes) });
    const key = new TextEncoder().encode("user:7");
    await c.set(key, 7);
    expect(await c.get<number>(key)).toBe(7);
    expect(c.nodeFor(key)).toBe(c.nodeFor("user:7"));
  });

  test("lease requests go to the key's owner", async () => {
    const { servers, nodes, c } = await open();
    for (let i = 0; i < 30; i++) {
      const key = `lease:${i}`;
      counted(servers);
      // biome-ignore lint/performance/noAwaitInLoops: one key at a time, to see where each goes
      await c.get(key, { lease: 1000 });
      await c.set(key, i, { ttl: 1000, early: 10, lease: 1n });
      const owner = nodes.findIndex((n) => n.name === c.nodeFor(key));
      expect(servers.map((s) => s.seen)).toEqual(
        servers.map((_, j) => (j === owner ? 2 : 0)),
      );
    }
  });

  test("an add goes to its key's server, alone and in a batch", async () => {
    const { servers, nodes, c } = await open();
    const keys = Array.from({ length: 30 }, (_, i) => `add:${i}`);
    expect(
      await c.batch(keys.map((k, i) => op.add(k, i, { ttl: 60_000 }))),
    ).toEqual(keys.map(() => true));
    expect(await c.add("single", 1)).toBe(true);
    expect(await c.add("single", 2)).toBe(false);
    onlyOnOwners(c, servers, nodes, [...keys, "single"]);
    expect(await c.get<number>("add:3")).toBe(3);
  });

  test("a take goes to its route's server, or its only key's", async () => {
    const { servers, nodes, c } = await open();
    const asked: { name: string; frame: Uint8Array }[] = [];
    for (const [i, s] of servers.entries()) {
      s.request = (frame) => {
        asked.push({ name: must(nodes[i]).name, frame });
        const n = must(frame[HEADER_LEN]);
        return Promise.resolve({
          status: Status.Ok,
          body: new Uint8Array(12 + 4 * n),
        });
      };
    }
    for (let i = 0; i < 20; i++) {
      const [user, ip] = [`user:${i}`, `ip:${i}`].map((key) => ({
        key,
        capacity: 1,
        refillEveryMs: 1,
      })) as [Bucket, Bucket];
      // Refused unsent wherever the keys are, so that it is not some users'.
      // biome-ignore lint/performance/noAwaitInLoops: one call at a time, to see where each goes
      await expect(c.takeTokens([user, ip])).rejects.toThrow("needs a route");
      expect(asked).toEqual([]);
      await c.takeTokens([user]);
      expect(must(asked.pop()).name).toBe(c.nodeFor(user.key));
      const route = `limit:${i}`;
      await c.takeTokens([user, ip], { route });
      expect(must(asked.pop()).name).toBe(c.nodeFor(route));
    }
    c.close();
    await expect(
      c.takeTokens([{ key: "k", capacity: 1, refillEveryMs: 1 }]),
    ).rejects.toThrow(ClosedError);
  });

  test("expire, persist and ttl go to their key's server, alone and in a batch", async () => {
    const { servers, nodes, c } = await open();
    const keys = Array.from({ length: 30 }, (_, i) => `ttl:${i}`);
    await c.batch(keys.map((k) => op.set(k, 1)));
    expect(await c.batch(keys.map((k) => op.expire(k, 60_000)))).toEqual(
      keys.map(() => true),
    );
    expect(await c.batch(keys.map((k) => op.ttl(k)))).toEqual(
      keys.map(() => 60_000),
    );
    const owners = keys.map((key) =>
      must(servers[nodes.findIndex((n) => n.name === c.nodeFor(key))]),
    );
    const ttls = () => keys.map((k, i) => must(owners[i]).ttls.get(k));
    expect(ttls()).toEqual(keys.map(() => 60_000));
    expect(await Promise.all(keys.map((k) => c.persist(k)))).toEqual(
      keys.map(() => true),
    );
    expect(ttls()).toEqual(keys.map(() => 0));
    expect(await Promise.all(keys.map((k) => c.ttl(k)))).toEqual(
      keys.map(() => Number.POSITIVE_INFINITY),
    );
    expect(await Promise.all(keys.map((k) => c.expire(k, 5)))).toEqual(
      keys.map(() => true),
    );
    expect(ttls()).toEqual(keys.map(() => 5));
    expect(await c.expire("missing", 5)).toBe(false);
    expect(await c.ttl("missing")).toBeNull();
  });

  test("incr and decr go to their key's server, alone and in a batch", async () => {
    const { servers, nodes, c } = await open();
    const keys = Array.from({ length: 30 }, (_, i) => `n:${i}`);
    expect(await c.batch(keys.map((k) => op.incr(k, 5)))).toEqual(
      keys.map(() => 5),
    );
    expect(await Promise.all(keys.map((k) => c.decr(k)))).toEqual(
      keys.map(() => 4),
    );
    for (const key of keys) {
      const i = nodes.findIndex((n) => n.name === c.nodeFor(key));
      expect(must(servers[i]).counters.get(key)).toBe(4);
    }
  });
});

describe("failover", () => {
  test("a server that stops answering is dropped and its keys move", async () => {
    const { servers, c } = await open({ failover: quick });
    const key = keyOn(c, "10.0.0.0:4433");
    await c.set(key, 1);
    must(servers[0]).fail = new ClosedError();

    expect(c.get(key)).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(0);
    expect(c.live()).toEqual(["10.0.0.1:4433", "10.0.0.2:4433"]);
    expect(c.nodeFor(key)).not.toBe("10.0.0.0:4433");
    // Cold on the server that took it over: nothing is copied across.
    expect(await c.get(key)).toBeNull();
    await c.set(key, 2);
    expect(await c.get<number>(key)).toBe(2);
  });

  test("a dropped server is let back in after the retry", async () => {
    const { servers, c } = await open({ failover: quick });
    const key = keyOn(c, "10.0.0.0:4433");
    must(servers[0]).fail = new ClosedError();
    expect(c.get(key)).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(0);
    expect(c.live().length).toBe(2);

    must(servers[0]).fail = null;
    await Bun.sleep(quick.retryMs + 10);
    expect(c.nodeFor(key)).toBe("10.0.0.0:4433");
    await c.set(key, 3);
    expect(await c.get<number>(key)).toBe(3);
    expect(c.live().length).toBe(3);
  });

  test("a cluster that is all down still tries the key's own server", async () => {
    const { servers, nodes, c } = await open({ failover: quick });
    const keys = nodes.map((n) => keyOn(c, n.name));
    for (const s of servers) s.fail = new ClosedError();
    const failed = await Promise.allSettled(keys.map((k) => c.get(k)));
    expect(failed.map((r) => r.status)).toEqual([
      "rejected",
      "rejected",
      "rejected",
    ]);
    expect(c.live()).toEqual([]);
    // With nothing in the ring a key still goes to its own server, which is
    // what finds out that server is back.
    must(servers[0]).fail = null;
    expect(c.nodeFor(must(keys[0]))).toBe("10.0.0.0:4433");
    expect(await c.get(must(keys[0]))).toBeNull();
    expect(c.live()).toEqual(["10.0.0.0:4433"]);
    // The servers still down keep none of their keys: with one server in the
    // ring again they go to it.
    expect(c.nodeFor(must(keys[1]))).toBe("10.0.0.0:4433");
    expect(await c.get(must(keys[1]))).toBeNull();
  });

  test("a refused call is not a failed server", async () => {
    const { servers, c } = await open({ failover: quick });
    must(servers[0]).fail = new StatusError(Status.TooLarge, "too big");
    const key = keyOn(c, "10.0.0.0:4433");
    expect(c.set(key, 1)).rejects.toBeInstanceOf(StatusError);
    await Bun.sleep(0);
    expect(c.live().length).toBe(3);
    expect(c.nodeFor(key)).toBe("10.0.0.0:4433");
  });

  test("without a policy a key never leaves its server", async () => {
    const { servers, c } = await open({ failover: null });
    const key = keyOn(c, "10.0.0.0:4433");
    must(servers[0]).fail = new ClosedError();
    expect(c.get(key)).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(0);
    expect(c.get(key)).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(0);
    expect(c.live().length).toBe(3);
    expect(c.nodeFor(key)).toBe("10.0.0.0:4433");
  });

  test("the default policy takes two failures", async () => {
    const { fakes: servers, nodes } = fakes(3);
    expect(DEFAULT_FAILOVER).toEqual({
      failures: 2,
      retryMs: 15_000,
      minUp: 1,
      homeAfterMs: 30_000,
    });
    const c = await cluster({ ...opts(nodes) });
    const key = keyOn(c, "10.0.0.0:4433");
    must(servers[0]).fail = new ClosedError();
    expect(c.get(key)).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(0);
    expect(c.live().length).toBe(3);
    expect(c.get(key)).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(0);
    expect(c.live().length).toBe(2);
  });

  test("calls failed by one setback are one failure", async () => {
    const { fakes: servers, nodes } = fakes(3);
    // A transport that counts its setbacks, as `tcp` does.
    const server = must(servers[0]) as Fake & { setbacks: number };
    server.setbacks = 0;
    const c = await cluster({ ...opts(nodes) });
    const key = keyOn(c, "10.0.0.0:4433");
    // One lost connection fails five calls: one failure of the two allowed.
    server.fail = new ClosedError();
    server.setbacks = 1;
    const lost = await Promise.allSettled(
      Array.from({ length: 5 }, () => c.get(key)),
    );
    expect(lost.every((r) => r.status === "rejected")).toBe(true);
    expect(c.live().length).toBe(3);
    // A call that fails with no new setback is not another failure either.
    expect(c.get(key)).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(0);
    expect(c.live().length).toBe(3);
    // A failed reconnect is the second.
    server.setbacks = 2;
    expect(c.get(key)).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(0);
    expect(c.live().length).toBe(2);
  });

  test("a transport is used for as long as its server is, whatever it fails with", async () => {
    const { fakes: servers, nodes } = fakes(3);
    const first = must(servers[0]);
    let opened = 0;
    const node = must(nodes[0]);
    const open = () => {
      opened++;
      return first;
    };
    const c = await cluster({
      ...opts([{ ...node, open }, ...nodes.slice(1)]),
    });
    const key = keyOn(c, node.name);
    await c.set(key, 1);
    // It sees to its connection itself: this may be put right.
    first.fail = new StatusError(Status.Unauthorized, "no");
    await expect(c.get(key)).rejects.toBe(first.fail);
    first.fail = null;
    expect(await c.get<number>(key)).toBe(1);
    expect(opened).toBe(1);
    c.close();
  });

  test("a value that cannot be decoded is an error in its place in a batch", async () => {
    const { fakes: servers, nodes } = fakes(1);
    const c = await cluster({ ...opts(nodes) });
    // A string of five bytes, without them.
    must(servers[0]).store.set("bad", Uint8Array.of(0xa5));
    const ops = [op.set("a", 1), op.get("bad"), op.get<number>("a")] as const;
    const [, bad, good] = await c.batch(ops);
    expect(bad).toBeInstanceOf(Error);
    expect(good).toBe(1);
    c.close();
  });

  test("ping reaches every server and reports the one that is down", async () => {
    const { servers, c } = await open({ failover: quick });
    counted(servers);
    await c.ping();
    expect(servers.map((s) => s.seen)).toEqual([1, 1, 1]);
    must(servers[1]).fail = new ClosedError();
    expect(c.ping()).rejects.toBeInstanceOf(ClosedError);
    await Bun.sleep(0);
    expect(c.live().length).toBe(2);
    // A dropped server is pinged too: that is how it is found to be back,
    // whether the ping comes through a client or from the transport itself.
    must(servers[1]).fail = null;
    await c.ping();
    expect(c.live().length).toBe(3);
    await c.ping();
    expect(servers.map((s) => s.seen)).toEqual([4, 3, 4]);
  });
});

describe("batches", () => {
  test("a batch is split over the servers and answered in order", async () => {
    const { servers, c } = await open();
    const keys = Array.from({ length: 30 }, (_, i) => `item:${i}`);
    expect(new Set(keys.map((k) => c.nodeFor(k))).size).toBe(3);
    counted(servers);
    await c.batch(keys.map((k, i) => op.set(k, i)));
    expect(servers.map((s) => s.seen)).toEqual([1, 1, 1]);

    const results = await c.batch([
      ...keys.map((k) => op.get<number>(k)),
      op.get("nobody:home"),
      op.del(must(keys[7])),
      op.del("nobody:home"),
      op.set("fresh", "v"),
    ]);
    expect(results.slice(0, keys.length)).toEqual(keys.map((_, i) => i));
    expect(results[keys.length]).toBeNull();
    expect(results[keys.length + 1]).toBe(true);
    expect(results[keys.length + 2]).toBe(false);
    expect(results[keys.length + 3]).toBeUndefined();
    expect(await c.get(must(keys[7]))).toBeNull();
    expect(await c.get<string>("fresh")).toBe("v");
  });

  test("a set with a ttl goes to its key's server, alone and in a batch", async () => {
    const { servers, nodes, c } = await open();
    const keys = Array.from({ length: 30 }, (_, i) => `ttl:${i}`);
    await c.batch(keys.map((k, i) => op.set(k, i, { ttl: 1000 + i })));
    await c.set("single", 1, { ttl: 2 ** 33 });
    for (const [i, key] of [...keys, "single"].entries()) {
      const owner = nodes.findIndex((n) => n.name === c.nodeFor(key));
      const holders = servers.filter((s) => s.store.has(key));
      expect(holders).toEqual([must(servers[owner])]);
      expect(must(servers[owner]).ttls.get(key)).toBe(
        key === "single" ? 2 ** 33 : 1000 + i,
      );
    }
    expect(await c.get<number>("ttl:3")).toBe(3);
  });

  test("a set with a window goes to its key's server, alone and in a batch", async () => {
    const { servers, nodes, c } = await open();
    const keys = Array.from({ length: 30 }, (_, i) => `xf:${i}`);
    await c.batch(
      keys.map((k, i) => op.set(k, i, { ttl: 60_000, early: 500 })),
    );
    await c.set("single", 1, { ttl: 60_000, early: 500 });
    for (const key of [...keys, "single"]) {
      const owner = nodes.findIndex((n) => n.name === c.nodeFor(key));
      const holders = servers.filter((s) => s.store.has(key));
      expect(holders).toEqual([must(servers[owner])]);
      expect(must(servers[owner]).ttls.get(key)).toBe(60_000);
    }
    const windows = servers.flatMap((s) => [...s.windows.values()]);
    expect(windows).toEqual(Array(31).fill(500));
  });

  test("a batch of one server's keys is one request to that server", async () => {
    const { servers, c } = await open();
    const key = keyOn(c, "10.0.0.1:4433");
    counted(servers);
    const [, value] = await c.batch([op.set(key, 1), op.get<number>(key)]);
    expect(value).toBe(1);
    expect(servers.map((s) => s.seen)).toEqual([0, 1, 0]);
  });

  test("the array of a batch may be reused before the answer is in", async () => {
    const c = await over(new Fake());
    await c.batch([op.set("a", 1), op.set("b", 2)]);
    const ops: BatchOp[] = [op.get("a"), op.get("b")];
    const first = c.batch(ops);
    ops.splice(0, 2, op.del("x"), op.set("y", 1));
    const second = c.batch(ops);
    ops.length = 0;
    expect(await first).toEqual([1, 2]);
    expect(await second).toEqual([false, undefined]);
    c.close();
  });

  test("an empty batch asks nobody", async () => {
    const { fakes: servers, nodes } = fakes(2);
    const c = await cluster({ ...opts(nodes) });
    counted(servers);
    expect(await c.batch([])).toEqual([]);
    expect(servers.map((s) => s.seen)).toEqual([0, 0]);
  });

  test("a batch loses what a server that fails has", async () => {
    const { servers, c } = await open({ failover: quick });
    const keys = Array.from({ length: 30 }, (_, i) => `item:${i}`);
    const failing = must(servers[0]);
    const isLost = keys.map((k) => c.nodeFor(k) === failing.who.name);
    expect(new Set(isLost).size).toBe(2);
    const failure = new ClosedError();
    failing.fail = failure;
    const made = await c.batch(keys.map((k, i) => op.set(k, i)));
    // Each has the very error that a call of its own would have had.
    expect(made.map((m) => m === failure)).toEqual(isLost);
    expect(made.every((m) => m === failure || m === undefined)).toBe(true);
    // The servers that did answer applied their share, and the one that did
    // not is out of the ring.
    expect(must(servers[1]).store.size).toBeGreaterThan(0);
    expect(c.live().length).toBe(2);
    // With it dropped the same batch is served by the two that are left.
    const results = await c.batch(keys.map((k) => op.get<number>(k)));
    expect(results).toEqual(isLost.map((is, i) => (is ? null : i)));
  });

  test("a batch fails if all of its servers do", async () => {
    const { servers, c } = await open();
    const keys = Array.from({ length: 30 }, (_, i) => `item:${i}`);
    expect(new Set(keys.map((k) => c.nodeFor(k))).size).toBe(servers.length);
    const failures = servers.map((s) => {
      s.fail = new ClosedError();
      return s.fail;
    });
    const gets = keys.map((k) => op.get(k));
    const failure = await c.batch(gets).catch((e) => e);
    expect(failures).toContain(failure);
  });

  test("what a server failed with is an error, whatever it was", async () => {
    // Or it would be taken for a value.
    const { servers, c } = await open();
    const [failing, other] = [must(servers[0]), must(servers[1])];
    failing.fail = "no room" as unknown as Error;
    const keys = [failing, other].map((s) => keyOn(c, s.who.name));
    const [lost, got] = await c.batch(keys.map((k) => op.get(k)));
    expect(lost).toBeInstanceOf(Error);
    expect(lost).toMatchObject({ message: "no room", cause: "no room" });
    expect(got).toBeNull();
  });

  test("a server that answers a batch short is a decode error", async () => {
    const { servers, nodes, c } = await open();
    must(servers[0]).miscount = true;
    const keys = Array.from({ length: 30 }, (_, i) => `item:${i}`);
    expect(c.batch(keys.map((k) => op.get(k)))).rejects.toThrow(REPLIES);
    // And from the only server, which gets the batch whole.
    const one = await cluster({ ...opts(nodes.slice(0, 1)) });
    expect(one.batch([op.get("a")])).rejects.toThrow(REPLIES);
  });
});

describe("opening and closing", () => {
  test("a cluster needs at least one server, and takes each once", async () => {
    expect(cluster({ ...opts([]) })).rejects.toThrow(AT_LEAST_ONE);
    let opened = 0;
    const open = () => {
      opened++;
      return new Fake("n");
    };
    const c = await cluster({ servers: ["a:1", "a:1"], open });
    expect(opened).toBe(1);
    expect(c.live()).toEqual(["n"]);
  });

  test("a server goes by its name, wherever it is", async () => {
    const dialed: string[] = [];
    const names = new Map([
      ["::1", "Cache-0"],
      ["cache-1", "b"],
    ]);
    const open = (host: string, port: number) => {
      dialed.push(`${host} ${port}`);
      return new Fake(names.get(host));
    };
    const c = await cluster({ servers: ["[::1]:1", "cache-1:2"], open });
    expect(dialed).toEqual(["::1 1", "cache-1 2"]);
    expect(c.live()).toEqual(["Cache-0", "b"]);
    // The same servers, their names given.
    const named = [
      { name: "Cache-0", addr: "[::1]:1" },
      { name: "b", addr: "cache-1:2" },
    ];
    const given = await cluster({
      zones: [{ name: "a", servers: named }],
      open,
    });
    expect(given.nodeFor("k")).toBe(c.nodeFor("k"));
    for (const node of [
      ...["n0", ":1", "::1:4433", "http://cache:80", "a:65536", "[a]:1"],
      { name: "", addr: "a:1" },
      { name: "a b", addr: "a:1" },
      { name: "a".repeat(256), addr: "a:1" },
      { name: "a", addr: "a" },
    ]) {
      const zones = [{ name: "a", servers: [node] }];
      expect(cluster({ zones, open })).rejects.toThrow(RangeError);
    }
    for (const [name, addr] of [
      ["a", "b:1"],
      ["b", "a:1"],
    ] as const) {
      const servers = [
        { name: "a", addr: "a:1" },
        { name, addr },
      ];
      const zones = [{ name: "a", servers }];
      expect(cluster({ zones, open })).rejects.toThrow(DUPLICATE);
    }
  });

  test("a policy that could never let a server back is refused", async () => {
    const { nodes } = fakes(2);
    expect(
      cluster({ ...opts(nodes), failover: { failures: 0, retryMs: 50 } }),
    ).rejects.toThrow(AT_LEAST_ONE_FAILURE);
    expect(
      cluster({ ...opts(nodes), failover: { failures: 1.5, retryMs: 50 } }),
    ).rejects.toThrow(AT_LEAST_ONE_FAILURE);
    expect(
      cluster({ ...opts(nodes), failover: { failures: 1, retryMs: -1 } }),
    ).rejects.toThrow(NOT_NEGATIVE);
    expect(
      cluster({ ...opts(nodes), failover: { homeAfterMs: Number.NaN } }),
    ).rejects.toThrow(HOME_AFTER);
    expect(cluster({ ...opts(nodes), failover: { minUp: 0 } })).rejects.toThrow(
      MIN_UP,
    );
  });

  test("a server that is down at connect starts out of the ring", async () => {
    const { fakes: servers, nodes } = fakes(3);
    let opens = 0;
    const flaky: Node = {
      name: "10.0.0.0:4433",
      open: () => {
        opens++;
        if (opens === 1) throw new Error("connection refused");
        return must(servers[0]);
      },
    };
    const c = await cluster({
      ...opts([flaky, ...nodes.slice(1)]),
      failover: quick,
    });
    expect(c.live()).toEqual(["10.0.0.1:4433", "10.0.0.2:4433"]);
    // Once the retry is due it is opened again, and stays once it answers.
    await until(() => c.live().length === 3);
    const key = keyOn(c, "10.0.0.0:4433");
    await c.set(key, 1);
    expect(opens).toBe(2);
    expect(must(servers[0]).store.size).toBe(1);
  });

  test("a cluster with nothing up does not connect", async () => {
    const nodes = [0, 1].map((i) => ({
      name: `10.0.0.${i}:4433`,
      open: () => Promise.reject(new Error(`refused ${i}`)),
    }));
    expect(cluster({ ...opts(nodes) })).rejects.toThrow(REFUSED);
  });

  test("a token one server refuses fails the cluster without a log", async () => {
    const { fakes: servers, nodes } = fakes(2);
    for (const s of servers) s.who = { ...s.who, hasLog: false };
    const picky: Node = {
      name: "10.0.0.2:4433",
      open: () => Promise.reject(new StatusError(Status.Unauthorized, "no")),
    };
    expect(cluster({ ...opts([...nodes, picky]) })).rejects.toBeInstanceOf(
      StatusError,
    );
    await Bun.sleep(0);
    // The servers that did open are closed again: nobody is left holding one.
    expect(servers.map((s) => s.isOpen)).toEqual([false, false]);
  });

  test("a server that does not speak the protocol fails the cluster without a log", async () => {
    const { fakes: servers, nodes } = fakes(2);
    for (const s of servers) s.who = { ...s.who, hasLog: false };
    const other: Node = {
      name: "10.0.0.2:4433",
      open: () => Promise.reject(new DecodeError("invalid status byte 72")),
    };
    await expect(
      cluster({ ...opts([...nodes, other]) }),
    ).rejects.toBeInstanceOf(DecodeError);
    expect(servers.map((s) => s.isOpen)).toEqual([false, false]);
  });

  test("close ends every connection, and everything after it", async () => {
    const { servers, c } = await open();
    await c.set("k", 1);
    c.close();
    expect(servers.map((s) => s.isOpen)).toEqual([false, false, false]);
    expect(c.isOpen).toBe(false);
    expect(c.get("k")).rejects.toBeInstanceOf(ClosedError);
    expect(c.batch([op.get("k")])).rejects.toBeInstanceOf(ClosedError);
    // Closing twice is not an error, and the first reason stands.
    c.close();
    expect(c.isOpen).toBe(false);
  });

  test("nothing is connected to after close, even in the middle of a move", async () => {
    let opened = 0;
    let addrs = ["a:1"];
    const c = await cluster({
      discover: {
        lookup: async () => addrs,
        refreshMs: 5,
        removeAfter: 1000,
        onError: () => undefined,
      },
      // The server moves from `a` to `b`: one name, another instance.
      open: (host) => {
        opened++;
        const f = new Fake("n");
        f.who = { ...f.who, instance: host };
        const ping = f.ping.bind(f);
        // Closed while the cluster asks both who is still there.
        f.ping = async () => {
          await ping();
          if (host === "b") await Bun.sleep(50);
        };
        return f;
      },
    });
    addrs = ["a:1", "b:1"];
    await until(() => opened === 2);
    await Bun.sleep(5);
    c.close();
    const before = opened;
    await Bun.sleep(200);
    expect(opened).toBe(before);
  });

  test("a connection that arrives after close is closed too, its callers rejected at close", async () => {
    const { fakes: servers, nodes } = fakes(3);
    let attempt = 0;
    // A box, so assignments inside the factory are visible to the test.
    const gate: { arrive?: () => void } = {};
    const slow: Node = {
      name: "10.0.0.0:4433",
      open: () => {
        attempt++;
        // Down at first, then slow to answer: the retry is still in flight
        // when the cluster is closed under it.
        if (attempt === 1) throw new Error("connection refused");
        return new Promise<Transport>((resolve) => {
          gate.arrive = () => resolve(must(servers[0]));
        });
      },
    };
    // Given its name, it has its keys though it was never heard of.
    const c = await cluster({
      open: opts([slow, ...nodes.slice(1)]).open,
      zones: [
        { name: "a", servers: nodes.map(({ name }) => ({ name, addr: name })) },
      ],
      failover: quick,
    });
    const key = keyOn(c, "10.0.0.1:4433");
    // Nobody asks for it: a ping is what tries it again.
    await until(() => attempt === 2);
    expect(await c.get(key)).toBeNull();
    // With no other left a request does wait for it.
    for (const s of servers) s.fail = new ClosedError();
    c.ping().catch(() => undefined);
    await until(() => c.live().length === 0);
    const all = Array.from({ length: 100 }, (_, i) => c.get(`k${i}`));
    const results = Promise.allSettled(all);
    await Bun.sleep(0);
    c.close();
    // Rejected at close, not left waiting on a server that may never answer.
    for (const { status } of await results) expect(status).toBe("rejected");
    must(gate.arrive)();
    await Bun.sleep(0);
    expect(attempt).toBe(2);
    expect(must(servers[0]).isOpen).toBe(false);
  });

  test("a connection that can be given up is, at close", async () => {
    let gaveUp = 0;
    const refused = new Fake();
    refused.fail = new StatusError(Status.Unauthorized, "no");
    const opening: Opening = Object.assign(new Promise<Transport>(() => null), {
      close: () => gaveUp++,
    });
    // One refuses the token, so the cluster does not wait for the other: it does
    // without none.
    const failed = cluster({
      servers: ["a:1", "b:1"],
      open: (host) => (host === "a" ? refused : opening),
      failover: null,
    });
    await expect(failed).rejects.toBe(refused.fail);
    expect(gaveUp).toBe(1);
  });
});

describe("over the http transport", () => {
  let servers: TestServer[];

  beforeAll(async () => {
    servers = await Promise.all([startServer(), startServer()]);
  });

  afterAll(async () => {
    await Promise.all(servers.map((s) => s.stop()));
  });

  test("keys spread over servers reached by fetch", async () => {
    const c = await cluster({
      servers: servers.map((s) => `127.0.0.1:${s.httpPort}`),
      open: (host, port) => http({ host, port, token: "any" }),
    });
    const keys = Array.from({ length: 40 }, (_, i) => `http:${i}`);
    expect(new Set(keys.map((k) => c.nodeFor(k))).size).toBe(2);
    await Promise.all(keys.map((k, i) => c.set(k, i)));
    expect(await c.batch(keys.map((k) => op.get<number>(k)))).toEqual(
      keys.map((_, i) => i),
    );
    c.close();
  });

  test("shares a ring with TCP clients", async () => {
    const [a, b] = await Promise.all([
      cluster({
        servers: servers.map((s) => `127.0.0.1:${s.port}`),
        open: (host, port) => tcp({ host, port, token: "any" }),
      }),
      cluster({
        // Another port, another host name and another order.
        zones: [
          {
            name: "a",
            servers: servers
              .map(({ name, httpPort }) => ({
                name,
                addr: `localhost:${httpPort}`,
              }))
              .reverse(),
          },
        ],
        open: (host, port) => http({ host, port, token: "any" }),
      }),
    ]);
    const keys = Array.from({ length: 40 }, (_, i) => `mixed:${i}`);
    expect(new Set(keys.map((k) => a.nodeFor(k))).size).toBe(2);
    expect(keys.map((k) => b.nodeFor(k))).toEqual(
      keys.map((k) => a.nodeFor(k)),
    );
    await Promise.all(keys.map((k, i) => a.set(k, i)));
    expect(await b.batch(keys.map((k) => op.get<number>(k)))).toEqual(
      keys.map((_, i) => i),
    );
    // A delete by one is seen by the other, and so is a lease.
    expect(await b.batch(keys.map((k) => op.del(k)))).toEqual(
      keys.map(() => true),
    );
    expect(await a.batch(keys.map((k) => op.get(k)))).toEqual(
      keys.map(() => null),
    );
    const leases = (c: Client) =>
      Promise.all(keys.map((k) => c.get(k, { lease: 10_000 })));
    expect((await leases(a)).map((l) => l.kind)).toEqual(keys.map(() => "won"));
    expect((await leases(b)).map((l) => l.kind)).toEqual(
      keys.map(() => "wait"),
    );
    a.close();
    b.close();
  });

  test("a server that is not listening is down, however lazy its transport", async () => {
    // `http` builds its transport without any I/O, so only the round trip
    // the cluster makes as it opens can tell that nobody is there.
    const up = `127.0.0.1:${must(servers[0]).httpPort}`;
    const dead = `127.0.0.1:${freePort()}`;
    const open = (host: string, port: number) =>
      http({ host, port, token: "any" });
    const c = await cluster({
      servers: [up, dead],
      open,
      failover: quick,
    });
    expect(c.live()).toEqual([must(servers[0]).name]);
    c.close();
    // With none of them listening there is no cluster at all.
    expect(
      cluster({ servers: [dead, `127.0.0.1:${freePort()}`], open }),
    ).rejects.toThrow();
  });
});

describe("servers of different kinds", () => {
  test("each has its own tls and token", async () => {
    const [tls, plain] = await Promise.all([
      startServer({ OXICACHE_TLS_CERT: SERVER_PEM }),
      startServer({ OXICACHE_TOKEN: "other" }),
    ]);
    try {
      const c = await cluster({
        servers: [`localhost:${tls.port}`, `127.0.0.1:${plain.port}`],
        open: (host, port) =>
          host === "localhost"
            ? tcp({ host, port, token: "any", tls: { ca: CA_PEM } })
            : tcp({ host, port, token: "other" }),
      });
      expect(c.live()).toEqual([tls.name, plain.name]);
      const keys = Array.from({ length: 60 }, (_, i) => `mixed:${i}`);
      expect(new Set(keys.map((k) => c.nodeFor(k))).size).toBe(2);
      await c.batch(keys.map((k, i) => op.set(k, i)));
      expect(await Promise.all(keys.map((k) => c.get<number>(k)))).toEqual(
        keys.map((_, i) => i),
      );
      c.close();
    } finally {
      await Promise.all([tls.stop(), plain.stop()]);
    }
  });
});

describe("a server with another token", () => {
  test("is an error without a log, and what all refuse is one", async () => {
    const [good, picky] = await Promise.all([
      startServer(),
      startServer({ OXICACHE_TOKEN: "other" }),
    ]);
    try {
      for (const servers of [[good, picky], [picky]]) {
        const failed = cluster({
          servers: servers.map((s) => `127.0.0.1:${s.port}`),
          open: (host, port) => tcp({ host, port, token: "any" }),
        });
        // biome-ignore lint/performance/noAwaitInLoops: one after the other
        await expect(failed).rejects.toThrow(UNAUTHORIZED);
      }
    } finally {
      await Promise.all([good.stop(), picky.stop()]);
    }
  });
});

describe("over real servers", () => {
  let servers: TestServer[];
  let c: Client;

  beforeAll(async () => {
    servers = await Promise.all([startServer(), startServer(), startServer()]);
    c = await cluster({
      servers: servers.map((s) => `127.0.0.1:${s.port}`),
      open: (host, port) => tcp({ host, port, token: "any" }),
      failover: { failures: 1, retryMs: 200 },
    });
  });

  afterAll(async () => {
    c.close();
    await Promise.all(servers.map((s) => s.stop()));
  });

  test("keys land on the server the ring names", async () => {
    const keys = Array.from({ length: 60 }, (_, i) => `real:${i}`);
    await Promise.all(keys.map((k, i) => c.set(k, i)));
    const direct = await Promise.all(
      servers.map((s) =>
        over(tcp({ host: "127.0.0.1", port: s.port, token: "any" })),
      ),
    );
    const held = await Promise.all(
      direct.map((d) => Promise.all(keys.map((k) => d.get<number>(k)))),
    );
    for (const [i, key] of keys.entries()) {
      const owner = c.nodeFor(key);
      for (const [j, s] of servers.entries()) {
        const got = must(held[j])[i];
        expect(got).toBe(s.name === owner ? i : (null as never));
      }
    }
    for (const d of direct) d.close();
  });

  test("a batch spans the servers and comes back in order", async () => {
    const keys = Array.from({ length: 40 }, (_, i) => `batch:${i}`);
    expect(new Set(keys.map((k) => c.nodeFor(k))).size).toBe(3);
    await c.batch(keys.map((k, i) => op.set(k, i * 2)));
    const got = await c.batch(keys.map((k) => op.get<number>(k)));
    expect(got).toEqual(keys.map((_, i) => i * 2));
  });

  test("a killed server's keys move, and move back when it returns", async () => {
    const dying = must(servers[0]);
    const { name } = dying;
    const key = keyOn(c, name);
    await c.set(key, 1);
    await dying.stop();
    expect(c.get(key)).rejects.toBeInstanceOf(Error);
    await Bun.sleep(50);
    expect(c.live()).not.toContain(name);
    expect(await c.get(key)).toBeNull();
    await c.set(key, 2);
    expect(await c.get<number>(key)).toBe(2);

    // Back on the same port: after the retry window the key is its own again.
    servers[0] = await startServer({ OXICACHE_NAME: name }, dying.port);
    await Bun.sleep(250);
    expect(c.nodeFor(key)).toBe(name);
    expect(await c.get(key)).toBeNull();
    await c.set(key, 3);
    expect(await c.get<number>(key)).toBe(3);
    expect(c.live()).toContain(name);
  });
});
