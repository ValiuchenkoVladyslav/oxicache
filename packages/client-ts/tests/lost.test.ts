/**
 * What becomes of an update whose answer is lost: the server may have made it
 * without the others hearing of it, so the next one deletes the key everywhere.
 * The Rust client's `tests/lost.rs` has the same.
 */
import { describe, expect, spyOn, test } from "bun:test";
import {
  type Client,
  ClosedError,
  type ClusterOptions,
  cluster,
  Op,
  op,
  StatusError,
} from "../src/index";
import { isSame, MovedError } from "../src/transport";
import { http } from "../src/transport/http";
import { tcp } from "../src/transport/tcp";
import { HEADER_LEN, Status } from "../src/wire";
import type { Fake } from "./fake";
import { Line } from "./line";
import { keyOn, must, until } from "./must";
import { connect, startServer } from "./server";
import { World } from "./world";

const NOT_MADE_UP_FOR = /could not be made up for/;

const utf8 = new TextDecoder();

/** What a server was asked to change, in order: `op key`. */
type Asked = string[];

/** Have `fake` say what it is asked, and lose the answers `isLost` says. */
function recorded(fake: Fake, isLost: (op: Op) => boolean): Asked {
  const asked: Asked = [];
  const real = fake.request.bind(fake);
  fake.request = async (frame, to) => {
    const before = fake.ops.length;
    const moved = fake.fail === null && to && !isSame(fake.who, to);
    const reply = real(frame, to);
    if (moved) return reply;
    await reply.catch(() => null);
    const ops = opsOf(frame);
    asked.push(...ops.filter(([o]) => isChange(o)).map(([o, k]) => name(o, k)));
    if (fake.ops.length > before && ops.some(([o]) => isLost(o)))
      throw new ClosedError();
    return reply;
  };
  return asked;
}

function name(o: Op, key: string): string {
  return `${Op[o]} ${key}`;
}

function isChange(o: Op): boolean {
  return o !== Op.Ping && o !== Op.Get;
}

/** The ops of a request, each with its key, as far as these tests need it. */
function opsOf(frame: Uint8Array): [Op, string][] {
  const body = frame.subarray(HEADER_LEN);
  const o = frame[0] as Op;
  if (o !== Op.Batch) return [[o, keyOf(o, body)]];
  const ops: [Op, string][] = [];
  const view = new DataView(body.buffer, body.byteOffset, body.length);
  for (let at = 4; at < body.length; ) {
    const len = view.getUint32(at + 1, true);
    const item = body.subarray(at + HEADER_LEN, at + HEADER_LEN + len);
    const one = body[at] as Op;
    ops.push([one, keyOf(one, item)]);
    at += HEADER_LEN + len;
  }
  return ops;
}

function keyOf(o: Op, body: Uint8Array): string {
  if (o === Op.Set || o === Op.SetEx || o === Op.Add) {
    const start = { [Op.Set]: 0, [Op.SetEx]: 8, [Op.Add]: 12 }[o];
    const len = new DataView(body.buffer, body.byteOffset).getUint32(
      start,
      true,
    );
    return utf8.decode(body.subarray(start + 4, start + 4 + len));
  }
  const start = o === Op.Expire ? 8 : o === Op.Incr ? 16 : 0;
  return utf8.decode(body.subarray(start));
}

/** Changes `key`: what the server is asked, and how. */
const updates: [string, (c: Client, key: string) => Promise<unknown>][] = [
  ["Set", (c, key) => c.set(key, 1)],
  ["SetEx", (c, key) => c.set(key, 1, { ttl: 1000 })],
  ["Del", (c, key) => c.del(key)],
  ["GetDel", (c, key) => c.getdel(key)],
  ["Expire", (c, key) => c.expire(key, 1000)],
];

/** A client of two servers: `hangs` loses the answers to all but pings, and
 * `takes` does not. A key of the first. */
async function two(options: Partial<ClusterOptions> = {}, hasLog = true) {
  const w = new World();
  const hangs = w.add("a:1", "hangs");
  const takes = w.add("a:2", "takes");
  for (const f of [hangs, takes]) f.who = { ...f.who, hasLog };
  const lost = recorded(hangs, (o) => o !== Op.Ping);
  const told = recorded(takes, () => false);
  const failover = { failures: 100 };
  const c = await w.cluster({ failover, ...options });
  return { w, c, hangs, takes, lost, told, key: keyOn(c, "hangs") };
}

describe("an update that was not answered", () => {
  test.each(updates)("a %s is deleted by the next server", async (o, call) => {
    const { c, takes, lost, told, key } = await two();
    takes.store.set(key, new Uint8Array([1]));
    // Its own failure is the answer, but for a DEL, which was made by that.
    const made = await call(c, key).catch((e) => e);
    expect(made).toEqual(o === "Del" ? true : new ClosedError());
    expect(lost).toEqual([`${o} ${key}`]);
    expect(told).toEqual([`Del ${key}`]);
    c.close();
  });

  test("anything else is not deleted", async () => {
    const { c, lost, told, key } = await two();
    const won = { lease: 1n };
    for (const call of [
      () => c.get(key),
      () => c.add(key, 1),
      () => c.incr(key),
      () => c.persist(key),
      () => c.set(key, 1, won),
      () => c.batch([op.incr(key), op.add(key, 1), op.get(key)]),
    ]) {
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      await expect(call()).rejects.toBeInstanceOf(ClosedError);
    }
    expect(lost.length).toBe(6);
    expect(told).toEqual([]);
    c.close();
  });

  test("the server itself deletes it if there is no log", async () => {
    const { c, lost, told, key } = await two({}, false);
    await expect(c.set(key, 1)).rejects.toBeInstanceOf(ClosedError);
    expect(lost).toEqual([`Set ${key}`, `Del ${key}`]);
    expect(told).toEqual([]);
    c.close();
  });

  test("one without a log is of no help to one that has it", async () => {
    // As while a cluster is given one: it would tell nobody.
    const w = new World();
    const failover = { failures: 100 };
    const asked = ["hangs", "without", "with"].map((called, i) => {
      const fake = w.add(`a:${i + 1}`, called);
      fake.who = { ...fake.who, hasLog: called !== "without" };
      return recorded(fake, (o) => i === 0 && o === Op.Set);
    });
    const two = await w.cluster({ servers: ["a:1", "a:2"], failover });
    const mine = keyOn(two, "hangs");
    await expect(two.set(mine, 1)).rejects.toBeInstanceOf(ClosedError);
    expect(asked).toEqual([[`Set ${mine}`, `Del ${mine}`], [], []]);

    const others = await w.cluster({ servers: ["a:2", "a:3"], failover });
    const c = await w.cluster({ failover });
    const all = Array.from({ length: 1000 }, (_, i) => `k${i}`);
    const isNext = (k: string) => others.nodeFor(k) === "without";
    const key = must(all.find((k) => c.nodeFor(k) === "hangs" && isNext(k)));
    for (const a of asked) a.length = 0;
    await expect(c.set(key, 1)).rejects.toBeInstanceOf(ClosedError);
    expect(asked).toEqual([[`Set ${key}`], [], [`Del ${key}`]]);
    for (const client of [two, others, c]) client.close();
  });

  test("or if that was not known yet", async () => {
    const servers = [
      { name: "hangs", addr: "a:1" },
      { name: "takes", addr: "a:2" },
    ];
    const zones = [{ name: "a", servers }];
    for (const hasLog of [true, false]) {
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      const { c, w, hangs, lost, told, key } = await two({}, hasLog);
      c.close();
      // Nobody is asked before there is a request, and this one says nothing.
      const real = hangs.request.bind(hangs);
      let n = 0;
      hangs.request = async (frame, to) => {
        const reply = await real(frame, to).catch(() => null);
        if (n === 0) hangs.identity = null;
        n++;
        if (n === 1 || reply === null) throw new ClosedError();
        return reply;
      };
      lost.length = 0;
      told.length = 0;
      const failover = { failures: 100 };
      const d = await w.cluster({ zones, failover });
      await expect(d.set(key, 1)).rejects.toBeInstanceOf(ClosedError);
      expect(told).toEqual([`Del ${key}`]);
      expect(lost).toEqual(
        hasLog ? [`Set ${key}`] : [`Set ${key}`, `Del ${key}`],
      );
      d.close();
    }
  });

  test("so does the only one there is", async () => {
    for (const hasLog of [true, false]) {
      const w = new World();
      const fake = w.add("a:1");
      fake.who = { ...fake.who, hasLog };
      const asked = recorded(fake, (o) => o === Op.Set);
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      const c = await w.cluster({ failover: { failures: 2 } });
      await expect(c.set("k", 1)).rejects.toBeInstanceOf(ClosedError);
      expect(asked).toEqual(["Set k", "Del k"]);
      expect(c.live()).toEqual(["a:1"]);
      c.close();
    }
    // It gives up in the end.
    const w = new World();
    const asked = recorded(w.add("a:1"), (o) => o !== Op.Ping);
    const c = await w.cluster({ failover: { failures: 100 } });
    await expect(c.del("k")).rejects.toBeInstanceOf(ClosedError);
    expect(asked).toEqual(["Del k", "Del k"]);
    c.close();
  });

  test("one that nobody deletes is told of", async () => {
    const warn = spyOn(console, "warn").mockImplementation(() => undefined);
    try {
      const w = new World();
      recorded(w.add("a:1"), (o) => o !== Op.Ping);
      const c = await w.cluster({ failover: { failures: 100 } });
      await expect(c.set("k", 1)).rejects.toBeInstanceOf(ClosedError);
      expect(warn).toHaveBeenCalledTimes(1);
      expect(warn.mock.calls[0]?.[0]).toMatch(NOT_MADE_UP_FOR);
      c.close();
    } finally {
      warn.mockRestore();
    }
  });

  test("servers are asked until one deletes it", async () => {
    const w = new World();
    const asked = ["first", "second", "third"].map((called, i) =>
      recorded(
        w.add(`a:${i + 1}`, called),
        (o) => i < 2 && (o === Op.Set || o === Op.Del),
      ),
    );
    const failover = { failures: 100 };
    const without = await w.cluster({ servers: ["a:2", "a:3"], failover });
    const c = await w.cluster({ failover });
    const all = Array.from({ length: 1000 }, (_, i) => `k${i}`);
    const key = must(
      all.find(
        (k) => c.nodeFor(k) === "first" && without.nodeFor(k) === "second",
      ),
    );
    await expect(c.set(key, 1)).rejects.toBeInstanceOf(ClosedError);
    expect(asked).toEqual([[`Set ${key}`], [`Del ${key}`], [`Del ${key}`]]);
    without.close();
    c.close();
  });

  test("each of a batch is", async () => {
    const { c, lost, told } = await two();
    const keys = Array.from({ length: 40 }, (_, i) => `key:${i}`);
    const on = (server: string) => keys.filter((k) => c.nodeFor(k) === server);
    const as = (o: string, of: string[]) => of.map((k) => `${o} ${k}`);
    const of = (asked: Asked, o: string) =>
      asked.filter((a) => a.startsWith(`${o} `));
    const mixed = keys.flatMap((k) => [
      op.set(k, 1),
      op.incr(`n:${k}`),
      op.get(`r:${k}`),
    ]);
    const made = await c.batch(mixed);
    const isLost = mixed.map((o) => c.nodeFor(o.key) === "hangs");
    expect(made.map((m) => m instanceof ClosedError)).toEqual(isLost);
    expect(of(lost, "Set")).toEqual(as("Set", on("hangs")));
    expect(of(lost, "Del")).toEqual([]);
    expect(of(told, "Set")).toEqual(as("Set", on("takes")));
    expect(of(told, "Del")).toEqual(as("Del", on("hangs")));

    // Of nothing but deletes, those are the answers.
    told.length = 0;
    const found = await c.batch(keys.map((k) => op.del(k)));
    expect(found).toEqual(keys.map((k) => c.nodeFor(k) === "takes"));
    expect(told.length).toBe(keys.length);
    expect(new Set(told)).toEqual(new Set(as("Del", keys)));
    c.close();
  });

  test("what a batch lost is told by its results", async () => {
    const { c, told, key } = await two();
    const other = keyOn(c, "takes");
    const [set, removed, kept, counted] = await c.batch([
      op.set(key, 1),
      op.del(key),
      op.set(other, 1),
      op.incr(key),
    ]);
    expect(set).toBeInstanceOf(ClosedError);
    expect(counted).toBeInstanceOf(ClosedError);
    // It was made by what makes up for it.
    expect(removed).toBe(false);
    expect(kept).toBeUndefined();
    expect(told).toEqual([`Set ${other}`, `Del ${key}`, `Del ${key}`]);

    // Alone: no server answered its share.
    told.length = 0;
    const alone = c.batch([op.set(key, 1), op.del(key)]);
    await expect(alone).rejects.toBeInstanceOf(ClosedError);
    expect(told).toEqual([`Del ${key}`, `Del ${key}`]);
    c.close();
  });

  test("a batch to the only server is made up for by itself", async () => {
    const w = new World();
    const fake = w.add("a:1");
    let n = 0;
    const asked = recorded(fake, (o) => o !== Op.Ping && n++ === 0);
    const c = await w.cluster({ failover: { failures: 100 } });
    expect(await c.batch([op.del("k"), op.del("l")])).toEqual([false, false]);
    expect(asked).toEqual(["Del k", "Del l", "Del k", "Del l"]);
    n = 0;
    asked.length = 0;
    const mixed = [op.set("k", 1), op.incr("n")] as const;
    await expect(c.batch(mixed)).rejects.toBeInstanceOf(ClosedError);
    expect(asked).toEqual(["Set k", "Incr n", "Del k"]);
    c.close();
  });

  test("a server of the next zone deletes it if there is none left", async () => {
    const w = new World();
    const home = w.add("a:1");
    const next = w.add("b:1");
    const told = recorded(next, () => false);
    const c = await w.zones();
    home.fail = new ClosedError();
    expect(await c.del("k")).toBe(false);
    expect(c.zone).toBe("b");
    expect(told).toEqual(["Del k"]);
    c.close();
  });

  test("so it does if it takes more failures to leave this one", async () => {
    const w = new World();
    const home = [w.add("a:1"), w.add("a:2")];
    const told = recorded(w.add("b:1"), () => false);
    const c = await w.zones({ failover: { failures: 2, retryMs: 3_600_000 } });
    for (const fake of home) fake.fail = new ClosedError();
    await expect(c.set("k", 1)).rejects.toBeInstanceOf(ClosedError);
    expect(c.zone).toBe("b");
    expect(told).toEqual(["Del k"]);
    c.close();
  });

  test("one of the same name in the next zone is another server", async () => {
    const w = new World();
    const lost = recorded(w.add("a:1", "s1"), (o) => o !== Op.Ping);
    const told = recorded(w.add("b:1", "s1"), () => false);
    const c = await w.zones();
    await expect(c.set("k", 1)).rejects.toBeInstanceOf(ClosedError);
    expect(lost).toEqual(["Set k"]);
    expect(told).toEqual(["Del k"]);
    expect([c.zone, c.nodeFor("k")]).toEqual(["b", "s1"]);
    await c.set("k", 1);
    expect(told).toEqual(["Del k", "Set k"]);
    c.close();
  });

  test("one that was refused is not", async () => {
    const { c, w, hangs, told, key } = await two();
    c.close();
    const refusal = new StatusError(Status.TooLarge, "too large");
    hangs.request = (_, to) => {
      hangs.identity = hangs.who;
      return to === undefined
        ? Promise.resolve({ status: Status.Ok, body: new Uint8Array() })
        : Promise.reject(refusal);
    };
    const d = await w.cluster({ failover: { failures: 100 } });
    await expect(d.set(key, 1)).rejects.toBe(refusal);
    const batch = [op.set(key, 1), op.set(keyOn(d, "takes"), 1)] as const;
    const made = await d.batch(batch);
    expect(made[0]).toBe(refusal);
    expect(made[1]).toBeUndefined();
    expect(told.filter((a) => a.startsWith("Del"))).toEqual([]);
    d.close();
  });

  test("one that never found its server is", async () => {
    const w = new World();
    const moving = w.add("a:1", "n0");
    const other = w.add("a:2", "other");
    const told = recorded(other, () => false);
    const c = await w.cluster({ failover: { failures: 100 } });
    let n = 0;
    const real = moving.request.bind(moving);
    moving.request = (frame, to) => {
      if (to !== undefined) n++;
      moving.who = { ...moving.who, name: `n${n}` };
      return real(frame, to);
    };
    // Some go to the other one on their way.
    const keys = Array.from({ length: 400 }, (_, i) => `k${i}`);
    const made = await c.batch(keys.map((k) => op.set(k, 1)));
    // Those are deleted, and the others were made.
    const ops = made.map((m) => (m instanceof MovedError ? "Del" : "Set"));
    expect(new Set(told)).toEqual(
      new Set(keys.map((k, i) => `${ops[i]} ${k}`)),
    );
    const done = new Set(told.map((a) => a.split(" ")[1]));
    expect(done.size).toBe(keys.length);
    expect(told.some((a) => a.startsWith("Del"))).toBe(true);
    c.close();
  });
});

test.each(["tcp", "http"] as const)(
  "a batch loses over %s what a silent server has",
  async (kind) => {
    const servers = await Promise.all([startServer(), startServer()]);
    const lines = servers.map(
      (s) => new Line(kind === "tcp" ? s.port : s.httpPort),
    );
    const ports = await Promise.all(lines.map((l) => l.listen()));
    const via = kind === "tcp" ? tcp : http;
    const c = await cluster({
      servers: ports.map((port) => `127.0.0.1:${port}`),
      open: (host, port) => via({ host, port, token: "any", silenceMs: 300 }),
      failover: { failures: 100 },
    });
    const keys = Array.from({ length: 40 }, (_, i) => `k${i}`);
    await c.batch(keys.map((k, i) => op.set(k, i)));
    const gets = keys.map((k) => op.get<number>(k));
    const isLost = keys.map((k) => c.nodeFor(k) === must(servers[0]).name);
    expect(new Set(isLost).size).toBe(2);
    must(lines[0]).set("hung");
    const Failure = kind === "tcp" ? ClosedError : Error;
    const isRight = (got: unknown, i: number) =>
      isLost[i] ? got instanceof Failure : got === i;
    expect((await c.batch(gets)).filter((g, i) => !isRight(g, i))).toEqual([]);

    // Or one that is not waited for any longer.
    const closed = c.batch(gets);
    await Bun.sleep(100);
    c.close();
    expect((await closed).filter((g, i) => !isRight(g, i))).toEqual([]);
    for (const line of lines) line.close();
    await Promise.all(servers.map((s) => s.stop()));
  },
);

test.each(["tcp", "http"] as const)(
  "a real server deletes over %s what it did not say that it had set",
  async (kind) => {
    const server = await startServer();
    const line = new Line(kind === "tcp" ? server.port : server.httpPort);
    const port = await line.listen();
    const via = kind === "tcp" ? tcp : http;
    const c = await cluster({
      servers: [`127.0.0.1:${port}`],
      open: (host, at) => via({ host, port: at, token: "any", silenceMs: 300 }),
    });
    const direct = await connect(server);
    for (const set of [
      () => c.set("k", "new"),
      () => c.batch([op.set("k", "new"), op.get("k")]),
    ]) {
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      await direct.set("k", "old");
      line.set("mute");
      const { kept } = line;
      const made = set().then(
        () => null,
        (e) => e,
      );
      // It is there, and nobody will hear of it.
      await until(() => line.kept > kept);
      expect(await direct.get<string>("k")).toBe("new");
      line.set("up");
      expect(await made).toBeInstanceOf(Error);
      expect(await direct.get("k")).toBeNull();
    }
    c.close();
    direct.close();
    line.close();
    await server.stop();
  },
);
