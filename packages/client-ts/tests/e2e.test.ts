import { afterAll, beforeAll, describe, expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import {
  createServer,
  Socket as NetSocket,
  connect as netConnect,
} from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Socket } from "bun";
import {
  ClosedError,
  cluster,
  DecodeError,
  IdentityError,
  MovedError,
  Op,
  op,
  Status,
  StatusError,
} from "../src/index";
import type { TlsOptions } from "../src/transport";
import { http } from "../src/transport/http";
import { tcp } from "../src/transport/tcp";
import {
  decodeReplies,
  EMPTY,
  encodeBatchOf,
  encodeKeyFrame,
  encodeRawFrame,
  encodeReplies,
  encodeSetFrame,
  FrameReader,
  type Reply,
} from "../src/wire";
import { keyOn, must, until } from "./must";
import { over } from "./over";
import {
  CA_PEM,
  connect,
  dial,
  SERVER_PEM,
  startServer,
  type TestServer,
} from "./server";

function frame(status: number, body: number[] = []): Uint8Array {
  const f = new Uint8Array(5 + body.length);
  f[0] = status;
  new DataView(f.buffer).setUint32(1, body.length, true);
  f.set(body, 5);
  return f;
}

const ok = frame(Status.Ok);
/** The TCP transport, for a process of its own to import. */
const TCP_SRC = `${import.meta.dir}/../src/transport/tcp.ts`;
/** An answer to AUTH: the server `letter` of zone `a`, without a log. */
const iAm = (letter: string) => {
  const n = letter.charCodeAt(0);
  return frame(Status.Ok, [
    ...[n, 0, 0, 0, 0, 0, 0, 0],
    ...[0, 1, 0, 0, 0, n, 1, 0, 0, 0, 0x61],
  ]);
};
const hello = iAm("n");
/** What a server that has nothing to say answers `f`. */
const nothing = (f: Reply) => (f.status === Op.Auth ? hello : ok);
/** The reply to a GET whose value is the MessagePack `1`. */
const oneValue = frame(Status.Ok, [1]);

interface ConnData {
  n: number;
  reader: FrameReader;
}
type Conn = Socket<ConnData>;

/** A fake that answers batches, with a miss for each item, but does what `lose`
 * does with the first `lost` of them; and the ops of each it was sent. */
function loses(
  lost: number,
  lose: (s: Conn) => void = (s) => s.end(),
  greeting = hello,
) {
  const batches: string[][] = [];
  const fake = fakeServer((s, _n, f) => {
    if (f.status === Op.Auth) {
      s.write(greeting);
      return;
    }
    expect(f.status).toBe(Op.Batch);
    // An item is laid out as a reply is.
    const items = decodeReplies(f.body);
    batches.push(items.map((i) => must(Op[i.status])));
    const misses = items.map(() => ({ status: Status.NotFound, body: EMPTY }));
    if (batches.length <= lost) lose(s);
    else s.write(encodeRawFrame(Status.Ok as number, encodeReplies(misses)));
  });
  return { fake, batches };
}

/** Default connection hook: nothing to do on accept. */
const ignore = () => {
  // nothing to do
};

/**
 * A fake whose first connection hangs up on its first request and which
 * then drops every further connection on accept: reconnects fail with the
 * server "down", and every attempt shows up in the accept count.
 */
function goesDown(wantsPings = false) {
  return fakeServer(
    (s, _n, f) => {
      if (f.status === Op.Auth) s.write(hello);
      else s.end();
    },
    (s, n) => {
      if (n > 0) s.end();
    },
    wantsPings,
  );
}

/**
 * A scripted server: `onFrame` gets every request frame with the ordinal
 * of the connection it came on (0 for the first), so a test can behave
 * differently before and after a reconnect and count accepts. A PING, which a
 * client starts with, is answered here unless it wants those too.
 */
function fakeServer(
  onFrame: (s: Conn, n: number, f: Reply) => void,
  onOpen: (s: Conn, n: number) => void = ignore,
  wantsPings = false,
) {
  let accepts = 0;
  const l = Bun.listen<ConnData>({
    hostname: "127.0.0.1",
    port: 0,
    socket: {
      open(s) {
        const n = accepts++;
        s.data = { n, reader: new FrameReader() };
        onOpen(s, s.data.n);
      },
      data(s, chunk) {
        const r = s.data.reader;
        r.push(chunk);
        for (let f = r.next(); f !== null; f = r.next()) {
          if (f.status === Op.Ping && !wantsPings) s.write(ok);
          else onFrame(s, s.data.n, f);
        }
      },
    },
  });
  return {
    port: l.port,
    get accepts() {
      return accepts;
    },
    stop: () => l.stop(true),
  };
}

interface User {
  id: number;
  name: string;
  tags: string[];
  joined: Date;
  avatar: Uint8Array;
}

describe("tcp transport e2e", () => {
  let server: TestServer;
  beforeAll(async () => {
    server = await startServer();
  });
  afterAll(async () => {
    await server.stop();
  });

  test("a large answer does not leave its buffer with the connection", async () => {
    const t = await dial(server, { silenceMs: 1000 });
    const { link } = t as unknown as {
      link: { reader: { buf: Uint8Array } };
    };
    const c = await over(t);
    await c.set("large", new Uint8Array(20 << 20));
    expect((await c.get<Uint8Array>("large"))?.length).toBe(20 << 20);
    await until(() => link.reader.buf.length <= 256 << 10);
    expect((await c.get<Uint8Array>("large"))?.length).toBe(20 << 20);
    await c.del("large");
    c.close();
  });

  test("a miss is leased to one caller; a delete voids the refill", async () => {
    const c = await connect(server);
    const won = await c.get<number>("lease:k", { lease: 10_000 });
    if (won.kind !== "won") throw new Error(`expected won, got ${won.kind}`);
    expect(won.token).toBeGreaterThan(0n);
    expect((await c.get("lease:k", { lease: 10_000 })).kind).toBe("wait");
    expect(await c.set("lease:k", 7, { ttl: 60_000, lease: won.token })).toBe(
      true,
    );
    expect(await c.get<number>("lease:k", { lease: 10_000 })).toEqual({
      kind: "hit",
      value: 7,
    });
    expect(await c.set("lease:k", 8, { lease: won.token })).toBe(false);

    const again = await c.get("lease:j", { lease: 10_000 });
    if (again.kind !== "won")
      throw new Error(`expected won, got ${again.kind}`);
    expect(await c.del("lease:j")).toBe(false);
    expect(await c.set("lease:j", 1, { lease: again.token })).toBe(false);
    expect(await c.get("lease:j")).toBeNull();
    c.close();
  });

  test("add stores only into a missing key; of racing adds one wins", async () => {
    const c = await connect(server);
    expect(await c.add("add:lock", "a", { ttl: 60_000 })).toBe(true);
    expect(await c.add("add:lock", "b", { ttl: 60_000 })).toBe(false);
    expect(await c.get<string>("add:lock")).toBe("a");
    expect(await c.del("add:lock")).toBe(true);
    expect(await c.add("add:lock", "b")).toBe(true);
    const wins = await Promise.all(
      Array.from({ length: 32 }, (_, i) => c.add("add:race", i)),
    );
    expect(wins.filter((w) => w)).toHaveLength(1);
    expect(
      await c.batch([
        op.add("add:b", 1),
        op.add("add:b", 2, { ttl: 60_000, early: 5 }),
        op.del("add:b"),
        op.add("add:b", 3),
        op.get<number>("add:b"),
      ]),
    ).toEqual([true, false, true, true, 3]);
    // A lock with a TTL frees itself.
    expect(await c.add("add:short", 1, { ttl: 50 })).toBe(true);
    await Bun.sleep(100);
    expect(await c.add("add:short", 2)).toBe(true);
    c.close();
  });

  test("takeTokens takes from every bucket or from none", async () => {
    const c = await connect(server);
    const buckets = [
      { key: "take:user", capacity: 3, refillEveryMs: 60_000 },
      { key: "take:ip", capacity: 2, refillEveryMs: 60_000 },
    ];
    const taken = (...remaining: number[]) => ({
      allowed: true as const,
      buckets: remaining.map((n) => ({ remaining: n })),
    });
    expect(await c.takeTokens(buckets)).toEqual(taken(2, 1));
    // One server holds every bucket: a route changes nothing.
    expect(await c.takeTokens(buckets, { route: "limit" })).toEqual(
      taken(1, 0),
    );
    const refused = await c.takeTokens(buckets);
    if (refused.allowed) throw new Error("the address's bucket is empty");
    expect(refused.refusedBy).toBe("take:ip");
    expect(refused.buckets).toEqual([{ remaining: 1 }, { remaining: 0 }]);
    expect(refused.retryAfterMs).toBeGreaterThan(50_000);
    expect(refused.retryAfterMs).toBeLessThanOrEqual(60_000);
    // The bucket is an entry: deleted, it is full again.
    expect(await c.del("take:ip")).toBe(true);
    expect(await c.takeTokens(buckets)).toEqual(taken(0, 1));

    const quick = [{ key: "take:quick", capacity: 1, refillEveryMs: 200 }];
    expect((await c.takeTokens(quick)).allowed).toBe(true);
    const wait = await c.takeTokens(quick);
    if (wait.allowed) throw new Error("the one token is taken");
    // One more: a timer may be up to a millisecond early.
    await Bun.sleep(wait.retryAfterMs + 1);
    expect((await c.takeTokens(quick)).allowed).toBe(true);

    await c.set("take:value", 1);
    const wrong = [{ key: "take:value", capacity: 1, refillEveryMs: 1000 }];
    await expect(c.takeTokens(wrong)).rejects.toThrow(StatusError);
    expect(await c.get<number>("take:value")).toBe(1);
    await expect(c.takeTokens([])).rejects.toThrow(RangeError);

    const racing = await Promise.all(
      Array.from({ length: 100 }, () =>
        c.takeTokens([
          { key: "take:race", capacity: 30, refillEveryMs: 3_600_000 },
        ]),
      ),
    );
    expect(racing.filter((r) => r.allowed).length).toBe(30);
    c.close();
  });

  test("expire, persist and ttl change and read a TTL, keeping the value", async () => {
    const c = await connect(server);
    expect(await c.expire("ttl:k", 60_000)).toBe(false);
    expect(await c.persist("ttl:k")).toBe(false);
    expect(await c.ttl("ttl:k")).toBeNull();
    await c.set("ttl:k", 7);
    expect(await c.ttl("ttl:k")).toBe(Number.POSITIVE_INFINITY);
    expect(await c.expire("ttl:k", 60_000)).toBe(true);
    const left = must(await c.ttl("ttl:k"));
    expect(left).toBeGreaterThan(50_000);
    expect(left).toBeLessThanOrEqual(60_000);
    expect(await c.persist("ttl:k")).toBe(true);
    expect(await c.ttl("ttl:k")).toBe(Number.POSITIVE_INFINITY);
    expect(await c.expire("ttl:k", 50)).toBe(true);
    expect(await c.get<number>("ttl:k")).toBe(7);
    await Bun.sleep(100);
    expect(await c.get("ttl:k")).toBeNull();
    expect(await c.persist("ttl:k")).toBe(false);
    const [set, expired, ttl, persisted, never, missing] = await c.batch([
      op.set("ttl:b", 1),
      op.expire("ttl:b", 60_000),
      op.ttl("ttl:b"),
      op.persist("ttl:b"),
      op.ttl("ttl:b"),
      op.ttl("ttl:missing"),
    ]);
    expect([set, expired, persisted, never, missing]).toEqual([
      undefined,
      true,
      true,
      Number.POSITIVE_INFINITY,
      null,
    ]);
    expect(ttl).toBeGreaterThan(50_000);
    expect(() => c.expire("ttl:b", -1)).toThrow(RangeError);
    c.close();
  });

  test("incr and decr count, on what a set stored too, and in a batch", async () => {
    const c = await connect(server);
    expect(await c.incr("count:n")).toBe(1);
    expect(await c.incr("count:n", 2 ** 40)).toBe(2 ** 40 + 1);
    expect(await c.decr("count:n", 2 ** 40 + 300)).toBe(-299);
    expect(await c.incr("count:n", -1)).toBe(-300);
    expect(await c.get<number>("count:n")).toBe(-300);
    await Promise.all(
      [0, 127, 65_535, 2 ** 32 - 1, 2 ** 52, -33, -(2 ** 40)].map(async (n) => {
        const key = `count:${n}`;
        await c.set(key, n);
        expect(await c.incr(key)).toBe(n + 1);
        expect(await c.decr(key, 2)).toBe(n - 1);
        expect(await c.get<number>(key)).toBe(n - 1);
      }),
    );
    // Past what a number holds: answered to the nearest, kept exactly.
    await c.set("count:n", Number.MAX_SAFE_INTEGER);
    expect(await c.incr("count:n", 2)).toBe(2 ** 53);
    expect(await c.get<unknown>("count:n")).toBe(2n ** 53n + 1n);

    // The TTL is for a counter it makes, once.
    expect(await c.incr("count:ttl", 1, { ttl: 60_000 })).toBe(1);
    expect(await c.decr("count:ttl", 1, { ttl: 1 })).toBe(0);
    expect(await c.ttl("count:ttl")).toBeGreaterThan(50_000);

    await Promise.all(
      ["5", 1.5, 5n, null].map(async (value) => {
        const key = `count:not:${typeof value}`;
        await c.set(key, value);
        await expect(c.incr(key)).rejects.toThrow(StatusError);
        expect(await c.get<unknown>(key)).toBe(value);
      }),
    );
    expect(
      await c.batch([
        op.incr("count:b", 5, { ttl: 60_000 }),
        op.decr("count:b"),
        op.get<number>("count:b"),
      ]),
    ).toEqual([5, 4, 4]);
    for (const delta of [0.5, Number.NaN, 2 ** 53]) {
      expect(() => op.incr("count:n", delta)).toThrow(RangeError);
      expect(() => op.decr("count:n", delta)).toThrow(RangeError);
    }
    await expect(c.incr("count:n", 0.5)).rejects.toThrow(RangeError);
    c.close();
  });

  test("single key in, single value out", async () => {
    const c = await connect(server);
    expect(await c.get("a")).toBeNull();
    await c.set("a", 1);
    expect(await c.get<number>("a")).toBe(1);
    expect(await c.del("a")).toBe(true);
    expect(await c.del("a")).toBe(false);
    expect(await c.get("a")).toBeNull();
    await c.set("a", { n: 2 });
    expect(await c.getdel<{ n: number }>("a")).toEqual({ n: 2 });
    expect(await c.getdel("a")).toBeNull();
    expect(await c.get("a")).toBeNull();
    await c.set("g", "v");
    expect(
      await c.batch([op.getdel<string>("g"), op.getdel("g"), op.get("g")]),
    ).toEqual(["v", null, null]);
    c.close();
    expect(c.isOpen).toBe(false);
  });

  test("a batch answers every op in order", async () => {
    const c = await connect(server);
    const [, , a, b, missing] = await c.batch([
      op.set("a", "1"),
      op.set("b", [0, 1, 2]),
      op.get("a"),
      op.get("b"),
      op.get("c"),
    ]);
    expect(a).toBe("1");
    expect(b).toEqual([0, 1, 2]);
    expect(missing).toBeNull();
    expect(await c.batch([op.del("a"), op.del("zz")])).toEqual([true, false]);
    expect(await c.batch([op.get("a"), op.get("b")])).toEqual([
      null,
      [0, 1, 2],
    ]);
    const [n, str, none] = await c.batch([
      op.get<number>("n"),
      op.get<string>("s"),
      op.get<User>("nope"),
    ]);
    expect(n).toBeNull();
    await c.batch([op.set("n", 5), op.set("s", "five")]);
    const [n2, str2] = await c.batch([
      op.get<number>("n"),
      op.get<string>("s"),
    ]);
    expect(n2).toBe(5);
    expect(str2).toBe("five");
    expect(str).toBeNull();
    expect(none).toBeNull();
    // A later op sees an earlier one: set, get, del, get of one key.
    expect(
      await c.batch([
        op.set("seq", 1),
        op.get<number>("seq"),
        op.del("seq"),
        op.get<number>("seq"),
      ]),
    ).toEqual([undefined, 1, true, null]);
    c.close();
  });

  test("a ttl expires the entry, alone and in a batch", async () => {
    const c = await connect(server);
    await c.set("ttl:short", 1, { ttl: 150 });
    await c.set("ttl:long", 2, { ttl: 3_600_000 });
    await c.set("ttl:none", 3);
    const [, , seen] = await c.batch([
      op.set("ttl:batch", "x", { ttl: 150 }),
      op.set("ttl:batch-none", "y"),
      op.get<string>("ttl:batch"),
    ]);
    expect(seen).toBe("x");
    expect(await c.get<number>("ttl:short")).toBe(1);
    // Wide margins: a loaded runner can stall timers.
    await Bun.sleep(400);
    expect(
      await c.batch([
        op.get("ttl:short"),
        op.get<number>("ttl:long"),
        op.get<number>("ttl:none"),
        op.get("ttl:batch"),
        op.get<string>("ttl:batch-none"),
      ]),
    ).toEqual([null, 2, 3, null, "y"]);
    expect(await c.del("ttl:short")).toBe(false);
    expect(() => op.set("k", 1, { ttl: -5 })).toThrow(RangeError);
    await expect(c.set("k", 1, { ttl: Number.NaN })).rejects.toThrow(
      RangeError,
    );
    c.close();
  });

  test("early refresh misses some reads near the deadline, alone and in a batch", async () => {
    const c = await connect(server);
    const hour = 3_600_000;
    await c.set("xf:far", 1, { ttl: hour, early: 10 });
    // Every read is well within a window of the deadline: most miss.
    await c.set("xf:near", 2, { ttl: hour / 1000, early: hour });
    await c.batch([op.set("xf:batch", 3, { ttl: hour / 1000, early: hour })]);
    const hits = async (read: () => Promise<unknown>) =>
      (await Promise.all(Array.from({ length: 50 }, read))).filter(
        (v) => v !== null,
      ).length;
    expect(await hits(() => c.get("xf:far"))).toBe(50);
    expect(await hits(() => c.get("xf:near"))).toBeLessThan(25);
    const batched = await hits(async () => {
      const [v] = await c.batch([op.get("xf:batch")]);
      return v;
    });
    expect(batched).toBeLessThan(25);
    // A window without a TTL does not type-check; forced, it throws.
    // @ts-expect-error early needs a ttl
    expect(() => op.set("k", 1, { early: 5 })).toThrow(RangeError);
    const forced = { early: 5 } as unknown as { ttl: number };
    await expect(c.set("k", 1, forced)).rejects.toThrow(RangeError);
    const notToken = { lease: 5 } as unknown as { lease: bigint };
    await expect(c.set("k", 1, notToken)).rejects.toThrow(TypeError);
    await expect(c.set("k", 1, { ttl: 100, early: -1 })).rejects.toThrow(
      RangeError,
    );
    c.close();
  });

  test("a batch built at runtime, of any length", async () => {
    const c = await connect(server);
    const keys = Array.from({ length: 20 }, (_, i) => `arr-${i}`);
    await c.batch(keys.map((k, i) => op.set(k, i)));
    expect(await c.batch(keys.map((k) => op.get<number>(k)))).toEqual(
      keys.map((_, i) => i),
    );
    expect(await c.batch([op.get("arr-0")])).toEqual([0]);
    expect(await c.batch([...keys, "zz"].map((k) => op.del(k)))).toEqual([
      ...keys.map(() => true),
      false,
    ]);
    expect(await c.batch(keys.map((k) => op.get(k)))).toEqual(
      keys.map(() => null),
    );
    expect(await c.batch([])).toEqual([]);
    c.close();
  });

  test("a refused op of a batch has the error in its place, and the others their results", async () => {
    // A 4 MiB server: the shard count follows the CPU count, but a value
    // bigger than the whole capacity fits no shard either way.
    const small = await startServer({ OXICACHE_CAPACITY: "4M" });
    try {
      const c = await connect(small);
      const huge = new Uint8Array(8 << 20);
      const [set, err, got] = await c.batch([
        op.set("ok", 1),
        op.set("huge", huge),
        op.get("ok"),
      ]);
      expect(err).toBeInstanceOf(StatusError);
      expect((err as unknown as StatusError).status).toBe(Status.TooLarge);
      expect((err as unknown as Error).message).toContain("item 1:");
      expect([set, got]).toEqual([undefined, 1]);
      await expect(c.set("huge", huge)).rejects.toBeInstanceOf(StatusError);
      // Too many ops never reach the wire.
      expect(() => c.batch(new Array(65537).fill(op.get("x")))).toThrow(
        RangeError,
      );
      c.close();
    } finally {
      await small.stop();
    }
  });

  test("objects of any shape round-trip", async () => {
    const c = await connect(server);
    const u: User = {
      id: 7,
      name: "alice",
      tags: ["x", "y"],
      joined: new Date("2026-01-02T03:04:05.678Z"),
      avatar: new Uint8Array([1, 2, 3]),
    };
    await c.set("user:7", u);
    const got = must(await c.get<User>("user:7"));
    expect(got.id).toBe(7);
    expect(got.name).toBe("alice");
    expect(got.tags).toEqual(["x", "y"]);
    expect(got.joined).toBeInstanceOf(Date);
    expect(got.joined.getTime()).toBe(u.joined.getTime());
    expect([...got.avatar]).toEqual([1, 2, 3]);
    c.close();
  });

  test("every primitive kind", async () => {
    const c = await connect(server);
    await c.batch([
      op.set("null", null),
      op.set("bool", false),
      op.set("int", -42),
      op.set("float", 3.25),
      op.set("bigint", 2n ** 62n),
      op.set("str", "ключ ✓"),
      op.set("bin", new Uint8Array([255, 0])),
      op.set("date", new Date(1234567890123)),
      op.set("arr", [1, "a", null]),
      op.set("obj", { nested: { deep: true } }),
    ]);
    const [n, b, i, f, bi, s, bin, d, arr, obj] = await c.batch([
      op.get("null"),
      op.get("bool"),
      op.get("int"),
      op.get("float"),
      op.get("bigint"),
      op.get("str"),
      op.get("bin"),
      op.get("date"),
      op.get("arr"),
      op.get("obj"),
    ]);
    expect(n).toBeNull();
    expect(b).toBe(false);
    expect(i).toBe(-42);
    expect(f).toBe(3.25);
    expect(bi).toBe(2n ** 62n);
    expect(s).toBe("ключ ✓");
    expect([...(bin as Uint8Array)]).toEqual([255, 0]);
    expect((d as Date).getTime()).toBe(1234567890123);
    expect(arr).toEqual([1, "a", null]);
    expect(obj).toEqual({ nested: { deep: true } });
    c.close();
  });

  test("binary keys and unicode string keys", async () => {
    const c = await connect(server);
    const key = new Uint8Array([0, 255, 1, 2]);
    await c.batch([
      op.set(key, "bin"),
      op.set("ключ", "значение"),
      op.set("", "empty key"),
    ]);
    expect(
      await c.batch([op.get(key), op.get("ключ"), op.get(""), op.get("ключ2")]),
    ).toEqual(["bin", "значение", "empty key", null]);
    c.close();
  });

  test("large values", async () => {
    const c = await connect(server);
    const big = new Uint8Array(4 << 20).fill(7);
    big[big.length - 1] = 9;
    await c.set("big", big);
    const got = must(await c.get<Uint8Array>("big"));
    expect(got.length).toBe(big.length);
    expect(Buffer.from(got).equals(Buffer.from(big))).toBe(true);
    const text = "y".repeat(1 << 20);
    await c.set("text", text);
    expect(await c.get<string>("text")).toBe(text);
    c.close();
  });

  test("calls made some microtasks apart go out in one write", async () => {
    const c = await connect(server);
    const write = spyOn(NetSocket.prototype, "write");
    try {
      // As callers do that one read has answered, each after awaits of its own.
      const late = (i: number) => {
        let before = Promise.resolve();
        for (let k = 0; k < i; k++) before = before.then(ignore);
        return before.then(() => c.get(`apart:${i}`));
      };
      await Promise.all(Array.from({ length: 16 }, (_, i) => late(i)));
      expect(write).toHaveBeenCalledTimes(1);
    } finally {
      write.mockRestore();
      c.close();
    }
  });

  test("answers held are not changed by later reads", async () => {
    const t = await dial(server);
    const value = (i: number) => new Uint8Array(100 + i).fill(i);
    await Promise.all(
      Array.from({ length: 200 }, (_, i) =>
        t.request(encodeSetFrame(`held:${i}`, value(i))),
      ),
    );
    const held: Uint8Array[] = [];
    for (let i = 0; i < 200; i += 20) {
      const some = Array.from({ length: 20 }, (_, j) =>
        t.request(encodeKeyFrame(Op.Get, `held:${i + j}`)),
      );
      for (const r of await Promise.all(some)) held.push(r.body);
    }
    expect(held).toEqual(Array.from({ length: 200 }, (_, i) => value(i)));
    t.close();
  });

  test("pipelined concurrent calls share one connection", async () => {
    const c = await connect(server);
    await Promise.all(
      Array.from({ length: 16 }, async (_, t) => {
        for (let i = 0; i < 50; i++) {
          const k = `t${t}-${i}`;
          // biome-ignore lint/performance/noAwaitInLoops: each task is deliberately sequential; the tasks run concurrently
          await c.set(k, { k, i });
          expect(await c.get<{ k: string; i: number }>(k)).toEqual({ k, i });
        }
      }),
    );
    // Many calls issued in one tick are coalesced into one write and
    // answered in order.
    const results = await Promise.all(
      Array.from({ length: 200 }, (_, i) =>
        c.get<{ k: string }>(`t${i % 16}-${i % 50}`),
      ),
    );
    for (const [i, r] of results.entries()) {
      expect(r?.k).toBe(`t${i % 16}-${i % 50}`);
    }
    c.close();
  });

  test("thousands of calls in one tick", async () => {
    const c = await connect(server);
    const keys = Array.from({ length: 5000 }, (_, i) => `many-${i}`);
    await Promise.all(keys.map((k, i) => c.set(k, i)));
    const got = await Promise.all(keys.map((k) => c.get<number>(k)));
    expect(got).toEqual(keys.map((_, i) => i));
    c.close();
  });

  test("ping round-trips", async () => {
    const transport = await dial(server);
    const c = await over(transport);
    await c.ping();
    await transport.ping();
    await c.set("p", 1);
    await Promise.all([c.ping(), c.ping()]);
    expect(await c.get<number>("p")).toBe(1);
    c.close();
    await expect(c.ping()).rejects.toBeInstanceOf(ClosedError);
  });

  test("closed connection rejects in-flight and later calls", async () => {
    const c = await connect(server);
    const inflight = c.get("x");
    c.close();
    await expect(inflight).rejects.toBeInstanceOf(ClosedError);
    await expect(c.get("x")).rejects.toBeInstanceOf(ClosedError);
    await expect(
      over(tcp({ host: "127.0.0.1", port: 1, token: "any" })),
    ).rejects.toBeDefined();
  });
});

test("a server that exits before listening is reported", async () => {
  // An invalid variable makes the server exit before it binds.
  await expect(startServer({ OXICACHE_CAPACITY: "1X" })).rejects.toThrow(
    "server exited before listening",
  );
});

describe("token auth", () => {
  let server: TestServer;
  beforeAll(async () => {
    server = await startServer({ OXICACHE_TOKEN: "s3cret" });
  });
  afterAll(async () => {
    await server.stop();
  });

  test("wrong token", async () => {
    const err = await over(
      tcp({ host: "127.0.0.1", port: server.port, token: "s3cre" }),
    ).catch((e) => e);
    expect(err).toBeInstanceOf(StatusError);
    expect((err as StatusError).status).toBe(Status.Unauthorized);
  });

  test("right token works", async () => {
    const c = await over(
      tcp({ host: "127.0.0.1", port: server.port, token: "s3cret" }),
    );
    await c.set("a", 1);
    expect(await c.get<number>("a")).toBe(1);
    expect(await c.del("a")).toBe(true);
    c.close();
  });
});

describe("who the server is", () => {
  test("one that does not say is refused", async () => {
    const fake = fakeServer((s) => s.write(ok));
    try {
      const err = await dial(fake).catch((e) => e);
      expect(err).toBeInstanceOf(IdentityError);
      expect((err as Error).message).toContain("does not say who it is");
    } finally {
      fake.stop();
    }
  });

  test("a call for another one is not sent, and goes in its turn", async () => {
    // Each connection reaches another server: "a" plus the ordinal.
    const seen: number[] = [];
    const fake = fakeServer((s, n, f) => {
      if (f.status !== Op.Auth) {
        seen.push(f.status);
        if (n === 0) s.end();
        else s.write(ok);
        return;
      }
      const who = hello.slice();
      who[18] = 0x61 + n;
      s.write(who);
    });
    try {
      const t = await dial(fake);
      expect(t.identity?.name).toBe("a");
      const to = { name: "a", zone: "a" };
      await expect(
        t.request(encodeRawFrame(Op.Del, new Uint8Array(1)), to),
      ).rejects.toBeInstanceOf(ClosedError);
      const answers = await Promise.allSettled([
        t.request(encodeRawFrame(Op.Set, new Uint8Array(1)), to),
        t.request(encodeRawFrame(Op.Persist, new Uint8Array(1))),
        t.request(encodeRawFrame(Op.Get, new Uint8Array(1)), {
          name: "b",
          zone: "a",
        }),
      ]);
      expect(answers.map((a) => a.status)).toEqual([
        "rejected",
        "fulfilled",
        "fulfilled",
      ]);
      expect((answers[0] as PromiseRejectedResult).reason).toBeInstanceOf(
        MovedError,
      );
      expect(seen).toEqual([Op.Del, Op.Persist, Op.Get]);
      expect(t.identity?.name).toBe("b");
      t.close();
    } finally {
      fake.stop();
    }
  });
});

describe("a server that does not speak the protocol", () => {
  test("is hung up on for a frame nobody asked for, and connected to again", async () => {
    // Connection 0 answers its first write with a stray frame in the same one.
    const fake = fakeServer((s, n, f) => {
      if (n === 0 && f.status === Op.Set)
        s.write(new Uint8Array([...ok, ...ok]));
      else s.write(f.status === Op.Get ? oneValue : nothing(f));
    });
    try {
      const t = await dial(fake);
      const c = await over(t);
      await c.set("a", 1);
      await until(() => !t.isOpen);
      expect(await c.get<number>("a")).toBe(1);
      expect(fake.accepts).toBe(2);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("fails the call it did so for, and no other", async () => {
    const fake = fakeServer((s, n, f) => {
      if (f.status === Op.Auth) s.write(hello);
      else s.write(n === 0 ? frame(9) : oneValue);
    });
    try {
      const c = await over(dial(fake));
      const [first, second] = await Promise.allSettled([
        c.get<number>("a"),
        c.get<number>("a"),
      ]);
      const err = first.status === "rejected" && first.reason;
      expect(err).toBeInstanceOf(DecodeError);
      expect((err as Error).message).toBe("invalid status byte 9");
      // One that has done nothing is sent again.
      expect(second.status === "fulfilled" && second.value).toBe(1);
      expect(fake.accepts).toBe(2);
      c.close();
    } finally {
      fake.stop();
    }
  });
});

describe("reconnect", () => {
  test("a server restart is repaired by the next call", async () => {
    let server = await startServer();
    const t = await dial(server);
    const c = await over(t);
    await c.set("k", 1);
    await server.stop();
    // Down: the call fails with the connection error, not a status.
    const err = await c.get("k").catch((e) => e);
    expect(err).toBeInstanceOf(Error);
    expect(err).not.toBeInstanceOf(StatusError);
    expect(t.isOpen).toBe(false);
    server = await startServer({}, server.port);
    try {
      // Back: the next call reconnects (the cache is new, so the key is gone).
      expect(await c.get("k")).toBeNull();
      await c.set("k", 2);
      expect(await c.get<number>("k")).toBe(2);
      expect(t.reconnects).toBe(1);
      expect(t.isOpen).toBe(true);
      c.close();
    } finally {
      await server.stop();
    }
  });

  test("in-flight calls are retried once", async () => {
    // Connection 0 hangs up on the first GET; every later one answers it.
    const fake = fakeServer((s, n, f) => {
      if (f.status === Op.Auth) s.write(hello);
      else if (n === 0) s.end();
      else s.write(oneValue);
    });
    try {
      const t = await dial(fake);
      const c = await over(t);
      // Two calls lost together share the one reconnect.
      expect(await Promise.all([c.get("a"), c.get("b")])).toEqual([1, 1]);
      expect(fake.accepts).toBe(2);
      expect(t.reconnects).toBe(1);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("writes that may have been applied are not repeated", async () => {
    // Connection 0 hangs up on the first request; every later one answers.
    const fake = fakeServer((s, n, f) => {
      if (f.status === Op.Auth) s.write(hello);
      else if (n === 0) s.end();
      else s.write(oneValue);
    });
    try {
      const c = await connect(fake);
      // A repeated INCR would count twice.
      await expect(c.incr("a")).rejects.toBeInstanceOf(ClosedError);
      expect(fake.accepts).toBe(1);
      // The next call reconnects as usual.
      expect(await c.get<number>("a")).toBe(1);
      expect(fake.accepts).toBe(2);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("a take that may have been applied is not repeated", async () => {
    const fake = fakeServer((s, _n, f) => {
      if (f.status === Op.Auth) s.write(hello);
      else s.end();
    });
    try {
      const c = await connect(fake);
      const bucket = { key: "k", capacity: 1, refillEveryMs: 1000 };
      await expect(c.takeTokens([bucket])).rejects.toBeInstanceOf(ClosedError);
      expect(fake.accepts).toBe(1);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("a retried call is not retried again", async () => {
    // Every connection hangs up on its first request.
    const fake = fakeServer((s, _n, f) => {
      if (f.status === Op.Auth) s.write(hello);
      else s.end();
    });
    try {
      const t = await dial(fake);
      const c = await over(t);
      await expect(c.get("a")).rejects.toBeInstanceOf(ClosedError);
      expect(fake.accepts).toBe(2);
      expect(t.reconnects).toBe(1);
      expect(t.isOpen).toBe(false);
    } finally {
      fake.stop();
    }
  });

  test("a batch of reads is sent again once", async () => {
    const reads = [op.get("a"), op.ttl("a")] as const;
    const once = ["Get", "Ttl"];
    const { fake, batches } = loses(1);
    const never = loses(Number.POSITIVE_INFINITY);
    try {
      const t = await dial(fake);
      const c = await over(t);
      expect(await c.batch(reads)).toEqual([null, null]);
      expect(batches).toEqual([once, once]);
      expect([fake.accepts, t.reconnects]).toEqual([2, 1]);
      c.close();

      const d = await connect(never.fake);
      await expect(d.batch(reads)).rejects.toBeInstanceOf(ClosedError);
      expect(never.batches).toEqual([once, once]);
      d.close();
    } finally {
      fake.stop();
      never.fake.stop();
    }
  });

  test("but not to a server that fell silent", async () => {
    const { fake, batches } = loses(1, ignore);
    try {
      const c = await connect(fake, { silenceMs: 100 });
      const lost = c.batch([op.get("a"), op.ttl("a")]);
      await expect(lost).rejects.toBeInstanceOf(ClosedError);
      expect(batches).toEqual([["Get", "Ttl"]]);
      expect(fake.accepts).toBe(1);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("nor is one with anything else in it, which may have been done", async () => {
    const get = encodeKeyFrame(Op.Get, "k");
    const ops = Object.values(Op).filter((o) => typeof o === "number");
    expect(ops.length).toBeGreaterThan(15);
    for (const o of ops) {
      const { fake, batches } = loses(1);
      const all = [get, encodeRawFrame(o, EMPTY), get];
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      const t = await dial(fake);
      try {
        const answer = await t.request(encodeBatchOf(all)).catch((e) => e);
        const isRead = o === Op.Get || o === Op.Ttl;
        expect([Op[o], batches.length]).toEqual([Op[o], isRead ? 2 : 1]);
        expect(answer instanceof ClosedError).toBe(!isRead);
      } finally {
        t.close();
        fake.stop();
      }
    }
  });

  test("nor is what is no batch", async () => {
    let batches = 0;
    const fake = fakeServer((s, _n, f) => {
      if (f.status === Op.Auth) s.write(hello);
      else {
        batches++;
        s.end();
      }
    });
    try {
      const t = await dial(fake);
      const whole = encodeBatchOf([encodeKeyFrame(Op.Get, "k")]).subarray(5);
      const cut = encodeRawFrame(Op.Batch, whole.subarray(0, -1));
      await expect(t.request(cut)).rejects.toBeInstanceOf(ClosedError);
      expect([batches, fake.accepts]).toEqual([1, 1]);
      t.close();
    } finally {
      fake.stop();
    }
  });

  test("a server's share of a batch is one by itself", async () => {
    // That of the server that is lost is all reads here.
    const lost = loses(1);
    const stays = loses(0, ignore, iAm("s"));
    try {
      const c = await cluster({
        servers: ["lost:1", "stays:1"],
        open: (host) => dial((host === "lost" ? lost : stays).fake),
      });
      const items = [op.get(keyOn(c, "n")), op.del(keyOn(c, "s"))] as const;
      expect(await c.batch(items)).toEqual([null, false]);
      expect(lost.batches).toEqual([["Get"], ["Get"]]);
      expect(stays.batches).toEqual([["Del"]]);
      c.close();
    } finally {
      lost.fake.stop();
      stays.fake.stop();
    }
  });

  test("a refused token is tried again", async () => {
    // Connection 0 hangs up on the first GET, and the next two are refused.
    const unauthorized = frame(Status.Unauthorized, [...Buffer.from("nope")]);
    const fake = fakeServer((s, n, f) => {
      if (n === 1 || n === 2) s.write(unauthorized);
      else if (f.status === Op.Auth) s.write(hello);
      else if (n === 0) s.end();
      else s.write(oneValue);
    });
    try {
      const c = await over(dial(fake));
      const t0 = performance.now();
      for (const _ of [1, 2]) {
        // biome-ignore lint/performance/noAwaitInLoops: the attempts are sequential by design
        const err = await c.get("a").catch((e) => e);
        expect(err).toBeInstanceOf(StatusError);
        expect((err as StatusError).status).toBe(Status.Unauthorized);
      }
      // As after any attempt that failed, not at once.
      expect(performance.now() - t0).toBeGreaterThanOrEqual(100);
      expect(await c.get<number>("a")).toBe(1);
      expect(fake.accepts).toBe(4);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("status errors do not reconnect", async () => {
    let requests = 0;
    const fake = fakeServer((s, _n, f) => {
      if (f.status === Op.Auth) s.write(hello);
      else if (requests++ === 0)
        s.write(frame(Status.BadRequest, [...Buffer.from("bad")]));
      else s.write(oneValue);
    });
    try {
      const t = await dial(fake);
      const c = await over(t);
      const err = await c.get("a").catch((e) => e);
      expect(err).toBeInstanceOf(StatusError);
      expect((err as StatusError).status).toBe(Status.BadRequest);
      expect(await c.get<number>("a")).toBe(1);
      expect(fake.accepts).toBe(1);
      expect(t.reconnects).toBe(0);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("close during a reconnect is final", async () => {
    // Connection 0 hangs up on the first GET; connection 1 takes its time
    // to answer AUTH, so the transport can be closed while it waits.
    const fake = fakeServer((s, n, f) => {
      if (n === 0) {
        if (f.status === Op.Auth) s.write(hello);
        else s.end();
      } else {
        setTimeout(() => s.write(hello), 100);
      }
    });
    try {
      const t = await dial(fake);
      const c = await over(t);
      const inflight = c.get("a");
      await until(() => !t.isOpen);
      c.close();
      await expect(inflight).rejects.toBeInstanceOf(ClosedError);
      await Bun.sleep(150);
      expect(fake.accepts).toBe(2);
      expect(t.isOpen).toBe(false);
      await expect(c.get("a")).rejects.toBeInstanceOf(ClosedError);
      expect(fake.accepts).toBe(2);
    } finally {
      fake.stop();
    }
  });

  test("close during a reconnect that never authenticates is final, at once", async () => {
    // Connection 0 hangs up on the first GET; connection 1 never answers
    // AUTH, so only close() can end the attempt.
    let closed = 0;
    const fake = fakeServer((s, n, f) => {
      if (n === 0) {
        if (f.status === Op.Auth) s.write(hello);
        else s.end();
      }
    });
    try {
      const c = await connect(fake);
      const inflight = c.get("a").finally(() => closed++);
      await until(() => fake.accepts === 2);
      await Bun.sleep(20);
      expect(closed).toBe(0);
      const t0 = Date.now();
      c.close();
      await expect(inflight).rejects.toBeInstanceOf(ClosedError);
      expect(Date.now() - t0).toBeLessThan(100);
      await expect(c.get("a")).rejects.toBeInstanceOf(ClosedError);
      expect(fake.accepts).toBe(2);
    } finally {
      fake.stop();
    }
  });

  test("close before the first connection authenticates is final, at once", async () => {
    let closed = 0;
    const mute = createServer((s) => {
      s.on("data", ignore).on("close", () => closed++);
    });
    await new Promise<void>((r) => mute.listen(0, "127.0.0.1", r));
    const at = { ...(mute.address() as { port: number }), host: "127.0.0.1" };
    try {
      // In the TCP connect, in the TLS handshake, and in AUTH.
      const waits = [0, 20, 20];
      for (const [i, tls] of [false, true, false].entries()) {
        const t0 = performance.now();
        const opening = tcp({ host: at.host, port: at.port, token: "t", tls });
        // biome-ignore lint/performance/noAwaitInLoops: one after another
        await Bun.sleep(must(waits[i]));
        opening.close();
        await expect(opening).rejects.toBeInstanceOf(ClosedError);
        expect(performance.now() - t0).toBeLessThan(1000);
      }
      await until(() => closed >= 2);
    } finally {
      mute.close();
    }
  });

  test("a connect is not late for this process being busy", async () => {
    const server = await startServer();
    try {
      const opening = dial(server, { connectTimeoutMs: 400 });
      Bun.sleepSync(600);
      (await opening).close();
    } finally {
      await server.stop();
    }
  });

  test("a connection that falls silent is lost", async () => {
    // Connection 0 answers the first GET a byte at a time, slower than the
    // limit, and nothing after that. Connection 1 is not even greeted.
    let gets = 0;
    const fake = fakeServer((s, n, f) => {
      if (n > 0) return;
      if (f.status === Op.Auth) s.write(hello);
      else if (f.status === Op.Get && gets++ === 0) {
        for (const [i, byte] of oneValue.entries())
          setTimeout(() => s.write(new Uint8Array([byte])), 100 * (i + 1));
      }
    });
    try {
      const t = await dial(fake, { silenceMs: 200 });
      const c = await over(t);
      expect(await c.get<number>("slow")).toBe(1);
      await Bun.sleep(500);
      expect(t.reconnects).toBe(0); // nobody waited
      const t0 = Date.now();
      const [set, get] = await Promise.allSettled([c.set("k", 1), c.get("k")]);
      // The write may have been applied, so its key is deleted: that finds
      // connection 1. The read is not to wait there for as long once more.
      expect(set.status === "rejected" && set.reason).toBeInstanceOf(
        ClosedError,
      );
      expect(get.status).toBe("rejected");
      expect(fake.accepts).toBe(2);
      const took = Date.now() - t0;
      expect(took).toBeGreaterThanOrEqual(400);
      expect(took).toBeLessThan(1600);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("a read is not sent again to a server that fell silent", async () => {
    // It would be waited for as long once more. Every connection is greeted,
    // and then left alone.
    let gets = 0;
    const fake = fakeServer((s, _n, f) => {
      if (f.status === Op.Auth) s.write(hello);
      else gets++;
    });
    try {
      const t = await dial(fake, { silenceMs: 100 });
      const err = await t.request(encodeKeyFrame(Op.Get, "k")).catch((e) => e);
      expect(err).toBeInstanceOf(ClosedError);
      expect(String((err as Error).cause)).toContain("nothing for 100 ms");
      expect([gets, fake.accepts]).toEqual([1, 1]);
      t.close();
    } finally {
      fake.stop();
    }
  });

  test("nor if the socket says that it is closed while it is being reset", async () => {
    // As Node's does under TLS. The read would be sent again then.
    const reset = spyOn(NetSocket.prototype, "resetAndDestroy");
    reset.mockImplementation(function (this: NetSocket) {
      this.emit("close", false);
      return this.destroy();
    });
    const fake = fakeServer((s, _n, f) => {
      if (f.status === Op.Auth) s.write(hello);
    });
    try {
      const t = await dial(fake, { silenceMs: 100 });
      const err = await t.request(encodeKeyFrame(Op.Get, "k")).catch((e) => e);
      expect(reset).toHaveBeenCalledTimes(1);
      expect(String((err as Error).cause)).toContain("nothing for 100 ms");
      expect(fake.accepts).toBe(1);
      t.close();
    } finally {
      reset.mockRestore();
      fake.stop();
    }
  });

  test("a large request is given longer to be answered", async () => {
    const fake = fakeServer((s, _n, f) => {
      const late = f.status === Op.Set ? 500 : 0;
      setTimeout(
        () => s.write(f.status === Op.Auth ? hello : nothing(f)),
        late,
      );
    });
    try {
      const t = await dial(fake, { silenceMs: 100 });
      const c = await over(t);
      await c.set("k", "v".repeat(256 * 1024)).catch(() => null);
      expect(t.isOpen).toBe(true);
      await expect(c.set("k", "v")).rejects.toBeInstanceOf(ClosedError);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("a link authenticated just as close() comes is hung up", async () => {
    // Connection 1 answers AUTH late; close() runs in the same turn as that
    // answer, after AUTH has resolved but before the reconnect takes the link.
    const fake = fakeServer((s, n, f) => {
      if (n === 0 && f.status !== Op.Auth) s.end();
      else setTimeout(() => s.write(nothing(f)), n === 0 ? 0 : 50);
    });
    try {
      const t = await dial(fake);
      const c = await over(t);
      const inflight = c.get("a");
      await until(() => fake.accepts === 2);
      // White-box: the socket the reconnect is opening.
      const socket = must(
        (t as unknown as { connecting: NetSocket | null }).connecting,
      );
      socket.on("data", () => t.close());
      await expect(inflight).rejects.toBeInstanceOf(ClosedError);
      expect(t.isOpen).toBe(false);
      expect(t.reconnects).toBe(0);
    } finally {
      fake.stop();
    }
  });

  test("failed reconnects back off", async () => {
    const fake = fakeServer((s, _n, f) => s.write(nothing(f)));
    const t = await dial(fake);
    const c = await over(t);
    fake.stop(); // hangs up and stops listening
    // The first attempt is immediate and refused; each failure starts the
    // next backoff step (100 ms, then 200 ms). Each step's clock is anchored
    // before the failing call, so a loaded machine can only lengthen it.
    let before = performance.now();
    await expect(c.ping()).rejects.toThrow("ECONNREFUSED");
    for (const wait of [100, 200]) {
      const next = performance.now();
      // biome-ignore lint/performance/noAwaitInLoops: the waits are sequential by design
      await expect(c.ping()).rejects.toThrow("ECONNREFUSED");
      expect(performance.now() - before).toBeGreaterThanOrEqual(wait);
      before = next;
    }
    expect(t.isOpen).toBe(false);
  });

  test("close during the backoff wait is final, at once", async () => {
    const fake = fakeServer((s, _n, f) => s.write(nothing(f)));
    const c = await connect(fake);
    fake.stop();
    // Three refusals put the next wait at 400 ms; close() ends it early.
    for (let i = 0; i < 3; i++) {
      // biome-ignore lint/performance/noAwaitInLoops: the failures are sequential by design
      await expect(c.ping()).rejects.toThrow("ECONNREFUSED");
    }
    const t0 = Date.now();
    const waiting = c.ping();
    await Bun.sleep(10);
    c.close();
    await expect(waiting).rejects.toBeInstanceOf(ClosedError);
    expect(Date.now() - t0).toBeLessThan(200);
  });

  test("concurrent callers share one failed attempt", async () => {
    const fake = goesDown();
    try {
      const c = await connect(fake);
      // The in-flight call's retry is the first attempt (accept 1).
      await expect(c.get("a")).rejects.toBeInstanceOf(ClosedError);
      expect(fake.accepts).toBe(2);
      // Eight callers at once: one attempt, one backoff wait, one failure
      // reported to all of them.
      const t0 = Date.now();
      const results = await Promise.allSettled(
        Array.from({ length: 8 }, () => c.ping()),
      );
      for (const r of results) {
        expect(r.status).toBe("rejected");
        expect((r as PromiseRejectedResult).reason).toBeInstanceOf(ClosedError);
      }
      expect(Date.now() - t0).toBeLessThan(500);
      expect(fake.accepts).toBe(3);
    } finally {
      fake.stop();
    }
  });

  test("a call arriving during the backoff joins the attempt", async () => {
    const fake = goesDown();
    try {
      const c = await connect(fake);
      await expect(c.get("a")).rejects.toBeInstanceOf(ClosedError);
      // The next attempt is no sooner than 100 ms after that failure. A call
      // 20 ms into the wait neither fails fast nor connects on its own; it
      // fails with the attempt. The clock is anchored here, not after the
      // sleep, so a stretched sleep cannot shrink the asserted window.
      const failed = Date.now();
      expect(fake.accepts).toBe(2);
      const early = c.ping().catch((e) => e);
      await Bun.sleep(20);
      await expect(c.ping()).rejects.toBeInstanceOf(ClosedError);
      expect(Date.now() - failed).toBeGreaterThanOrEqual(90);
      expect(await early).toBeInstanceOf(ClosedError);
      expect(fake.accepts).toBe(3);
    } finally {
      fake.stop();
    }
  });
});

describe("the process", () => {
  /** Run `body`, with a transport `t` to `port`, in a process of its own; what
   * it printed. Not under a top-level await, which holds the process itself. */
  async function run(port: number, body: string): Promise<string> {
    const p = Bun.spawn(
      [
        process.execPath,
        "-e",
        `import { tcp } from ${JSON.stringify(TCP_SRC)};
         async function main() {
           const t = await tcp({ host: "127.0.0.1", port: ${port}, token: "t" });
           ${body}
         }
         main();`,
      ],
      { stdout: "pipe", stderr: "inherit", timeout: 10_000 },
    );
    const out = await new Response(p.stdout).text();
    expect(await p.exited).toBe(0);
    return out.trim();
  }

  test("does not end under a call that waits out the backoff", async () => {
    const fake = goesDown(true);
    try {
      const out = await run(
        fake.port,
        `for (let i = 0; i < 3; i++) await t.ping().catch(() => {});
         console.log("done");`,
      );
      expect(out).toBe("done");
    } finally {
      fake.stop();
    }
  });

  test("ends after close(), and the socket goes, though the server never hangs up", async () => {
    // Half open: the client's FIN is not answered by one.
    const sockets: NetSocket[] = [];
    const stuck = createServer({ allowHalfOpen: true }, (s) => {
      sockets.push(s);
      s.once("data", () => s.write(hello));
      s.on("error", ignore);
    });
    await new Promise<void>((r) => stuck.listen(0, "127.0.0.1", r));
    const { port } = stuck.address() as { port: number };
    try {
      const t0 = performance.now();
      expect(await run(port, 't.close(); console.log("closed");')).toBe(
        "closed",
      );
      expect(performance.now() - t0).toBeLessThan(5_000);

      const t = await tcp({ host: "127.0.0.1", port, token: "t" });
      t.close();
      // Writes to a socket that is gone fail; one that only hung up reads on.
      const s = must(sockets[1]);
      const poke = setInterval(() => s.write(ok), 50);
      await until(() => s.destroyed);
      clearInterval(poke);
    } finally {
      for (const s of sockets) s.destroy();
      stuck.close();
    }
  });
});

describe("setbacks", () => {
  test("one lost connection is one setback, and so is one failed attempt", async () => {
    const fake = goesDown();
    try {
      const t = await dial(fake);
      const c = await over(t);
      expect(t.setbacks).toBe(0);
      // Three writes lost with one connection, none of them repeated.
      const lost = await Promise.allSettled([
        c.incr("a"),
        c.incr("b"),
        c.incr("c"),
      ]);
      expect(lost.map((r) => r.status)).toEqual([
        "rejected",
        "rejected",
        "rejected",
      ]);
      expect(t.setbacks).toBe(1);
      // Four callers share one failed reconnect.
      const failed = await Promise.allSettled(
        Array.from({ length: 4 }, () => c.ping()),
      );
      expect(failed.every((r) => r.status === "rejected")).toBe(true);
      expect(fake.accepts).toBe(2);
      expect(t.setbacks).toBe(2);
      c.close();
    } finally {
      fake.stop();
    }
  });

  test("a cluster counts the calls one lost connection fails as one failure", async () => {
    // Connection 0 hangs up on the first write; every later connection
    // answers everything.
    const fake = fakeServer((s, n, f) => {
      if (n === 0 && f.status !== Op.Auth) s.end();
      else s.write(nothing(f));
    });
    try {
      const c = await cluster({
        servers: [`127.0.0.1:${fake.port}`],
        open: (host, port) => tcp({ host, port, token: "any" }),
      });
      // Five writes fail with one blip: below the default two failures.
      const lost = await Promise.allSettled(
        Array.from({ length: 5 }, (_, i) => c.del(`k${i}`)),
      );
      expect(lost.every((r) => r.status === "rejected")).toBe(true);
      expect(c.live()).toEqual(["n"]);
      // The server was fine all along: the next call reconnects to it.
      await c.set("k", 1);
      expect(fake.accepts).toBe(2);
      expect(c.live()).toEqual(["n"]);
      c.close();
    } finally {
      fake.stop();
    }
  });
});

describe("a unix socket", () => {
  let dir: string;
  let path: string;
  const start = () => startServer({ OXICACHE_UNIX_SOCKET: path });
  beforeAll(async () => {
    dir = await mkdtemp(join(tmpdir(), "oxicache-"));
    path = join(dir, "sock");
  });
  afterAll(() => rm(dir, { recursive: true }));

  test("is one more server of a cluster, and is connected to again", async () => {
    let near = await start();
    const far = await startServer();
    const c = await cluster({
      servers: [path, `127.0.0.1:${far.port}`],
      open: (host, port) => tcp({ host, port, token: "any" }),
    });
    const direct = await tcp({ host: path, port: 0, token: "any" });
    try {
      const keys = Array.from({ length: 64 }, (_, i) => `k${i}`);
      expect(new Set(keys.map((k) => c.nodeFor(k)))).toEqual(
        new Set([near.name, far.name]),
      );
      await Promise.all(keys.map((k) => c.set(k, k)));
      expect(await Promise.all(keys.map((k) => c.get<string>(k)))).toEqual(
        keys,
      );
      // More than a socket's buffer takes at once.
      const big = "x".repeat(4 << 20);
      await c.set("big", big);
      expect(await c.get<string>("big")).toBe(big);

      await near.stop();
      await until(() => !direct.isOpen);
      await expect(direct.ping()).rejects.toThrow();
      near = await start();
      await direct.ping();
      expect(direct.reconnects).toBe(1);
    } finally {
      direct.close();
      c.close();
      await Promise.all([near.stop(), far.stop()]);
    }
  });

  test("a server that stops is dropped at once, as its file is gone", async () => {
    const near = await start();
    const far = await startServer();
    const c = await cluster({
      servers: [path, `127.0.0.1:${far.port}`],
      open: (host, port) => tcp({ host, port, token: "any" }),
      failover: { failures: 100, retryMs: 60_000 },
    });
    try {
      const k = keyOn(c, near.name);
      await near.stop();
      await c.get(k).catch(ignore);
      expect(c.nodeFor(k)).toBe(far.name);
    } finally {
      c.close();
      await Promise.all([near.stop(), far.stop()]);
    }
  });

  test("is refused with TLS, and over http, also beside a server that is up", async () => {
    const far = await startServer();
    try {
      const tls = (host: string, port: number) =>
        tcp({ host, port, token: "any", tls: host === path });
      await expect(tls(path, 0)).rejects.toThrow("without TLS");
      await expect(
        cluster({ servers: [path, `127.0.0.1:${far.port}`], open: tls }),
      ).rejects.toThrow("without TLS");

      const open = (host: string, port: number) =>
        http({ host, port, token: "any" });
      expect(() => open(path, 0)).toThrow(RangeError);
      const { name, httpPort } = far;
      const servers = [
        { name: "near", addr: path },
        { name, addr: `127.0.0.1:${httpPort}` },
      ];
      const zones = [{ name: far.zone, servers }];
      await expect(cluster({ zones, open })).rejects.toThrow(RangeError);
    } finally {
      await far.stop();
    }
  });

  test("a connection that falls silent is lost", async () => {
    const silent = join(dir, "silent");
    const l = createServer((s) => {
      s.once("data", () => s.write(hello)).on("error", ignore);
    });
    await new Promise<void>((r) => l.listen(silent, r));
    const t = await tcp({ host: silent, port: 0, token: "any", silenceMs: 50 });
    // Node throws, in a timer, when asked to reset one; Bun does not.
    const reset = spyOn(NetSocket.prototype, "resetAndDestroy");
    try {
      await expect(t.request(encodeSetFrame("k", oneValue))).rejects.toThrow(
        ClosedError,
      );
      expect(t.isOpen).toBe(false);
      expect(reset).not.toHaveBeenCalled();
    } finally {
      reset.mockRestore();
      t.close();
      l.close();
    }
  });
});

describe("keepalive", () => {
  test("what cannot be a host or a port is refused before connecting", async () => {
    for (const [host, port] of [
      ["", 1],
      ["[::1]", 1],
      ["cache", 65536],
    ] as const) {
      // biome-ignore lint/performance/noAwaitInLoops: one refusal at a time
      await expect(tcp({ host, port, token: "any" })).rejects.toThrow(
        RangeError,
      );
    }
  });

  test("keepaliveMs, connectTimeoutMs and silenceMs must be positive", async () => {
    await Promise.all(
      [0, -1, Number.NaN, Number.POSITIVE_INFINITY, 2147483648].flatMap(
        (ms) => [
          expect(
            tcp({ host: "127.0.0.1", port: 1, token: "any", keepaliveMs: ms }),
          ).rejects.toThrow(RangeError),
          expect(
            tcp({
              host: "127.0.0.1",
              port: 1,
              token: "any",
              connectTimeoutMs: ms,
            }),
          ).rejects.toThrow(RangeError),
          expect(
            tcp({ host: "127.0.0.1", port: 1, token: "any", silenceMs: ms }),
          ).rejects.toThrow(RangeError),
        ],
      ),
    );
  });

  test("a quiet connection outlives the server idle timeout", async () => {
    const server = await startServer({ OXICACHE_IDLE_TIMEOUT: "1" });
    try {
      // Pinging every 300 ms keeps the connection open across 1.5 s of
      // silence; with the default 100 s interval the other client loses its
      // connection, proving the pings did the work ...
      const quietT = await dial(server, { keepaliveMs: 300 });
      const silentT = await dial(server);
      const quiet = await over(quietT);
      const silent = await over(silentT);
      await quiet.set("k", 1);
      await silent.set("k", 1);
      await Bun.sleep(1500);
      expect(await quiet.get<number>("k")).toBe(1);
      expect(silentT.isOpen).toBe(false);
      // ... and the next call on it reconnects without being told.
      expect(await silent.get<number>("k")).toBe(1);
      expect(silentT.isOpen).toBe(true);
      expect(quietT.reconnects).toBe(0);
      expect(silentT.reconnects).toBe(1);
      quiet.close();
      silent.close();
    } finally {
      await server.stop();
    }
  });

  test("PING frames are sent after keepaliveMs without a write", async () => {
    const ops: number[] = [];
    const fake = Bun.listen({
      hostname: "127.0.0.1",
      port: 0,
      socket: {
        data(s, chunk) {
          // A chunk may carry several frames; walk them by header length.
          let buf = chunk;
          while (buf.length >= 5) {
            ops.push(must(buf[0]));
            const len = new DataView(buf.buffer, buf.byteOffset).getUint32(
              1,
              true,
            );
            buf = buf.subarray(5 + len);
            s.write(ops.length === 1 ? hello : ok);
          }
        },
      },
    });
    try {
      const c = await over(dial(fake, { keepaliveMs: 100 }));
      await Bun.sleep(400);
      expect(ops[0]).toBe(Op.Auth);
      expect(ops.filter((op) => op === Op.Ping).length).toBeGreaterThanOrEqual(
        2,
      );
      expect(c.isOpen).toBe(true);
      // A call re-arms the clock: no PING follows it within the interval.
      await c.set("a", 1);
      const before = ops.length;
      await Bun.sleep(25);
      expect(ops.length).toBe(before);
      c.close();
      const after = ops.length;
      await Bun.sleep(250);
      expect(ops.length).toBe(after); // closing stops the heartbeat
    } finally {
      fake.stop(true);
    }
  });

  test("a heartbeat the server does not answer is not an error", async () => {
    // Hang up on the PING after the one the client starts with; answer
    // everything after the reconnect.
    let pings = 0;
    const onFrame = (s: Conn, _n: number, f: Reply) => {
      if (f.status === Op.Ping && pings++ === 1) s.end();
      else s.write(f.status === Op.Get ? oneValue : nothing(f));
    };
    const fake = fakeServer(onFrame, ignore, true);
    try {
      const t = await dial(fake, { keepaliveMs: 20 });
      const c = await over(t);
      await Bun.sleep(150);
      // The failed ping is swallowed and does not reconnect by itself; the
      // next call does.
      expect(t.isOpen).toBe(false);
      expect(fake.accepts).toBe(1);
      expect(await c.get<number>("a")).toBe(1);
      expect(t.reconnects).toBe(1);
      c.close();
    } finally {
      fake.stop();
    }
  });
});

describe("tcp transport over tls", () => {
  let server: TestServer;
  beforeAll(async () => {
    server = await startServer({ OXICACHE_TLS_CERT: SERVER_PEM });
  });
  afterAll(async () => {
    await server.stop();
  });

  test("round trip with a private CA, reconnect repeats the handshake", async () => {
    const t = await dial(server, { tls: { ca: CA_PEM } });
    const c = await over(t);
    await c.set("t", "secure");
    expect(await c.get<string>("t")).toBe("secure");
    const port = server.port;
    await server.stop();
    server = await startServer({ OXICACHE_TLS_CERT: SERVER_PEM }, port);
    expect(await c.get("t")).toBeNull();
    expect(t.reconnects).toBe(1);
    c.close();
  });

  test("an untrusted certificate or a plain client is refused", async () => {
    await expect(dial(server, { tls: true })).rejects.toThrow();
    await expect(
      dial(server, { tls: { ca: CA_PEM, serverName: "example.com" } }),
    ).rejects.toThrow();
    // An IP name is checked against the certificate's IP SANs.
    await expect(
      dial(server, { tls: { ca: CA_PEM, serverName: "10.9.9.9" } }),
    ).rejects.toThrow("10.9.9.9 is not in the cert");
    const ip = await dial(server, {
      tls: { ca: CA_PEM, serverName: "127.0.0.1" },
    });
    ip.close();
    await expect(dial(server)).rejects.toThrow(ClosedError);
  });

  /** How the server's side sees a connection end that it said nothing on. */
  async function endOfSilence(to: number, tls: false | TlsOptions) {
    const link: { isMute: boolean; end: string } = { isMute: false, end: "" };
    const relay = createServer((s) => {
      const up = netConnect({ host: "127.0.0.1", port: to });
      s.on("data", (d) => link.isMute || up.write(d));
      up.on("data", (d) => s.write(d)).on("error", ignore);
      s.on("end", () => {
        link.end = "closed";
      });
      s.on("error", (e: NodeJS.ErrnoException) => {
        link.end = e.code ?? e.message;
      }).on("close", () => up.destroy());
    });
    await new Promise<void>((r) => relay.listen(0, "127.0.0.1", r));
    const { port } = relay.address() as { port: number };
    const at = { host: "127.0.0.1", port, token: "any" };
    const c = await over(await tcp({ ...at, tls, silenceMs: 100 }));
    try {
      await c.set("k", 1);
      link.isMute = true;
      await expect(c.incr("n")).rejects.toThrow(ClosedError);
      await until(() => link.end !== "");
      return link.end;
    } finally {
      c.close();
      relay.close();
    }
  }

  test("a silent connection is reset, so that nothing sent on it arrives late", async () => {
    const plain = await startServer();
    try {
      expect(await endOfSilence(plain.port, false)).toBe("ECONNRESET");
      expect(await endOfSilence(server.port, { ca: CA_PEM })).toBe(
        "ECONNRESET",
      );
    } finally {
      await plain.stop();
    }
  });

  test("a CA that cannot be read fails the connect", async () => {
    const ca = "-----BEGIN CERTIFICATE-----\nx";
    await expect(dial(server, { tls: { ca } })).rejects.toThrow();
  });

  test("a connect that never completes times out, and the reconnect backs off", async () => {
    // A relay: the first connection is passed through to the server, every
    // later one is accepted and left silent, so the TLS handshake never
    // completes, as with a host that drops packets.
    const relayed: NetSocket[] = [];
    let accepts = 0;
    const relay = createServer((s) => {
      relayed.push(s);
      if (accepts++ > 0) return;
      const up = netConnect({ host: "127.0.0.1", port: server.port });
      relayed.push(up);
      s.pipe(up).pipe(s);
      s.on("error", ignore).on("close", () => up.destroy());
      up.on("error", ignore).on("close", () => s.destroy());
    });
    await new Promise<void>((r) => relay.listen(0, "127.0.0.1", r));
    const { port } = relay.address() as { port: number };
    try {
      const t = await tcp({
        host: "127.0.0.1",
        port,
        token: "any",
        tls: { ca: CA_PEM },
        connectTimeoutMs: 100,
      });
      const c = await over(t);
      await c.set("k", 1);
      must(relayed[0]).destroy();
      await until(() => !t.isOpen);
      // The reconnect is immediate and times out...
      let t0 = Date.now();
      await expect(c.get("k")).rejects.toThrow("timed out after 100 ms");
      expect(Date.now() - t0).toBeGreaterThanOrEqual(90);
      expect(accepts).toBe(2);
      // ... and, being a failed attempt, the next one waits out a backoff
      // step before its own timeout.
      t0 = Date.now();
      const err = await c.get("k").catch((e) => e);
      expect((err as { code?: string }).code).toBe("ETIMEDOUT");
      expect(Date.now() - t0).toBeGreaterThanOrEqual(180);
      expect(accepts).toBe(3);
      c.close();
      // The first connect is bounded too.
      await expect(
        tcp({
          host: "127.0.0.1",
          port,
          token: "any",
          tls: { ca: CA_PEM },
          connectTimeoutMs: 50,
        }),
      ).rejects.toThrow("timed out");
    } finally {
      for (const s of relayed) s.destroy();
      relay.close();
    }
  });
});
