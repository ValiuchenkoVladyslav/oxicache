/**
 * A cluster whose servers are looked up: how the ring follows the answers,
 * over fake servers, and `dns` against a name server that answers what the
 * test tells it to.
 */
import { afterEach, beforeEach, describe, expect, spyOn, test } from "bun:test";
import { createSocket } from "node:dgram";
import { lookup } from "../src/discovery";
import { dns } from "../src/dns";
import {
  ClosedError,
  cluster,
  type Discovery,
  type Identity,
  NoZoneError,
  op,
  Status,
  type Transport,
} from "../src/index";
import { tcp } from "../src/transport/tcp";
import { Op, type Reply } from "../src/wire";
import { keyOn, must, until } from "./must";
import { startServer } from "./server";

const EMPTY = new Uint8Array(0);
const NO_SERVERS = /no servers/;
const REFRESH = /refreshMs/;
const REMOVE = /removeAfter/;
/** Node says ENODATA, Bun ENOTFOUND. */
const NO_DATA = /ENODATA|ENOTFOUND/;
const FAILED = /ESERVFAIL/;
const NO_V4 = /no IPv4 addresses any more/;
const CANCELLED = /ECANCELLED/;
/** Longer than any test: only a failure makes for a lookup. */
const NEVER = 3_600_000;

/** A server that has nothing cached. */
class Fake implements Transport {
  isOpen: boolean = true;
  fail: Error | null = null;
  /** While set, requests other than a PING wait for it. */
  hold: Promise<void> | null = null;
  readonly identity: Identity;

  constructor(name: string) {
    this.identity = { name, zone: "a", instance: "0", hasLog: true };
  }

  async request(frame: Uint8Array): Promise<Reply> {
    if (frame[0] !== Op.Ping && this.hold !== null) await this.hold;
    if (!this.isOpen) throw new ClosedError();
    if (this.fail !== null) throw this.fail;
    return { status: Status.NotFound, body: EMPTY };
  }

  async ping(): Promise<void> {
    await this.request(Uint8Array.of(Op.Ping));
  }

  close(): void {
    this.isOpen = false;
  }
}

/** Fake servers `a:1`, `b:1`, …, called by their address if not in `names`, each with the connections opened to it, and
 * a discovery that finds the ones in `found`. */
class World implements Discovery {
  found: string[];
  error: Error | null = null;
  lookups = 0;
  readonly errors: unknown[] = [];
  readonly opened = new Map<string, Fake[]>();
  /** Servers that refuse every connection. */
  readonly down = new Set<string>();
  /** Servers that never answer a connection. */
  readonly silent = new Set<string>();
  readonly names = new Map<string, string>();

  constructor(
    found: string[],
    readonly refreshMs = 5,
    readonly removeAfter = 3,
  ) {
    this.found = found;
  }

  readonly onError = (e: unknown) => {
    this.errors.push(e);
  };

  lookup(_signal?: AbortSignal): Promise<string[]> {
    this.lookups++;
    return this.error === null
      ? Promise.resolve(this.found)
      : Promise.reject(this.error);
  }

  readonly open = (host: string, port: number): Promise<Transport> => {
    const addr = `${host}:${port}`;
    if (this.down.has(addr)) return Promise.reject(new Error("refused"));
    if (this.silent.has(addr)) return Promise.withResolvers<never>().promise;
    const fake = new Fake(this.names.get(addr) ?? addr);
    this.opened.set(addr, [...(this.opened.get(addr) ?? []), fake]);
    return Promise.resolve(fake);
  };

  only(name: string): Fake {
    const all = must(this.opened.get(name));
    expect(all.length).toBe(1);
    return must(all[0]);
  }

  /** `n` lookups more, and what they changed. */
  async looks(n: number): Promise<void> {
    const target = this.lookups + n + 1;
    await until(() => this.lookups >= target);
  }
}

describe("a discovered cluster", () => {
  test("has the ring of the same servers listed", async () => {
    const w = new World(["b:1", "a:1", "b:1"], NEVER);
    const c = await cluster({ discover: w, open: w.open });
    const listed = await cluster({
      servers: ["a:1", "b:1"],
      open: w.open,
    });
    expect(c.live()).toEqual(["a:1", "b:1"]);
    for (let i = 0; i < 200; i++) {
      expect(c.nodeFor(`key:${i}`)).toBe(listed.nodeFor(`key:${i}`));
    }
    c.close();
  });

  test("a server joins at once and leaves after several answers", async () => {
    const w = new World(["a:1", "b:1"], 20);
    const c = await cluster({ discover: w, open: w.open });
    w.found = ["c:1", "a:1"];
    await until(() => c.live().length === 3);
    expect(c.live()).toEqual(["a:1", "b:1", "c:1"]);
    const joined = w.lookups;
    await until(() => c.live().length === 2);
    expect(w.lookups - joined).toBeGreaterThanOrEqual(1);
    expect(c.live()).toEqual(["a:1", "c:1"]);
    expect(w.only("b:1").isOpen).toBe(false);
    // The one that stayed was never reopened.
    expect(w.only("a:1").isOpen).toBe(true);
    c.close();
  });

  test("one answer without a server does not take it off", async () => {
    const w = new World(["a:1", "b:1"]);
    const c = await cluster({ discover: w, open: w.open });
    const answers = [["a:1"], ["a:1"], ["a:1", "b:1"]];
    let i = 0;
    w.lookup = () => {
      w.lookups++;
      return Promise.resolve(must(answers[i++ % 3]));
    };
    await w.looks(12);
    expect(c.live()).toEqual(["a:1", "b:1"]);
    expect(w.only("b:1").isOpen).toBe(true);
    c.close();
  });

  test("an empty answer or a failed lookup changes nothing", async () => {
    const w = new World(["a:1", "b:1"], 5, 1);
    const c = await cluster({ discover: w, open: w.open });
    w.found = [];
    await w.looks(3);
    expect(String(w.errors[0])).toMatch(NO_SERVERS);
    w.error = new Error("SERVFAIL");
    await w.looks(3);
    expect(w.errors.at(-1)).toBe(w.error);
    expect(c.live()).toEqual(["a:1", "b:1"]);
    w.error = null;
    w.found = ["a:1"];
    await until(() => c.live().length === 1);
    c.close();
  });

  test("a first lookup that fails or finds nothing rejects", async () => {
    const w = new World([]);
    await expect(cluster({ discover: w, open: w.open })).rejects.toThrow(
      NO_SERVERS,
    );
    w.error = new Error("SERVFAIL");
    await expect(cluster({ discover: w, open: w.open })).rejects.toBe(w.error);
    expect(w.opened.size).toBe(0);
  });

  test("a lookup that throws at once ends no process later", async () => {
    // As it is aborted when it would have taken too long.
    const abort = new AbortController();
    const unhandled: unknown[] = [];
    const note = (e: unknown) => unhandled.push(e);
    process.on("unhandledRejection", note);
    const w = new World([], NEVER);
    w.lookup = () => {
      throw new Error("no name");
    };
    await expect(lookup(w, abort, NEVER)).rejects.toThrow("no name");
    abort.abort();
    await Bun.sleep(1);
    process.off("unhandledRejection", note);
    expect(unhandled).toEqual([]);
  });

  test("numbers that would look up non-stop, or never remove, are refused", async () => {
    for (const ms of [0, -1, Number.NaN, 2 ** 31]) {
      const w = new World(["a:1"], ms);
      // biome-ignore lint/performance/noAwaitInLoops: one refusal at a time
      await expect(cluster({ discover: w, open: w.open })).rejects.toThrow(
        REFRESH,
      );
    }
    for (const n of [0, 1.5]) {
      const w = new World(["a:1"], 5, n);
      // biome-ignore lint/performance/noAwaitInLoops: one refusal at a time
      await expect(cluster({ discover: w, open: w.open })).rejects.toThrow(
        REMOVE,
      );
    }
  });

  test("a request under way finishes on a server that left", async () => {
    const w = new World(["a:1", "b:1"], 5, 1);
    const c = await cluster({ discover: w, open: w.open });
    const b = w.only("b:1");
    const { promise, resolve } = Promise.withResolvers<void>();
    b.hold = promise;
    const call = c.get(keyOn(c, "b:1"));
    w.found = ["a:1"];
    await until(() => c.live().length === 1);
    expect(b.isOpen).toBe(true);
    resolve();
    expect(await call).toBeNull();
    expect(b.isOpen).toBe(false);
    c.close();
  });

  test("a server that joins down or silent starts out of the ring", async () => {
    const w = new World(["a:1"]);
    const c = await cluster({ discover: w, open: w.open });
    w.down.add("b:1");
    w.silent.add("c:1");
    w.found = ["a:1", "b:1", "c:1"];
    const before = w.lookups;
    // The next lookup waits for the two to be tried.
    await until(() => w.lookups >= before + 2);
    expect(c.live()).toEqual(["a:1"]);
    expect(c.nodeFor("key")).toBe("a:1");
    c.close();
  });

  test("a zone of servers that were never heard of is not up", async () => {
    const w = new World(["a:1"], 5, 1);
    const c = await cluster({ discover: w, open: w.open });
    w.down.add("b:1");
    w.found = ["b:1"];
    await until(() => c.live().length === 0);
    expect(c.live()).toEqual([]);
    expect(c.nodeFor("k")).toBe("");
    const bucket = { key: "k", capacity: 1, refillEveryMs: 1 };
    for (const call of [
      () => c.get("k"),
      () => c.batch([op.get("k")]),
      () => c.takeTokens([bucket]),
    ]) {
      // biome-ignore lint/performance/noAwaitInLoops: one refusal at a time
      await expect(call()).rejects.toBeInstanceOf(NoZoneError);
    }
    w.found = ["a:1"];
    await until(() => c.live().length === 1);
    expect(await c.get("k")).toBeNull();
    c.close();
  });

  test("a failed server is looked up at once, however far the timer", async () => {
    const w = new World(["a:1", "b:1"], NEVER);
    const failover = { failures: 1, retryMs: NEVER };
    const c = await cluster({ discover: w, open: w.open, failover });
    w.only("a:1").fail = new ClosedError();
    w.found = ["b:1", "c:1"];
    await expect(c.get(keyOn(c, "a:1"))).rejects.toBeInstanceOf(ClosedError);
    await until(() => c.live().length === 2);
    expect(c.live()).toEqual(["b:1", "c:1"]);
    expect(w.lookups).toBe(2);
    c.close();
  }, 15_000);

  test("an onError that throws does not end the lookups", async () => {
    const w = new World(["a:1"]);
    const onError = () => {
      throw new Error("mine");
    };
    const c = await cluster({
      discover: { ...w, onError, lookup: () => w.lookup() },
      open: w.open,
    });
    const { warn } = console;
    const warned: unknown[] = [];
    console.warn = (...args) => warned.push(args);
    w.error = new Error("SERVFAIL");
    await w.looks(3);
    c.close();
    console.warn = warn;
    expect(warned.length).toBeGreaterThan(1);
  });

  test("close aborts a lookup under way", async () => {
    const w = new World(["a:1"]);
    const c = await cluster({ discover: w, open: w.open });
    let signal: AbortSignal | undefined;
    w.lookup = (s?: AbortSignal) => {
      signal = s;
      return Promise.withResolvers<never>().promise;
    };
    await until(() => signal !== undefined);
    expect(signal?.aborted).toBe(false);
    c.close();
    expect(signal?.aborted).toBe(true);
  });

  test("a lookup that never ends is not the last", async () => {
    const w = new World(["a:1"]);
    const c = await cluster({ discover: w, open: w.open });
    const signals: (AbortSignal | undefined)[] = [];
    const { setTimeout: real } = globalThis;
    const timers = spyOn(globalThis, "setTimeout").mockImplementation(((
      f: () => void,
      ms: number,
    ) => real(f, Math.min(ms, 20))) as typeof setTimeout);
    try {
      w.lookup = (s?: AbortSignal) => {
        signals.push(s);
        return Promise.withResolvers<never>().promise;
      };
      await until(() => signals.length > 1);
    } finally {
      timers.mockRestore();
    }
    expect(signals[0]?.aborted).toBe(true);
    expect((w.errors[0] as { code?: string }).code).toBe("ETIMEDOUT");
    expect(c.live()).toEqual(["a:1"]);
    c.close();
  });

  test("a server that moves is reconnected and keeps its keys", async () => {
    const w = new World(["a:1", "b:1"]);
    w.names.set("a:1", "n").set("c:1", "n");
    const c = await cluster({ discover: w, open: w.open });
    const key = keyOn(c, "n");
    w.only("a:1").fail = new ClosedError();
    w.found = ["c:1", "b:1"];
    await until(() => w.opened.has("c:1") && !w.only("a:1").isOpen);
    expect(new Set(c.live())).toEqual(new Set(["b:1", "n"]));
    expect(c.nodeFor(key)).toBe("n");
    expect(await c.get(key)).toBeNull();
    // An address that is none is no answer.
    w.found = ["b:1", "nowhere"];
    await until(() => w.errors.length > 0);
    expect(String(w.errors[0])).toContain("not host:port");
    expect(w.only("c:1").isOpen).toBe(true);
    c.close();
  });

  test("close ends the lookups, and closes servers off the ring too", async () => {
    const w = new World(["a:1", "b:1"], 5, 1);
    const c = await cluster({ discover: w, open: w.open });
    const b = w.only("b:1");
    b.hold = Promise.withResolvers<void>().promise;
    c.get(keyOn(c, "b:1")).catch(() => null);
    w.found = ["a:1"];
    await until(() => c.live().length === 1);
    c.close();
    expect(b.isOpen).toBe(false);
    const { lookups } = w;
    await Bun.sleep(50);
    expect(w.lookups).toBe(lookups);
  });
});

const SRV = 33;
const A = 1;
const AAAA = 28;
const SERVFAIL = 2;

/** SRV record data; nothing reads its priority and weight. */
function srv(port: number, target = "\x09LocalHost\0"): Buffer {
  const data = Buffer.from([0, 1, 0, 2, 0, 0]);
  data.writeUInt16BE(port, 4);
  return Buffer.concat([data, Buffer.from(target, "latin1")]);
}

/** A name server on loopback that has `records`, by type, for every name;
 * a number is the error it answers that type with. */
class NameServer {
  records = new Map<number, Buffer[] | number>();
  private readonly socket = createSocket("udp4");

  static async start(): Promise<NameServer> {
    const ns = new NameServer();
    ns.socket.on("message", (query, from) => {
      ns.socket.send(ns.answer(query), from.port, from.address);
    });
    await new Promise<void>((done) => {
      ns.socket.bind(0, "127.0.0.1", done);
    });
    return ns;
  }

  get nameservers(): string[] {
    return [`127.0.0.1:${this.socket.address().port}`];
  }

  close(): void {
    this.socket.close();
  }

  private answer(query: Buffer): Buffer {
    const end = query.indexOf(0, 12) + 5;
    const type = query.readUInt16BE(end - 4);
    const found = this.records.get(type) ?? [];
    const [code, data] = typeof found === "number" ? [found, []] : [0, found];
    const header = Buffer.from(query.subarray(0, 12));
    header.writeUInt16BE(0x8180 + code, 2);
    header.writeUInt16BE(data.length, 6);
    header.writeUInt32BE(0, 8);
    const records = data.map((d) => {
      // The question's name, the type, IN, an hour of TTL, the length.
      const r = Buffer.from("c00c0000000100000e100000", "hex");
      r.writeUInt16BE(type, 2);
      r.writeUInt16BE(d.length, 10);
      return Buffer.concat([r, d]);
    });
    return Buffer.concat([header, query.subarray(12, end), ...records]);
  }
}

describe("dns", () => {
  let ns: NameServer;

  beforeEach(async () => {
    ns = await NameServer.start();
  });

  afterEach(() => ns.close());

  test("SRV records are their targets and ports", async () => {
    // The last one's target is the root: no such service.
    ns.records.set(SRV, [srv(1), srv(2), srv(0, "\0")]);
    const d = dns({ srv: "_oxicache._tcp.x", nameservers: ns.nameservers });
    const found = await d.lookup();
    expect(new Set(found)).toEqual(new Set(["localhost:1", "localhost:2"]));
    expect([d.refreshMs, d.removeAfter]).toEqual([30_000, 3]);
  });

  test("a failed lookup is a warning, unless told otherwise", () => {
    const warn = spyOn(console, "warn").mockImplementation(() => undefined);
    const e = new Error("SERVFAIL");
    dns({ srv: "_oxicache._tcp.x" }).onError(e);
    expect(warn.mock.calls.map((c) => c.at(-1))).toEqual([e]);
    warn.mockRestore();
  });

  test("an SRV target that cannot be a host does not cost the others", async () => {
    const bad = ["\x03a b\0", "\x03a/b\0", "\x03a\xffb\0"];
    ns.records.set(SRV, [...bad.map((target) => srv(1, target)), srv(2)]);
    const d = dns({ srv: "_oxicache._tcp.x", nameservers: ns.nameservers });
    expect(await d.lookup()).toEqual(["localhost:2"]);
  });

  test("a host is its A records, or its AAAA records without any", async () => {
    const d = dns({ host: "x.test", port: 1, nameservers: ns.nameservers });
    const v6 = Buffer.from("20010db8000000000000000000000001", "hex");
    ns.records.set(AAAA, [v6]);
    expect(await d.lookup()).toEqual(["[2001:db8::1]:1"]);
    ns.records.set(A, [Buffer.from([10, 0, 0, 1])]);
    expect(await d.lookup()).toEqual(["10.0.0.1:1"]);
    // Not knowing whether there are A records is not having none.
    ns.records.set(A, SERVFAIL);
    await expect(d.lookup()).rejects.toThrow(FAILED);
    // Nor are all servers others by now for want of them.
    ns.records.delete(A);
    await expect(d.lookup()).rejects.toThrow(NO_V4);
    ns.records.set(A, [Buffer.from([10, 0, 0, 2])]);
    expect(await d.lookup()).toEqual(["10.0.0.2:1"]);
  });

  test("a host is looked up as the system does without nameservers", async () => {
    // Which is in the hosts file, and in no DNS.
    expect(await dns({ host: "localhost", port: 1 }).lookup()).toEqual([
      "127.0.0.1:1",
    ]);
  });

  test("every lookup asks anew, whatever the TTL", async () => {
    const d = dns({ srv: "_oxicache._tcp.x", nameservers: ns.nameservers });
    for (const port of [1, 2, 3]) {
      ns.records.set(SRV, [srv(port)]);
      // biome-ignore lint/performance/noAwaitInLoops: one after the other is the point
      const [found] = await d.lookup();
      expect(found?.endsWith(`:${port}`)).toBe(true);
    }
  });

  test("an aborted lookup rejects at once", async () => {
    // Nobody reads this socket, so nobody answers.
    const silent = createSocket("udp4");
    await new Promise<void>((done) => {
      silent.bind(0, "127.0.0.1", done);
    });
    const nameservers = [`127.0.0.1:${silent.address().port}`];
    const abort = new AbortController();
    const found = dns({ srv: "x.test", nameservers }).lookup(abort.signal);
    abort.abort();
    await expect(found).rejects.toThrow(CANCELLED);
    silent.close();
  });

  test("a cluster follows the records", async () => {
    const [a, b] = await Promise.all([startServer(), startServer()]);
    const discover = dns({
      srv: "_oxicache._tcp.cache.test",
      refreshMs: 20,
      nameservers: ns.nameservers,
      onError: () => null,
    });
    const open = (host: string, port: number) =>
      tcp({ host, port, token: "any" });
    try {
      await expect(cluster({ discover, open })).rejects.toThrow(NO_DATA);
      ns.records.set(SRV, [srv(a.port)]);
      const c = await cluster({ discover, open });
      expect(c.live()).toEqual([a.name]);
      ns.records.set(SRV, [srv(a.port), srv(b.port)]);
      await until(() => c.live().length === 2);
      const key = keyOn(c, b.name);
      await c.set(key, 7);
      ns.records.clear();
      await Bun.sleep(100);
      expect(await c.get<number>(key)).toBe(7);
      ns.records.set(SRV, [srv(b.port)]);
      await until(() => c.live().length === 1);
      expect(await c.get<number>(key)).toBe(7);
      c.close();
    } finally {
      await Promise.all([a.stop(), b.stop()]);
    }
  }, 60_000);
});
