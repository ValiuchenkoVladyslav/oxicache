/**
 * Which zone a client uses, and what happens when servers and zones fail. Over
 * fake servers for every step, and over real ones by both transports.
 */
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  type Mock,
  spyOn,
  test,
} from "bun:test";
import {
  type Client,
  ClosedError,
  type ClusterOptions,
  type ClusterZone,
  cluster,
  IdentityError,
  MovedError,
  NoRouteError,
  NoZoneError,
  Op,
  op,
  Status,
  StatusError,
} from "../src/index";
import { isSame } from "../src/transport";
import { http } from "../src/transport/http";
import { tcp } from "../src/transport/tcp";
import { DecodeError, type Reply } from "../src/wire";
import { Line } from "./line";
import { keyOn, must, until } from "./must";
import { connect, startServer, type TestServer } from "./server";
import { holding, NEVER, quick, World } from "./world";

const NO_ANSWER = /no server answered/;
const NAMED = /all named "n"/;
const NO_LOG = /no invalidation log/;
const NOT_IN_A = /b:1 is in zone "b" and not in "a"/;
const AT_LEAST_ONE = /at least one/;
const NOT_LISTED = /home zone "d" is not listed/;
const TWICE = /zone "a" is listed twice/;
const NO_LABEL = /"no zone" is not a name/;
const BY_NAME = /has to be listed in a zone/;
const ROUTE = /needs a route/;
/** How long home has to be up, in milliseconds. */
const HOME_AFTER = 100;
/** Asks often, and drops a server at once. */
const often = { failures: 1, retryMs: 1, homeAfterMs: HOME_AFTER };

/** A fake server in each of `zones`, called `a1`, `a2` and so on. */
function world(...zones: string[]): World {
  const w = new World();
  const counts = new Map<string, number>();
  for (const zone of zones) {
    const n = (counts.get(zone) ?? 0) + 1;
    counts.set(zone, n);
    w.add(`${zone}:${n}`, `${zone}${n}`);
  }
  return w;
}

/** Resolves once `c` is in `zone`, asking it something meanwhile. */
async function untilIn(c: Client, zone: string): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (c.zone !== zone) {
    if (Date.now() > deadline) throw new Error(`it is in ${c.zone}`);
    // biome-ignore lint/performance/noAwaitInLoops: polling is sequential by nature
    await c.get("k").catch(() => null);
    await Bun.sleep(1);
  }
}

/** A zone where `find` says, asked all the time; an address stays for good. */
function looked(name: string, find: () => string[]): ClusterZone {
  const discover = {
    lookup: async () => find(),
    refreshMs: 1,
    removeAfter: NEVER,
    onError: () => undefined,
  };
  return { name, discover };
}

/** What is logged, which is kept out of the tests' output. */
let logged: Mock<typeof console.error>;
beforeEach(() => {
  logged = spyOn(console, "error").mockImplementation(() => undefined);
});
afterEach(() => {
  logged.mockRestore();
});

/** A server's answer to a token that it does not take. */
const UNAUTHORIZED = new StatusError(Status.Unauthorized, "auth required");

/** Have the server at `addr` refuse every connection with `e`, or none. */
function refuse(w: World, addr: string, e: Error | null): void {
  const was = w.dress;
  w.dress = (at, t) => {
    if (at !== addr) return was(at, t);
    if (e !== null) throw e;
    return t;
  };
}

/** Fail with what `call` does. */
function failure(call: Promise<unknown>): Promise<unknown> {
  return call.then(
    () => null,
    (e) => e,
  );
}

describe("the zone in use", () => {
  test("is home, and no other is connected to", async () => {
    const w = world("a", "a", "b");
    const c = await w.zones();
    expect(c.zone).toBe("a");
    expect(c.live()).toEqual(["a1", "a2"]);
    await c.set("k", 1);
    await c.batch(Array.from({ length: 20 }, (_, i) => op.set(`k${i}`, i)));
    expect(await c.get("nothing")).toBeNull();
    expect(new Set(w.opened)).toEqual(new Set(["a:1", "a:2"]));
    c.close();
  });

  test("is the one given, the environment's, or the first", async () => {
    const w = world("a", "b", "c");
    const env = process.env.OXICACHE_ZONE;
    const zone = async (home?: string) => {
      const c = await w.zones(home === undefined ? {} : { home });
      c.close();
      return c.zone;
    };
    try {
      process.env.OXICACHE_ZONE = "b";
      expect(await zone()).toBe("b");
      expect(await zone("c")).toBe("c");
      await expect(zone("d")).rejects.toThrow(NOT_LISTED);
      process.env.OXICACHE_ZONE = "nowhere";
      expect(await zone()).toBe("a");
      delete process.env.OXICACHE_ZONE;
      expect(await zone()).toBe("a");
    } finally {
      if (env !== undefined) process.env.OXICACHE_ZONE = env;
    }
  });

  test("is home if that is up, or else the first that is", async () => {
    const w = world("a", "b", "c");
    const c = await w.zones({ home: "b", failover: often });
    expect(c.zone).toBe("b");
    w.fail("b", new ClosedError());
    await untilIn(c, "a");
    w.fail("a", new ClosedError());
    await untilIn(c, "c");
    // It stays while it can, whatever comes before.
    w.fail("a", null);
    await Bun.sleep(HOME_AFTER * 2);
    await c.set("k", 1);
    expect(c.zone).toBe("c");
    w.fail("c", new ClosedError());
    await untilIn(c, "a");
    // What it left it is no longer connected to.
    expect(w.fakes.get("c:1")?.isOpen).toBe(false);
    // Home again, once that was up for a while.
    const start = performance.now();
    w.fail("b", null);
    await untilIn(c, "b");
    expect(performance.now() - start).toBeGreaterThanOrEqual(HOME_AFTER);
    expect(w.fakes.get("a:1")?.isOpen).toBe(false);
    // And at once if there is no other.
    w.fail("b", new ClosedError());
    await untilIn(c, "a");
    w.fail("b", null);
    w.fail("a", new ClosedError());
    const again = performance.now();
    await untilIn(c, "b");
    expect(performance.now() - again).toBeLessThan(HOME_AFTER);
    c.close();
  });

  test("is waited for by calls while it changes", async () => {
    const w = world("a", "b");
    const gate = holding(must(w.fakes.get("b:1")), (o) => o === Op.Ping);
    const c = await w.zones();
    w.fail("a", new ClosedError());
    expect(await failure(c.get("k"))).toBeInstanceOf(ClosedError);
    const calls = Promise.all([
      c.get("nothing"),
      c.set("k", 1),
      c.incr("n"),
      c.batch([op.incr("n"), op.get("nothing")]),
      c
        .takeTokens([{ key: "t", capacity: 1, refillEveryMs: 1 }])
        .catch(() => 0),
    ]);
    expect(c.nodeFor("k")).toBe("");
    await until(() => gate.held() > 0);
    gate.letGo();
    const [got, set, one, two] = await calls;
    expect([got, set]).toEqual([null, undefined]);
    expect(new Set([one, two[0]])).toEqual(new Set([1, 2]));
    expect(c.zone).toBe("b");
    expect(c.nodeFor("k")).toBe("b1");
    c.close();
  });

  test("is none while none is up", async () => {
    const w = world("a", "b", "c");
    const c = await w.zones({ failover: often });
    const down = new ClosedError();
    for (const zone of ["a", "b", "c"]) w.fail(zone, down);
    // A server is asked all the same: its answer would be the first to say that
    // it is back.
    for (let i = 0; i < 20; i++) {
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      expect(await failure(c.get("k"))).toBe(down);
      await Bun.sleep(1);
    }
    w.fail("c", null);
    await untilIn(c, "c");
    w.fail("a", null);
    await untilIn(c, "a");
    c.close();
    expect(await failure(c.get("k"))).toBeInstanceOf(ClosedError);
    // However often it was looked for.
    expect(logged.mock.calls).toEqual([
      ["oxicache: no zone of the cluster is up"],
    ]);
  });

  test("is left for one that comes back by itself meanwhile", async () => {
    const w = world("a", "b");
    const failover = { failures: 1, retryMs: NEVER };
    const c = await w.zones({ failover });
    w.fail("a", new ClosedError());
    w.fail("b", new ClosedError());
    await failure(c.get("k"));
    await failure(c.get("k"));
    // No round is due for long, but a call finds it.
    w.fail("a", null);
    await until(() => c.nodeFor("k") === "a1");
    expect(await c.get("k")).toBeNull();
    expect(c.live()).toEqual(["a1"]);
    c.close();
  });

  test("is home again once half of it was up for a while", async () => {
    const w = world("a", "a", "a", "b");
    const c = await w.zones({ failover: often });
    w.fail("a", new ClosedError());
    await failure(c.ping());
    await untilIn(c, "b");
    must(w.fakes.get("a:1")).fail = null;
    await Bun.sleep(HOME_AFTER * 2);
    await c.get("k");
    expect(c.zone).toBe("b");
    const start = performance.now();
    must(w.fakes.get("a:2")).fail = null;
    await untilIn(c, "a");
    expect(performance.now() - start).toBeGreaterThanOrEqual(HOME_AFTER);
    c.close();
  });

  test("is home only after a while, too, if that was first heard of late", async () => {
    const w = world("a", "b");
    let found: string[] = [];
    const zones = [looked("a", () => found), { name: "b", servers: ["b:1"] }];
    const failover = { ...often, homeAfterMs: 500 };
    const c = await w.cluster({ zones, failover });
    expect(c.zone).toBe("b");
    const start = performance.now();
    found = ["a:1"];
    await untilIn(c, "a");
    expect(performance.now() - start).toBeGreaterThanOrEqual(500);
    c.close();
  });

  test("is home again with half of its servers at new addresses", async () => {
    const w = world("a", "a", "a", "b");
    let found = ["a:1", "a:2", "a:3"];
    const zones = [looked("a", () => found), { name: "b", servers: ["b:1"] }];
    const c = await w.cluster({ zones, failover: often });
    w.fail("a", new ClosedError());
    await failure(c.ping());
    await untilIn(c, "b");
    w.add("a:4", "a1", "1");
    w.add("a:5", "a2", "1");
    found = ["a:4", "a:5"];
    await untilIn(c, "a");
    expect(new Set(c.live())).toEqual(new Set(["a1", "a2"]));
    c.close();
  });

  test("is home again however long its servers take to answer a ping", async () => {
    const w = world("a", "a", "a", "b");
    // Longer than a call waits for one more once there is one.
    w.dress = (addr, t) => {
      const real = t.ping.bind(t);
      if (addr.startsWith("a:"))
        t.ping = () => Bun.sleep(300 * Number(addr.slice(2))).then(real);
      return t;
    };
    const failover = { ...often, retryMs: 500 };
    const c = await w.zones({ failover });
    w.fail("a", new ClosedError());
    await failure(c.ping());
    await untilIn(c, "b");
    w.fail("a", null);
    await untilIn(c, "a");
    c.close();
  }, 15_000);

  test("can need more than one server", async () => {
    const w = world("a", "a", "a", "b", "b");
    const failover = { ...often, minUp: 2 };
    const c = await w.zones({ failover });
    must(w.fakes.get("a:1")).fail = new ClosedError();
    await failure(c.ping());
    expect(c.live()).toEqual(["a2", "a3"]);
    await c.get("k");
    expect(c.zone).toBe("a");
    must(w.fakes.get("a:2")).fail = new ClosedError();
    await failure(c.ping());
    await untilIn(c, "b");
    must(w.fakes.get("b:1")).fail = new ClosedError();
    await failure(c.ping());
    await until(() => c.nodeFor("k") === "");
    // The one that is left would get all there is.
    expect(await failure(c.get("k"))).toBeInstanceOf(NoZoneError);
    expect(await failure(c.del("k"))).toBeInstanceOf(NoZoneError);
    expect(await failure(c.batch([op.del("k")]))).toBeInstanceOf(NoZoneError);
    must(w.fakes.get("a:2")).fail = null;
    await untilIn(c, "a");
    expect(await c.get("k")).toBeNull();
    c.close();
    // Nor is one of too few a cluster to start with.
    must(w.fakes.get("a:1")).fail = null;
    w.fail("a", new ClosedError());
    must(w.fakes.get("a:3")).fail = null;
    const servers = ["a:1", "a:2", "a:3"];
    expect(await failure(w.cluster({ servers, failover }))).toBeInstanceOf(
      ClosedError,
    );
  });

  test("can be another from the start", async () => {
    const w = world("a", "b", "c");
    w.fail("a", new ClosedError());
    w.fail("b", new Error("b is down"));
    const c = await w.zones({ failover: often });
    expect(c.zone).toBe("c");
    expect(w.fakes.get("b:1")?.isOpen).toBe(false);
    w.fail("a", null);
    await untilIn(c, "a");
    c.close();
    // The first error is that of home.
    w.fail("a", new Error("a is down"));
    w.fail("c", new Error("c is down"));
    await expect(w.zones()).rejects.toThrow("a is down");
  });

  test("can be another from the start if home refuses the client", async () => {
    const w = world("a", "b", "c");
    refuse(w, "a:1", UNAUTHORIZED);
    const c = await w.zones({ failover: often });
    expect(c.zone).toBe("b");
    expect(logged.mock.calls).toEqual([
      [`oxicache: the server at a:1 is not used: ${UNAUTHORIZED.message}`],
    ]);
    refuse(w, "a:1", null);
    await untilIn(c, "a");
    c.close();
    // Not if the client is to see what is wrong with a server.
    refuse(w, "a:1", UNAUTHORIZED);
    expect(await failure(w.zones({ failover: null }))).toBe(UNAUTHORIZED);
    // Of a zone that is down and one that refuses it, waiting may help the first.
    w.fail("a", new Error("a is down"));
    refuse(w, "a:1", null);
    refuse(w, "b:1", UNAUTHORIZED);
    const third = must(w.fakes.get("c:1"));
    third.who = { ...third.who, zone: "a" };
    expect(await failure(w.zones())).toBe(UNAUTHORIZED);
    // But what `open` refuses to try is no better anywhere.
    const wrong = new RangeError("no such option");
    refuse(w, "c:1", wrong);
    expect(await failure(w.zones())).toBe(wrong);
  });

  test("is left alone without a policy", async () => {
    const w = world("a", "b");
    const c = await w.zones({ failover: null });
    w.fail("a", new ClosedError());
    for (let i = 0; i < 5; i++)
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      expect(await failure(c.get("k"))).toBeInstanceOf(ClosedError);
    expect(c.zone).toBe("a");
    expect(c.live()).toEqual(["a1"]);
    expect(new Set(w.opened)).toEqual(new Set(["a:1"]));
    c.close();
  });

  test("is left with its calls under way", async () => {
    const w = world("a", "b");
    const c = await w.zones({ home: "b", failover: often });
    w.fail("b", new ClosedError());
    await untilIn(c, "a");
    const gate = holding(must(w.fakes.get("a:1")), (o) => o === Op.Get);
    const late = c.get("k");
    w.fail("b", null);
    await until(() => c.zone === "b");
    expect(w.fakes.get("a:1")?.isOpen).toBe(true);
    gate.letGo();
    expect(await late).toBeNull();
    await until(() => w.fakes.get("a:1")?.isOpen === false);
    c.close();
  });

  test("is not waited for once the client is closed", async () => {
    const w = world("a", "b", "c");
    const gate = holding(must(w.fakes.get("b:1")), (o) => o === Op.Ping);
    const c = await w.zones();
    w.fail("a", new ClosedError());
    await failure(c.get("k"));
    const waits = [c.get("k"), c.set("k", 1), c.batch([op.get("k")])];
    await until(() => gate.held() > 0);
    c.close();
    for (const call of waits) {
      // biome-ignore lint/performance/noAwaitInLoops: they all wait already
      expect(await failure(call)).toBeInstanceOf(ClosedError);
    }
    gate.letGo();
    await Bun.sleep(5);
    expect(w.opened).not.toContain("c:1");
  });

  test.each(["by the next call", "by one that waits"])(
    "changes though what led to it was cut short: %s",
    async (by) => {
      // As where a process is frozen, or what a request began ends with it.
      const w = world("a", "b");
      const c = await w.zones();
      const b = must(w.fakes.get("b:1"));
      const gate = holding(b, (o) => o === Op.Ping);
      w.fail("a", new ClosedError());
      const { setTimeout: real, setInterval: repeat } = globalThis;
      const isWaited = by === "by one that waits";
      const spies = [
        spyOn(globalThis, "setTimeout").mockImplementation(((f: () => void) =>
          real(f, NEVER)) as typeof setTimeout),
        spyOn(globalThis, "setInterval").mockImplementation(((f: () => void) =>
          repeat(f, isWaited ? 1 : NEVER)) as typeof setInterval),
      ];
      const later = performance.now() + 60_000;
      const lateFrom = () =>
        spies.push(
          spyOn(performance, "now").mockImplementation(() => later) as never,
        );
      try {
        await failure(c.get("k"));
        await until(() => gate.held() === 1);
        // Nobody will ever know what it says.
        if (!isWaited) lateFrom();
        const call = c.get("k");
        if (isWaited) lateFrom();
        await until(() => gate.held() === 2);
        gate.letGo();
        expect(await call).toBeNull();
        expect(c.zone).toBe("b");
      } finally {
        for (const spy of spies) spy.mockRestore();
      }
      c.close();
    },
  );

  test("is not left by what was cut short and goes on after all", async () => {
    // As where a process is frozen until the next request.
    const w = world("a", "b");
    const c = await w.zones();
    const b = must(w.fakes.get("b:1"));
    const gate = holding(b, (o) => o === Op.Ping);
    w.fail("a", new ClosedError());
    const { setTimeout: real } = globalThis;
    const late: (() => void)[] = [];
    let now = performance.now();
    const spies = [
      spyOn(globalThis, "setTimeout").mockImplementation(((f: () => void) => {
        late.push(f);
        return real(f, NEVER);
      }) as typeof setTimeout),
      spyOn(performance, "now").mockImplementation(() => now) as never,
    ];
    try {
      await failure(c.get("k"));
      await until(() => gate.held() === 1);
      now += 60_000;
      const call = c.get("k");
      await until(() => gate.held() === 2);
      // The time that the first had is over, but not that of the second.
      late[0]?.();
      await Bun.sleep(1);
      gate.letGo();
      expect(await call).toBeNull();
      expect(c.zone).toBe("b");
    } finally {
      for (const spy of spies) spy.mockRestore();
    }
    c.close();
  });

  test("is looked for again if that was cut short with none up", async () => {
    const w = world("a", "b");
    const retryMs = 60_000;
    const c = await w.zones({ failover: { failures: 1, retryMs } });
    const b = must(w.fakes.get("b:1"));
    w.fail("a", new ClosedError());
    w.fail("b", new ClosedError());
    let now = performance.now();
    const spy = spyOn(performance, "now").mockImplementation(() => now);
    try {
      await failure(c.get("k"));
      expect(await failure(c.get("k"))).toBeInstanceOf(ClosedError);
      w.fail("b", null);
      const gate = holding(b, (o) => o === Op.Ping);
      now += retryMs;
      await failure(c.get("k"));
      await until(() => gate.held() === 1);
      // Long enough to take it for cut short, and not for the next round.
      now += retryMs / 2;
      await failure(c.get("k"));
      await until(() => gate.held() === 2);
      gate.letGo();
      await until(() => c.zone === "b");
      expect(await c.get("k")).toBeNull();
    } finally {
      spy.mockRestore();
    }
    c.close();
  });
});

describe("the zones given", () => {
  test("are some, each once, with servers", async () => {
    const w = world("a", "b");
    const given = (zones: readonly unknown[], home?: string) =>
      w.cluster({ zones, home } as Partial<ClusterOptions>);
    const a = { name: "a", servers: ["a:1"] };
    await expect(given([])).rejects.toThrow(AT_LEAST_ONE);
    await expect(given([a, a])).rejects.toThrow(TWICE);
    await expect(given([{ ...a, servers: [] }])).rejects.toThrow(AT_LEAST_ONE);
    await expect(given([{ ...a, name: "no zone" }])).rejects.toThrow(NO_LABEL);
    const byName = [{ name: "a1", addr: "a:1" }] as unknown as string[];
    await expect(w.cluster({ servers: byName })).rejects.toThrow(BY_NAME);
    expect(w.opened).toEqual([]);
  });

  test("are those of their servers", async () => {
    const error = spyOn(console, "error").mockImplementation(() => undefined);
    const w = world("a", "b");
    const zones = [{ name: "a", servers: ["b:1"] }];
    const misplaced = await failure(w.cluster({ zones }));
    expect(misplaced).toBeInstanceOf(IdentityError);
    expect(String(misplaced)).toMatch(NOT_IN_A);
    // One zone need not be named, but is one.
    const c = await w.cluster({ servers: ["b:1"] });
    expect(c.zone).toBe("b");
    c.close();
    // That of whoever is up first would be another for each client.
    await expect(w.cluster()).rejects.toBeInstanceOf(IdentityError);
    // Several take a log.
    const b = must(w.fakes.get("b:1"));
    b.who = { ...b.who, hasLog: false };
    const away = await w.zones({ home: "b" });
    expect(away.zone).toBe("a");
    away.close();
    w.fail("a", new Error("a is down"));
    await expect(w.zones({ home: "b" })).rejects.toThrow(NO_LOG);
    const alone = await w.cluster({ servers: ["b:1"] });
    await alone.set("k", 1);
    expect(error).toHaveBeenCalled();
    error.mockRestore();
    alone.close();
  });

  test("can do without a server that is one of another", async () => {
    const w = world("a", "b", "b");
    const zones = [
      { name: "a", servers: ["a:1", "b:1"] },
      { name: "b", servers: ["b:2"] },
    ];
    const c = await w.cluster({ zones, failover: often });
    expect(c.zone).toBe("a");
    expect(c.live()).toEqual(["a1"]);
    expect(await c.set("k", 1)).toBeUndefined();
    const misplaced = must(w.fakes.get("b:1"));
    misplaced.who = { ...misplaced.who, zone: "a" };
    await until(() => c.live().length === 2);
    expect(logged).toHaveBeenCalledTimes(1);
    expect(logged.mock.calls[0]?.[0]).toMatch(NOT_IN_A);
    c.close();
    // But not without a log.
    misplaced.who = { ...misplaced.who, zone: "b" };
    w.withoutLog();
    const one = w.cluster({ zones: zones.slice(0, 1) });
    await expect(one).rejects.toThrow(NOT_IN_A);
  });

  test("lose a server that is one of another zone by now, or has no log", async () => {
    const error = spyOn(console, "error").mockImplementation(() => undefined);
    const w = world("a", "a", "b");
    const second = must(w.fakes.get("a:2"));
    const was = second.who;
    const c = await w.zones({ failover: often });
    const key = keyOn(c, "a2");
    for (const who of [
      { ...was, zone: "b" },
      { ...was, hasLog: false },
    ]) {
      // Not even with what finds out: nobody would hear of it.
      const { store } = must(w.fakes.get("a:1"));
      for (const set of [
        () => c.set(key, 1),
        () => c.batch([op.set(key, 1), op.set("k", 1)]),
      ]) {
        second.who = who;
        store.clear();
        // biome-ignore lint/performance/noAwaitInLoops: one after the other
        await set();
        expect(store.has(key)).toBe(true);
        expect(c.live()).toEqual(["a1"]);
        expect(c.nodeFor(key)).toBe("a1");
        second.who = was;
        await until(() => c.live().length === 2);
      }
      // And use it again once it is what it was.
      expect(c.nodeFor(key)).toBe("a2");
      expect(c.zone).toBe("a");
    }
    expect(error).toHaveBeenCalledTimes(4);
    error.mockRestore();
    c.close();
  });

  test("have a route for takes if any has several servers", async () => {
    const w = world("a", "b", "b");
    const c = await w.zones();
    const buckets = [
      { key: "x", capacity: 1, refillEveryMs: 1 },
      { key: "y", capacity: 1, refillEveryMs: 1 },
    ];
    const err = await failure(c.takeTokens(buckets));
    expect(err).toBeInstanceOf(NoRouteError);
    expect((err as Error).message).toMatch(ROUTE);
    c.close();
  });

  test("are each looked up by themselves", async () => {
    const w = world("a", "b");
    const lookups: string[] = [];
    const found: Record<string, string[] | null> = { a: null, b: ["b:1"] };
    const discover = (name: string) => ({
      name,
      discover: {
        lookup: async () => {
          lookups.push(name);
          const addrs = found[name];
          if (!addrs) throw new Error("no such name");
          return addrs;
        },
        refreshMs: NEVER,
        removeAfter: 1,
        onError: () => undefined,
      },
    });
    const zones = [discover("a"), discover("b")];
    const c = await w.cluster({ zones, failover: often });
    expect(c.zone).toBe("b");
    found.a = ["a:1"];
    await untilIn(c, "a");
    // Once it was found it is where it was, if nobody says otherwise.
    found.b = null;
    w.fail("a", new ClosedError());
    await untilIn(c, "b");
    expect(lookups.filter((name) => name === "b").length).toBe(2);
    c.close();
  });

  test("are where they were found last if nothing is found again", async () => {
    const w = world("a", "b", "b");
    let found: string[] | null = ["b:1"];
    let lookups = 0;
    const errors: unknown[] = [];
    const discover = {
      lookup: async () => {
        lookups++;
        if (found === null) throw new Error("no such name");
        return found;
      },
      refreshMs: 1,
      removeAfter: 1,
      onError: (e: unknown) => errors.push(e),
    };
    const zones: ClusterZone[] = [
      { name: "a", servers: ["a:1"] },
      { name: "b", discover },
    ];
    w.fail("a", new ClosedError());
    const c = await w.cluster({ zones, failover: often });
    expect(c.live()).toEqual(["b1"]);
    found = ["b:2"];
    await until(() => c.live()[0] === "b2");
    w.fail("a", null);
    await untilIn(c, "a");
    // It is not where it was at first, and that this is not known is told.
    found = null;
    discover.refreshMs = NEVER;
    const { setTimeout: real } = globalThis;
    const timers = spyOn(globalThis, "setTimeout").mockImplementation(((
      f: () => void,
      ms: number,
    ) => real(f, ms === NEVER ? ms : Math.min(ms, 20))) as typeof setTimeout);
    w.opened.length = 0;
    w.fail("a", new ClosedError());
    await untilIn(c, "b");
    expect(w.opened).toEqual(["b:2"]);
    expect(errors.length).toBe(1);
    // Asked again soon, and not only when it would have been.
    const before = lookups;
    await until(() => lookups > before);
    timers.mockRestore();
    c.close();
  });

  test("are waited for if DNS has the servers of one gone", async () => {
    // No call has failed by then, not even one just as they go.
    const w = world("a", "b");
    const gone = must(w.fakes.get("a:1"));
    let got: Promise<unknown> | null = null;
    gone.close = () =>
      queueMicrotask(() => {
        got = c.get("k");
      });
    const gate = holding(must(w.fakes.get("b:1")), (o) => o === Op.Ping);
    let found = ["a:1"];
    const discover = {
      lookup: async () => found,
      refreshMs: 1,
      removeAfter: 1,
      onError: () => undefined,
    };
    const zones: ClusterZone[] = [
      { name: "a", discover },
      { name: "b", servers: ["b:1"] },
    ];
    const c = await w.cluster({ zones, failover: often });
    found = ["a:2"];
    await until(() => got !== null && gate.held() > 0);
    gate.letGo();
    expect(await got).toBeNull();
    expect(c.zone).toBe("b");
    c.close();
  });

  test("do not wait for a server that joins and says nothing", async () => {
    const w = world("a", "a");
    const found = ["a:1", "a:2"];
    const discover = {
      lookup: async () => found,
      refreshMs: 1,
      removeAfter: 1,
      onError: () => undefined,
    };
    const c = await w.cluster({ discover });
    const gate = holding(w.add("a:3"), () => true);
    found.push("a:3");
    await until(() => gate.held() > 0);
    // One goes by another name now: its keys are sent on once that is seen to.
    const key = keyOn(c, "a2");
    const moved = must(w.fakes.get("a:2"));
    moved.who = { ...moved.who, name: "new" };
    const t0 = performance.now();
    expect(await c.get(key)).toBeNull();
    expect(performance.now() - t0).toBeLessThan(500);
    c.close();
  });

  test("are left even while they are looked up or asked", async () => {
    const w = world("a", "b");
    let find: (addrs: string[]) => void = () => undefined;
    const lookup = () =>
      new Promise<string[]>((resolve) => {
        find = resolve;
      });
    const discover = {
      lookup,
      refreshMs: NEVER,
      removeAfter: 1,
      onError: () => undefined,
    };
    const zones: ClusterZone[] = [
      { name: "a", servers: ["a:1"] },
      { name: "b", discover },
    ];
    const c = await w.cluster({ zones });
    w.fail("a", new ClosedError());
    await failure(c.get("k"));
    await Bun.sleep(1);
    c.close();
    find(["b:1"]);
    await Bun.sleep(5);
    expect(w.opened).not.toContain("b:1");
  });

  test("are not looked up any more once the client is closed", async () => {
    const w = world("a");
    let signal: AbortSignal | undefined;
    const discover = {
      lookup: (s?: AbortSignal) => {
        signal = s;
        return Promise.withResolvers<never>().promise;
      },
      refreshMs: NEVER,
      removeAfter: 1,
      onError: () => undefined,
    };
    const zones: ClusterZone[] = [
      { name: "a", servers: ["a:1"] },
      { name: "b", discover },
    ];
    const c = await w.cluster({ zones });
    w.fail("a", new ClosedError());
    const got = failure(c.get("k"));
    await until(() => signal !== undefined);
    expect(signal?.aborted).toBe(false);
    c.close();
    expect(signal?.aborted).toBe(true);
    await got;
  });

  test("have a server join that they were left by", async () => {
    // The answer of a lookup is still being looked at when the zone is left.
    const w = world("a", "b");
    const found = ["a:1"];
    const discover = {
      lookup: async () => found,
      refreshMs: 1,
      removeAfter: 1,
      onError: () => undefined,
    };
    const zones: ClusterZone[] = [
      { name: "a", discover },
      { name: "b", servers: ["b:1"] },
    ];
    const c = await w.cluster({ zones, home: "b", failover: often });
    w.fail("b", new ClosedError());
    await untilIn(c, "a");
    const late = w.add("a:2", "a2");
    const gate = holding(late, () => true);
    found.push("a:2");
    await until(() => gate.held() > 0);
    w.fail("b", null);
    await until(() => c.zone === "b");
    gate.letGo();
    await until(() => !late.isOpen);
    expect(c.live()).toEqual(["b1"]);
    c.close();
  });
});

describe("who the servers are", () => {
  test("a late server joins when it answers", async () => {
    const w = world("a", "a");
    const gate = holding(must(w.fakes.get("a:2")), () => true);
    const c = await w.cluster();
    // It waited, but not for good.
    expect(c.live()).toEqual(["a1"]);
    gate.letGo();
    await until(() => c.live().length === 2);
    c.close();
  });

  test("one that is down is asked again until it is up", async () => {
    const w = world("a");
    const c = await w.cluster({ servers: ["a:1", "a:2"], failover: quick });
    expect(c.live()).toEqual(["a1"]);
    w.add("a:2", "a2");
    await until(() => c.live().length === 2);
    c.close();
    const { length } = w.opened;
    await Bun.sleep(150);
    expect(w.opened.length).toBe(length);
  });

  test("is asked with the next request if no timer runs", async () => {
    const w = world("a", "a");
    const c = await w.cluster({ failover: { failures: 1, retryMs: 100 } });
    const second = must(w.fakes.get("a:2"));
    const key = keyOn(c, "a2");
    second.fail = new ClosedError();
    // As where a process is frozen between two requests.
    const { setTimeout: real } = globalThis;
    const timers = spyOn(globalThis, "setTimeout").mockImplementation(((
      f: () => void,
      ms: number,
    ) => real(f, ms === 0 ? 0 : NEVER)) as typeof setTimeout);
    try {
      await failure(c.get(key));
      expect(c.live()).toEqual(["a1"]);
      second.fail = null;
      await Bun.sleep(120);
      expect(c.live()).toEqual(["a1"]);
      await c.get(key);
      await until(() => c.live().length === 2);
    } finally {
      timers.mockRestore();
    }
    c.close();
  });

  test("there is a moment between two pings, however long one takes", async () => {
    const w = world("a", "a");
    const c = await w.cluster({ failover: quick });
    const second = must(w.fakes.get("a:2"));
    second.fail = new ClosedError();
    // Without it there is always one under way, and Node does not exit.
    const gaps: number[] = [];
    let ended = Number.NaN;
    second.ping = async () => {
      if (!Number.isNaN(ended)) gaps.push(performance.now() - ended);
      await Bun.sleep(200);
      ended = performance.now();
      throw new ClosedError();
    };
    await failure(c.get(keyOn(c, "a2")));
    await until(() => gaps.length === 2);
    expect(Math.min(...gaps)).toBeGreaterThan(50);
    c.close();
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
      const err = await failure(w.cluster());
      expect((err as Error).message).toMatch(NO_ANSWER);
      expect((err as { code?: string }).code).toBe("ETIMEDOUT");
      // Nor is one enough if it takes two.
      w.add("a:2", "a2");
      const two = w.cluster({ failover: { minUp: 2 } });
      expect(await failure(two)).toBeInstanceOf(NoZoneError);
    } finally {
      timers.mockRestore();
    }
    must(w.fakes.get("a:1")).fail = new ClosedError();
    gate.letGo();
    await Bun.sleep(0);
  });

  test("one that has another name by now is that one", async () => {
    const w = world("a", "a");
    const moving = must(w.fakes.get("a:1"));
    const c = await w.cluster();
    const key = keyOn(c, "a1");
    moving.who = { ...moving.who, name: "a3" };
    await c.set(key, 1);
    expect(c.live()).toEqual(["a3", "a2"]);
    expect(await c.get(key)).toBe(1);
    // A ping finds that out as well.
    moving.who = { ...moving.who, name: "a4" };
    await c.ping();
    expect(c.live()).toEqual(["a4", "a2"]);
    c.close();
  });

  test("two servers of one name are refused until there is one", async () => {
    const error = spyOn(console, "error").mockImplementation(() => undefined);
    const w = new World();
    w.add("a:1", "n", "1");
    const second = w.add("a:2", "n", "2");
    await expect(w.cluster()).rejects.toThrow(NAMED);
    expect(error).toHaveBeenCalledTimes(1);
    w.add("a:3", "m");
    const c = await w.cluster({ failover: quick });
    expect(error.mock.calls[1]?.[0]).toContain("a:1 and a:2");
    expect(c.live()).toEqual(["m"]);
    await c.set("k", 1);
    expect(await c.get("k")).toBe(1);
    second.who = { ...second.who, name: "o" };
    await until(() => c.live().length === 3);
    // Said once, however often it was seen.
    expect(error).toHaveBeenCalledTimes(2);
    c.close();
    // None is left if they become one name later.
    const both = await w.cluster({ servers: ["a:1", "a:2"], failover: quick });
    second.who = { ...second.who, name: "n" };
    await both.ping();
    for (const call of [
      both.incr("k"),
      both.batch([op.incr("k")]),
      both.takeTokens([{ key: "t", capacity: 1, refillEveryMs: 1000 }]),
    ]) {
      // biome-ignore lint/performance/noAwaitInLoops: they are all under way
      expect(await failure(call)).toBeInstanceOf(IdentityError);
    }
    expect(both.nodeFor("k")).toBe("");
    both.close();
    error.mockRestore();
  });

  test("one server at two addresses is used at one", async () => {
    const w = new World();
    const first = w.add("a:1", "n", "1");
    const second = w.add("a:2", "n", "1");
    const c = await w.cluster();
    expect(c.live()).toEqual(["n"]);
    await c.set("k", 1);
    expect(first.store.size).toBe(1);
    // If that one fails, the other does.
    first.fail = new ClosedError();
    expect(await failure(c.get("k"))).toBeInstanceOf(ClosedError);
    await until(() => c.live().length === 1);
    expect(await c.get("k")).toBeNull();
    // Both down: it keeps its place.
    second.fail = new ClosedError();
    expect(await failure(c.get("k"))).toBeInstanceOf(ClosedError);
    await Bun.sleep(1);
    expect(c.live()).toEqual([]);
    expect(c.nodeFor("k")).toBe("n");
    c.close();
  });

  test("one server at two addresses is all that can be up", async () => {
    const w = new World();
    w.add("a:1", "n", "1");
    w.add("a:2", "n", "1");
    const failover = { failures: 1, retryMs: NEVER, minUp: 2 };
    const c = await w.cluster({ failover });
    expect(c.live()).toEqual(["n"]);
    await c.set("k", 1);
    c.close();
  });

  test("its other address is not turned to if that is silent", async () => {
    const w = new World();
    const first = w.add("a:1", "n", "1");
    const second = w.add("a:2", "n", "1");
    const c = await w.cluster({ failover: quick });
    let pings = 0;
    second.fail = new ClosedError();
    second.ping = () => {
      pings++;
      return Promise.reject(second.fail);
    };
    await until(() => pings > 1);
    first.fail = new ClosedError();
    expect(await failure(c.get("k"))).toBe(first.fail);
    await Bun.sleep(0);
    expect(c.live()).toEqual([]);
    c.close();
  });

  test("an old address yields its name to the new one", async () => {
    const w = new World();
    const old = w.add("a:1", "n", "1");
    w.add("a:3", "m");
    const c = await w.cluster({ servers: ["a:1", "a:3", "a:2"] });
    old.fail = new ClosedError();
    const now = w.add("a:2", "n", "2");
    await expect(c.ping()).rejects.toThrow();
    expect(c.live()).toEqual(["m", "n"]);
    // Neither answers: the one that has the name keeps it.
    now.fail = new ClosedError();
    expect(await failure(c.ping())).toBeInstanceOf(ClosedError);
    expect(c.live()).toEqual(["m"]);
    expect(keyOn(c, "m")).toBeString();
    c.close();
  });

  test("one that is not what it was given as is refused", async () => {
    const w = new World();
    const other = w.add("a:1", "x");
    w.add("a:2", "n2");
    const servers = [
      { name: "n1", addr: "a:1" },
      { name: "n2", addr: "a:2" },
    ];
    const zones = [{ name: "a", servers }];
    const c = await w.cluster({ zones });
    // Nobody was asked. The first request that is for it finds out.
    expect(c.live()).toEqual(["n1", "n2"]);
    await c.set(keyOn(c, "n1"), 1);
    expect(c.live()).toEqual(["n2"]);
    other.who = { ...other.who, name: "n1" };
    await c.ping();
    expect(c.live().length).toBe(2);
    const key = keyOn(c, "n1");
    // Another one took its place: the zone's others take its keys.
    for (const set of [
      () => c.set(key, 1),
      () => c.batch([op.set(key, 1), op.get(keyOn(c, "n2"))]),
    ]) {
      other.who = { ...other.who, name: "x" };
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      await set();
      expect(c.live()).toEqual(["n2"]);
      expect(await c.get(key)).toBe(1);
      expect(await failure(c.ping())).toBeInstanceOf(MovedError);
      other.who = { ...other.who, name: "n1" };
      await c.ping();
    }
    c.close();
    // Without a policy nothing takes them.
    const stays = await w.cluster({ zones, failover: null });
    other.who = { ...other.who, name: "x" };
    expect(await failure(stays.get(key))).toBeInstanceOf(MovedError);
    expect(await failure(stays.ping())).toBeInstanceOf(MovedError);
    const batch = stays.batch([op.get(key)]);
    expect(await failure(batch)).toBeInstanceOf(MovedError);
    stays.close();
  });

  test("those given are not asked before there is a request", async () => {
    const w = world("a", "a", "a", "b");
    const servers = ["a1", "a2", "a3"].map((name, i) => ({
      name,
      addr: `a:${i + 1}`,
    }));
    const zones: ClusterZone[] = [
      { name: "a", servers },
      { name: "b", servers: [{ name: "b1", addr: "b:1" }] },
    ];
    const asked: string[] = [];
    for (const f of w.fakes.values()) {
      const real = f.request.bind(f);
      f.request = (frame, to) => {
        asked.push(f.who.name);
        return real(frame, to);
      };
    }
    const c = await w.cluster({ zones });
    expect(asked).toEqual([]);
    await c.set(keyOn(c, "a2"), 1);
    expect(asked).toEqual(["a2"]);
    // Those of a zone that is turned to are: it may be down as well.
    w.fail("a", new ClosedError());
    await failure(c.ping());
    await c.get("k");
    expect(asked.filter((name) => name === "b1").length).toBe(2);
    c.close();
    // Where there was a connection to make, it has said who it is.
    w.dress = (addr, t) => {
      if (addr === "a:1") t.identity = must(w.fakes.get("a:2")).who;
      return t;
    };
    const d = await w.cluster({ zones });
    expect(d.live()).toEqual(["a2", "a3"]);
    d.close();
  });

  test("a transport that never says who it reached is refused", async () => {
    const w = new World();
    const fake = w.add("a:1");
    w.dress = () => ({
      request: (frame) => fake.request(frame),
      ping: () => fake.ping(),
      close: () => fake.close(),
      identity: null,
    });
    await expect(w.cluster()).rejects.toBeInstanceOf(IdentityError);
  });

  test("one that never says so is told of once, beside one that does", async () => {
    const w = new World();
    w.add("a:1");
    const mute = w.add("a:2");
    w.dress = (addr, t) =>
      addr === "a:1"
        ? t
        : {
            request: (frame) => mute.request(frame),
            ping: () => mute.ping(),
            close: () => mute.close(),
            identity: null,
          };
    const c = await w.cluster({ failover: quick });
    const asked = mute.seen;
    await until(() => mute.seen > asked + 3);
    expect(c.live()).toEqual(["a:1"]);
    expect(logged.mock.calls).toEqual([
      ["oxicache: the server at a:2 was refused, as it does not say who it is"],
    ]);
    c.close();
  });

  test("one that refuses the client is left out until it does not", async () => {
    for (const e of [UNAUTHORIZED, new DecodeError("invalid status byte 72")]) {
      const w = world("a", "a", "a");
      refuse(w, "a:1", e);
      const start = performance.now();
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      const c = await w.cluster({ failover: quick });
      // It is not waited for, as one is that says nothing.
      expect(performance.now() - start).toBeLessThan(2000);
      expect(c.live()).toEqual(["a2", "a3"]);
      await c.batch(Array.from({ length: 60 }, (_, i) => op.set(`k${i}`, i)));
      expect(await c.get("k7")).toBe(7);
      // It is asked again meanwhile, and that is told once.
      const { length } = w.opened;
      await until(() => w.opened.length > length + 1);
      expect(logged.mock.calls).toEqual([
        [`oxicache: the server at a:1 is not used: ${e.message}`],
      ]);
      logged.mockClear();
      refuse(w, "a:1", null);
      await until(() => c.live().length === 3);
      await c.set(keyOn(c, "a1"), 1);
      expect(must(w.fakes.get("a:1")).store.size).toBe(1);
      expect(logged).not.toHaveBeenCalled();
      c.close();
    }
  });

  test("one that refuses the client is the error if it cannot do without", async () => {
    const w = world("a", "a", "a");
    refuse(w, "a:1", UNAUTHORIZED);
    const wrong = (options: Partial<ClusterOptions> = {}) =>
      failure(w.cluster(options));
    expect(await wrong({ failover: null })).toBe(UNAUTHORIZED);
    // Too few are left, and that others are down says less.
    expect(await wrong({ failover: { minUp: 3 } })).toBe(UNAUTHORIZED);
    expect(await wrong({ servers: ["a:9", "a:1"] })).toBe(UNAUTHORIZED);
    // One may have no log that was not asked, as `http` asks none given by name.
    const named = [{ name: "a2", addr: "a:2" }, "a:1"] as unknown as string[];
    const zones = [{ name: "a", servers: named }];
    expect(await wrong({ zones })).toBe(UNAUTHORIZED);
    // Nor may the others miss what is changed: not if only one has no log.
    const last = must(w.fakes.get("a:3"));
    last.who = { ...last.who, hasLog: false };
    expect(await wrong()).toBe(UNAUTHORIZED);
    w.withoutLog();
    expect(await wrong()).toBe(UNAUTHORIZED);
    // Over `http` it says who it is all the same.
    refuse(w, "a:1", null);
    w.fail("a", UNAUTHORIZED);
    expect(await wrong()).toBe(UNAUTHORIZED);
  });

  test("one that refuses the client later is told of, too", async () => {
    const w = world("a", "a");
    const c = await w.cluster({ failover: quick });
    const first = must(w.fakes.get("a:1"));
    first.fail = UNAUTHORIZED;
    await failure(c.get(keyOn(c, "a1")));
    expect(c.live()).toEqual(["a2"]);
    await until(() => logged.mock.calls.length > 0);
    await Bun.sleep(20);
    expect(logged.mock.calls).toEqual([
      [`oxicache: the server at a:1 is not used: ${UNAUTHORIZED.message}`],
    ]);
    first.fail = null;
    await until(() => c.live().length === 2);
    c.close();
  });

  test("one that is given by its name is asked too where it is connected to", async () => {
    // What has a connection knows who is there, and may hang all the same.
    const w = new World();
    const fake = w.add("a:1");
    w.dress = (_, t) => {
      t.identity = t.who;
      return t;
    };
    const servers = [{ name: "a:1", addr: "a:1" }];
    const c = await w.cluster({ zones: [{ name: "a", servers }] });
    expect(fake.ops).toEqual([Op.Ping]);
    c.close();
  });

  test("one that cannot be connected to is tried ever less often", async () => {
    const w = new World();
    w.add("a:1");
    const c = await w.cluster({ servers: ["a:1", "a:2"], failover: quick });
    await Bun.sleep(350);
    // At once, after 100 ms, and after 200 ms more.
    const tries = w.opened.filter((addr) => addr === "a:2").length;
    expect(tries).toBeGreaterThan(1);
    expect(tries).toBeLessThanOrEqual(3);
    c.close();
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
    one.who = { ...one.who, name: "n3" };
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
    one.who = { ...one.who, name: "n2" };
    expect(await c.batch([op.set("k", 1), op.get("k")])).toEqual([
      undefined,
      1,
    ]);
    // In another zone, it is no server of this one.
    const error = spyOn(console, "error").mockImplementation(() => undefined);
    one.who = { ...one.who, zone: "b" };
    expect(await failure(c.batch([op.get("k")]))).toBeInstanceOf(IdentityError);
    expect(await failure(c.batch([op.get("k")]))).toBeInstanceOf(IdentityError);
    error.mockRestore();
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
    two.who = { ...two.who, name: "n1", instance: "1" };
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
      one.who = { ...one.who, name, instance: name };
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

  test("lose what has no server left", async () => {
    // The one there is of another zone by now, and with that this one is down.
    const error = spyOn(console, "error").mockImplementation(() => undefined);
    const w = new World();
    w.add("a:1", "n1");
    const two = w.add("a:2", "n2");
    const failover = { failures: 1, retryMs: NEVER, minUp: 2 };
    const c = await w.cluster({ failover });
    const keys = Array.from({ length: 40 }, (_, i) => `k${i}`);
    await c.batch(keys.map((k, i) => op.set(k, i)));
    const isLost = keys.map((k) => c.nodeFor(k) === "n2");
    expect(new Set(isLost).size).toBe(2);
    two.who = { ...two.who, zone: "b" };
    const gets = keys.map((k) => op.get<number>(k));
    const got = await c.batch(gets);
    expect(got.map((g) => g instanceof IdentityError)).toEqual(isLost);
    expect(got.every((g, i) => isLost[i] || g === i)).toBe(true);
    // Now there is nobody for any of them.
    expect(await failure(c.batch(gets))).toBeInstanceOf(IdentityError);
    error.mockRestore();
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
      one.who = { ...one.who, name: `n${n}` };
      return real(frame, to);
    };
    // Of what it has: the other one has some, and answers.
    const keys = Array.from({ length: 400 }, (_, i) => `k${i}`);
    const got = await c.batch(keys.map((k) => op.get(k)));
    const lost = got.filter((g) => g instanceof MovedError);
    expect(lost.length).toBeGreaterThan(0);
    expect(got.filter((g) => g === null).length).toBe(400 - lost.length);
    expect(lost.length).toBeLessThan(400);
    one.request = real;
    expect(await c.get("k")).toBeNull();
    c.close();
  });
});

/** One server alone, and zones of others, by either transport. */
describe.each(["tcp", "http"] as const)("over real servers and %s", (kind) => {
  const via = kind === "tcp" ? tcp : http;
  const portOf = (s: TestServer) => (kind === "tcp" ? s.port : s.httpPort);

  describe("a zone", () => {
    let servers: TestServer[];
    let c: Client;
    let alone: Client;
    beforeAll(async () => {
      servers = await Promise.all([1, 2, 3, 4].map(() => startServer()));
      const [first, ...rest] = servers as [TestServer, ...TestServer[]];
      alone = await connect(first);
      c = await cluster({
        zones: [
          {
            name: "a",
            servers: rest.map((s) => ({
              name: s.name,
              addr: `127.0.0.1:${portOf(s)}`,
            })),
          },
        ],
        open: (host, port) => via({ host, port, token: "any" }),
      });
    });
    afterAll(async () => {
      c.close();
      alone.close();
      await Promise.all(servers.map((s) => s.stop()));
    });

    test("answers as one server does", async () => {
      const seeds = Array.from({ length: 4 }, (_, i) => `${i + 1}`);
      await Promise.all(
        seeds.map(async (seed) => {
          const random = lehmer(Number(seed));
          for (let i = 0; i < 60; i++) {
            const step = Array.from({ length: 1 + (random() % 6) }, () => [
              random() % 9,
              random() % 3,
              random() % 100,
            ]) as [number, number, number][];
            // biome-ignore lint/performance/noAwaitInLoops: each step is after the last
            const [got, want] = await Promise.all([
              ask(c, seed, step),
              ask(alone, seed, step),
            ]);
            expect(got, JSON.stringify(step)).toEqual(want);
          }
        }),
      );
    });

    test("leases to one, whose value is refused if the key changed", async () => {
      const won = await c.get("l", { lease: 60_000 });
      if (won.kind !== "won") throw new Error(`it is ${won.kind}`);
      expect((await c.get("l", { lease: 60_000 })).kind).toBe("wait");
      expect(await c.set("l", 1, { lease: won.token + 1n })).toBe(false);
      expect(await c.set("l", 1, { lease: won.token })).toBe(true);
      expect(await c.set("l", 2, { lease: won.token })).toBe(false);
      expect(await c.get("l", { lease: 1 })).toEqual({ kind: "hit", value: 1 });
    });
  });

  describe("zones", () => {
    let servers: TestServer[] = [];
    let lines: Line[] = [];
    afterEach(async () => {
      for (const line of lines) line.close();
      await Promise.all(servers.map((s) => s.stop()));
      [servers, lines] = [[], []];
    });

    test("are changed when all servers of one are gone, and changed back", async () => {
      servers = await Promise.all(
        ["a", "a", "b"].map((zone) => startServer({ OXICACHE_ZONE: zone })),
      );
      lines = servers.map((s) => new Line(portOf(s), true));
      const ports = await Promise.all(lines.map((line) => line.listen()));
      const at = (i: number) => ({
        name: must(servers[i]).name,
        addr: `127.0.0.1:${ports[i]}`,
      });
      const c = await cluster({
        zones: [
          { name: "a", servers: [at(0), at(1)] },
          { name: "b", servers: [at(2)] },
        ],
        failover: { failures: 1, retryMs: 50, homeAfterMs: 200 },
        open: (host, port) => via({ host, port, token: "any", silenceMs: 300 }),
      });
      await c.set("k", "home");
      expect(c.live().length).toBe(2);
      must(lines[0]).set("cut");
      await failure(c.ping());
      expect(await failure(c.get("k"))).toBeNull();
      expect(c.zone).toBe("a");
      // One that says nothing is as gone as one that hangs up.
      must(lines[1]).set("hung");
      await untilIn(c, "b");
      expect(await c.get("k")).toBeNull();
      await c.set("k", "away");
      must(lines[0]).set("up");
      must(lines[1]).set("up");
      await untilIn(c, "a");
      expect(await c.get<string>("k")).toBe("home");
      const b = await connect(must(servers[2]));
      expect(await b.get<string>("k")).toBe("away");
      b.close();
      c.close();
    });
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
