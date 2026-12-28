import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import {
  ClosedError,
  HEADER_LEN,
  IdentityError,
  MovedError,
  Op,
  op,
  Status,
  StatusError,
} from "../src/index";
import { http } from "../src/transport/http";
import { tcp } from "../src/transport/tcp";
import { encodeRawFrame } from "../src/wire";
import { must } from "./must";
import { over } from "./over";
import { CA_PEM, SERVER_PEM, startServer, type TestServer } from "./server";

/** What a server puts on every response. */
const HEADERS = {
  "oxicache-server": "name=n; zone=a; instance=00000000000000ff; log=1",
};
const AUTH_FRAME = new Uint8Array([Op.Auth, 0, 0, 0, 0]);

describe("http transport e2e", () => {
  let server: TestServer;
  beforeAll(async () => {
    server = await startServer();
  });
  afterAll(() => server.stop());

  test("leases over http: 202 wins, 409 waits", async () => {
    const c = await over(http({ ...server.http, token: "any" }));
    const won = await c.get("hl", { lease: 10_000 });
    if (won.kind !== "won") throw new Error(`expected won, got ${won.kind}`);
    const wait = await c.get("hl", { lease: 10_000 });
    expect(wait.kind).toBe("wait");
    expect(await c.set("hl", { a: 1 }, { lease: won.token })).toBe(true);
    expect(await c.get("hl", { lease: 10_000 })).toEqual({
      kind: "hit",
      value: { a: 1 },
    });
    expect(await c.set("hl", 2, { lease: won.token })).toBe(false);
  });

  test("add over http: 412 when the key is cached", async () => {
    const c = await over(http({ ...server.http, token: "any" }));
    expect(await c.add("hadd", { a: 1 }, { ttl: 60_000 })).toBe(true);
    expect(await c.add("hadd", { a: 2 })).toBe(false);
    expect(await c.get("hadd")).toEqual({ a: 1 });
    expect(await c.batch([op.add("hadd", 3), op.add("hadd2", 4)])).toEqual([
      false,
      true,
    ]);
  });

  test("expire, persist and ttl over http", async () => {
    const c = await over(http({ ...server.http, token: "any" }));
    expect(await c.expire("httl", 60_000)).toBe(false);
    expect(await c.ttl("httl")).toBeNull();
    await c.set("httl", 1);
    expect(await c.ttl("httl")).toBe(Number.POSITIVE_INFINITY);
    expect(await c.expire("httl", 60_000)).toBe(true);
    expect(await c.ttl("httl")).toBeGreaterThan(50_000);
    expect(await c.persist("httl")).toBe(true);
    expect(await c.batch([op.ttl("httl"), op.expire("httl", 1_000)])).toEqual([
      Number.POSITIVE_INFINITY,
      true,
    ]);
  });

  test("incr and decr over http", async () => {
    const c = await over(http({ ...server.http, token: "any" }));
    expect(await c.incr("hn", 5)).toBe(5);
    expect(await c.decr("hn")).toBe(4);
    await c.set("hs", "4");
    await expect(c.incr("hs")).rejects.toThrow(StatusError);
  });

  test("/health answers with a status only", async () => {
    const res = await fetch(`http://127.0.0.1:${server.httpPort}/health`);
    expect(res.status).toBe(200);
    expect((await res.arrayBuffer()).byteLength).toBe(0);
  });

  test("get/set/del/batch, values are binary msgpack", async () => {
    const c = await over(http({ ...server.http, token: "any" }));
    expect(c.isOpen).toBe(true);
    expect(await c.get("h")).toBeNull();
    await c.set("h", { id: 7, when: new Date(1234567890123), big: 2n ** 70n });
    const got = must(await c.get<{ id: number; when: Date; big: bigint }>("h"));
    expect(got.id).toBe(7);
    expect(got.when.getTime()).toBe(1234567890123);
    expect(got.big).toBe(2n ** 70n);
    await c.batch([op.set("a", 1), op.set("b", "two")]);
    expect(
      await c.batch([op.get<number>("a"), op.get<string>("b"), op.get("zz")]),
    ).toEqual([1, "two", null]);
    const keys = Array.from({ length: 30 }, (_, i) => `hk${i}`);
    await c.batch(keys.map((k, i) => op.set(k, i)));
    expect(await c.batch(keys.map((k) => op.get<number>(k)))).toEqual(
      keys.map((_, i) => i),
    );
    expect(await c.batch([op.del("a"), op.del("nope")])).toEqual([true, false]);
    expect(await c.del("b")).toBe(true);
    expect(await c.del("b")).toBe(false);
    await c.set("b", "two");
    expect(await c.getdel<string>("b")).toBe("two");
    expect(await c.getdel("b")).toBeNull();
    expect(await c.batch(keys.map((k) => op.del(k)))).toEqual(
      keys.map(() => true),
    );
    expect(await c.batch([])).toEqual([]);
    await c.set("b", "two");
    // Concurrent calls each get their own exchange and their own answer.
    const many = await Promise.all(
      Array.from({ length: 50 }, (_, i) => c.get(i % 2 ? "b" : "h")),
    );
    expect(many.filter((v) => v === "two").length).toBe(25);
    c.close();
    expect(c.isOpen).toBe(false);
    await expect(c.get("h")).rejects.toBeInstanceOf(ClosedError);
    c.close(); // idempotent
  });

  test("a ttl goes out as POST /setex and expires", async () => {
    const c = await over(http({ ...server.http, token: "any" }));
    await c.set("http:ttl", { a: 1 }, { ttl: 150 });
    await c.batch([op.set("http:ttl2", 2, { ttl: 150 })]);
    expect(await c.get<{ a: number }>("http:ttl")).toEqual({ a: 1 });
    expect(await c.get<number>("http:ttl2")).toBe(2);
    await Bun.sleep(400);
    expect(await c.get("http:ttl")).toBeNull();
    expect(await c.get("http:ttl2")).toBeNull();
  });

  test("a ttl with a window goes out as POST /setxf", async () => {
    const c = await over(http({ ...server.http, token: "any" }));
    await c.set("http:xf", 1, { ttl: 3_600_000, early: 10 });
    await c.batch([op.set("http:xf2", 2, { ttl: 3_600_000, early: 10 })]);
    expect(await c.get<number>("http:xf")).toBe(1);
    expect(await c.get<number>("http:xf2")).toBe(2);
  });

  test("takeTokens goes out as POST /take", async () => {
    const c = await over(http({ ...server.http, token: "any" }));
    const bucket = { key: "http:take", capacity: 1, refillEveryMs: 60_000 };
    expect(await c.takeTokens([bucket])).toEqual({
      allowed: true,
      buckets: [{ remaining: 0 }],
    });
    expect(await c.takeTokens([bucket])).toMatchObject({
      allowed: false,
      refusedBy: "http:take",
      buckets: [{ remaining: 0 }],
    });
  });

  test("ping round-trips as POST /ping", async () => {
    const transport = http({ ...server.http, token: "any" });
    const c = await over(transport);
    await c.ping();
    await transport.ping();
    c.close();
    await expect(c.ping()).rejects.toBeInstanceOf(ClosedError);
  });

  test("large values", async () => {
    const c = await over(http({ ...server.http, token: "any" }));
    const big = new Uint8Array(4 << 20).fill(3);
    await c.set("hbig", big);
    const got = must(await c.get<Uint8Array>("hbig"));
    expect(Buffer.from(got).equals(Buffer.from(big))).toBe(true);
    c.close();
  });

  test("server statuses become StatusError", async () => {
    const t = http({ ...server.http, token: "any" });
    // A malformed body: the SET says a 9-byte key but carries one.
    const bad = new Uint8Array([Op.Set, 5, 0, 0, 0, 9, 0, 0, 0, 1]);
    const err = await t.request(bad).catch((e) => e);
    expect(err).toBeInstanceOf(StatusError);
    expect((err as StatusError).status).toBe(Status.BadRequest);
    expect((err as Error).message).toContain("unexpected end");
    // An op the server has no path for.
    const unknown = new Uint8Array([9, 0, 0, 0, 0]);
    const fetchTo = (path: string) =>
      http({
        ...server.http,
        token: "any",
        fetch: (_u, init) =>
          fetch(`http://127.0.0.1:${server.httpPort}${path}`, init),
      });
    const e404 = await fetchTo("/nope")
      .request(unknown)
      .catch((e) => e);
    expect((e404 as StatusError).status).toBe(Status.UnknownOp);
    const e413 = await http({
      ...server.http,
      token: "any",
      fetch: async () =>
        new Response("too big", { status: 413, headers: HEADERS }),
    })
      .request(bad)
      .catch((e) => e);
    expect((e413 as StatusError).status).toBe(Status.TooLarge);
    // Statuses the server never sends (a proxy's, say) are plain errors.
    const e502 = await http({
      ...server.http,
      token: "any",
      fetch: async () => new Response("bad gateway", { status: 502 }),
    })
      .request(bad)
      .catch((e) => e);
    expect(e502).not.toBeInstanceOf(StatusError);
    expect((e502 as Error).message).toBe(
      "server returned HTTP 502: bad gateway",
    );
    // AUTH is refused loudly: the token is a header on every request.
    await expect(t.request(AUTH_FRAME)).rejects.toThrow(
      "AUTH is not a request over HTTP",
    );
    // A key the server does not have is a 404 without a body: an answer.
    const miss = await t.request(new Uint8Array([Op.Get, 1, 0, 0, 0, 0x7a]));
    expect(miss).toEqual({ status: Status.NotFound, body: new Uint8Array(0) });
  });

  test("close rejects a call in flight", async () => {
    // The ping a client opens with is answered.
    const pinged = (url: unknown) =>
      String(url).endsWith("/ping")
        ? Promise.resolve(new Response(null, { headers: HEADERS }))
        : undefined;
    // A fetch that ignores the abort signal, and one that honours it.
    let release: () => void = () => undefined;
    const slow = await over(
      http({
        host: "cache.example",
        port: 80,
        token: "t",
        fetch: (url) =>
          pinged(url) ??
          new Promise((resolve) => {
            release = () =>
              resolve(
                new Response(new Uint8Array([0xc3]), { headers: HEADERS }),
              );
          }),
      }),
    );
    const late = slow.get("k");
    await Bun.sleep(0); // sent
    slow.close();
    release();
    await expect(late).rejects.toBeInstanceOf(ClosedError);
    const signals: AbortSignal[] = [];
    const real = await over(
      http({
        host: "cache.example",
        port: 80,
        token: "t",
        fetch: (url, init) =>
          pinged(url) ??
          new Promise((_resolve, reject) => {
            const signal = must(init.signal ?? undefined);
            signals.push(signal);
            signal.addEventListener("abort", () =>
              reject(new Error("aborted")),
            );
          }),
      }),
    );
    const hung = [real.get("k"), real.get("j")];
    // Both reject at once: handle the second before awaiting the first.
    const caught = hung.map((h) => h.catch((e: unknown) => e));
    await Bun.sleep(0); // sent
    real.close();
    for (const e of await Promise.all(caught))
      expect(e).toBeInstanceOf(ClosedError);
    // A signal per fetch: Node's fetch keeps a listener on a shared one per
    // request until garbage collection.
    expect(signals.length).toBe(2);
    expect(signals[0]).not.toBe(signals[1]);
  });

  test("a server that does not say who it is, or is another, is refused", async () => {
    let header: string | undefined = HEADERS["oxicache-server"];
    const t = http({
      host: "cache.example",
      port: 80,
      token: "t",
      fetch: async () =>
        new Response(null, {
          headers: header === undefined ? {} : { "oxicache-server": header },
        }),
    });
    const frame = new Uint8Array([Op.Ping, 0, 0, 0, 0]);
    expect(t.identity).toBeNull();
    await t.request(frame, { name: "n", zone: "a" });
    expect(t.identity).toEqual({
      name: "n",
      zone: "a",
      instance: "00000000000000ff",
      hasLog: true,
    });
    for (const to of [
      { name: "n", zone: "b" },
      { name: "m", zone: "a" },
    ]) {
      // biome-ignore lint/performance/noAwaitInLoops: one refusal at a time
      const e = await t.request(frame, to).catch((x: unknown) => x);
      expect(e).toBeInstanceOf(MovedError);
      // It has done what it was asked.
      expect((e as MovedError).answer).toEqual(await t.request(frame));
    }
    for (const bad of [
      undefined,
      "",
      "name=n; zone=a",
      "name=; zone=a; instance=00000000000000ff; log=1",
      "name=n; zone=a b; instance=00000000000000ff; log=1",
      "name=n; zone=a; instance=00000000000000ff",
      "name=n; zone=a; instance=00000000000000ff; log=2",
    ]) {
      header = bad;
      // biome-ignore lint/performance/noAwaitInLoops: one refusal at a time
      const e = await t.request(frame).catch((x: unknown) => x);
      expect(e).toBeInstanceOf(IdentityError);
      expect(e).not.toBeInstanceOf(MovedError);
    }
  });

  test("a frame body is posted verbatim", async () => {
    let seen: { url: string; body: Uint8Array; headers: Headers } | undefined;
    const t = http({
      host: "cache.example",
      port: 80,
      token: "tok",
      fetch: async (url, init) => {
        seen = {
          url,
          body: new Uint8Array(await new Request(url, init).arrayBuffer()),
          headers: new Headers(init?.headers),
        };
        return new Response(new Uint8Array([0, 0, 0, 0]), { headers: HEADERS });
      },
    });
    const frame = new Uint8Array([Op.Del, 2, 0, 0, 0, 7, 8]);
    expect(await t.request(frame)).toEqual({
      status: Status.Ok,
      body: new Uint8Array([0, 0, 0, 0]),
    });
    const s = must(seen);
    expect(s.url).toBe("http://cache.example:80/del");
    expect([...s.body]).toEqual([...frame.subarray(HEADER_LEN)]);
    expect(s.headers.get("authorization")).toBe("Bearer tok");
    expect(s.headers.get("content-type")).toBeNull();
  });
});

describe("http token auth", () => {
  let server: TestServer;
  beforeAll(async () => {
    server = await startServer({ OXICACHE_TOKEN: "s3cret" });
  });
  afterAll(() => server.stop());

  test("wrong token is Unauthorized, /health needs none", async () => {
    expect(
      (await fetch(`http://127.0.0.1:${server.httpPort}/health`)).status,
    ).toBe(200);
    const t = http({ ...server.http, token: "s3cre" });
    const err = await over(t).catch((e) => e);
    expect(err).toBeInstanceOf(StatusError);
    expect((err as StatusError).status).toBe(Status.Unauthorized);
    // Which ended the cluster, and it the transport; the refusal does not.
    const refused = http({ ...server.http, token: "s3cre" });
    await expect(refused.ping()).rejects.toBeInstanceOf(StatusError);
    expect(refused.isOpen).toBe(true);
    const ok = await over(http({ ...server.http, token: "s3cret" }));
    await ok.set("a", 1);
    expect(await ok.get<number>("a")).toBe(1);
    ok.close();
  });
});

describe("a server that says nothing", () => {
  const who = {
    "oxicache-server": "name=a; zone=a; instance=0000000000000001; log=0",
  };
  /** Answers what is not a GET, and a GET as `get` does. */
  async function against(get: () => Promise<Response>) {
    const mute = Bun.serve({
      port: 0,
      idleTimeout: 0,
      fetch: (r) =>
        r.url.endsWith("/get") ? get() : new Response("", { headers: who }),
    });
    const t = http({
      host: "127.0.0.1",
      port: must(mute.port),
      token: "t",
      silenceMs: 100,
    });
    const t0 = performance.now();
    const err = await t
      .request(encodeRawFrame(Op.Get, new Uint8Array([1])))
      .then(
        () => null,
        (e: unknown) => e,
      );
    const took = performance.now() - t0;
    await t.ping(); // the transport goes on
    t.close();
    mute.stop(true);
    return { err, took };
  }

  test("fails the call in time", async () => {
    const { err, took } = await against(() => new Promise(() => null));
    expect((err as { code?: string }).code).toBe("ETIMEDOUT");
    expect(took).toBeGreaterThanOrEqual(95);
    expect(took).toBeLessThan(1000);
  });

  test("fails it in the middle of an answer too", async () => {
    const { err } = await against(async () => {
      const body = new ReadableStream({
        start: (c) => c.enqueue(new Uint8Array([1])),
      });
      return new Response(body, { headers: who });
    });
    expect((err as { code?: string }).code).toBe("ETIMEDOUT");
  });

  test("is not one that answered while this process was busy", async () => {
    const server = await startServer();
    const c = await over(
      http({ ...server.http, token: "any", silenceMs: 400 }),
    );
    try {
      const calls = [1, 2, 3].map((i) => c.set("k", i));
      await new Promise((r) => setImmediate(r));
      Bun.sleepSync(600);
      await Promise.all(calls);
    } finally {
      c.close();
      await server.stop();
    }
  });

  test("the longest silenceMs is a long time", async () => {
    const t = http({
      host: "h",
      port: 1,
      token: "t",
      silenceMs: 2147483647,
      fetch: async (_url, { signal }) => {
        await Bun.sleep(50);
        signal?.throwIfAborted();
        return new Response(null, {
          headers: {
            "oxicache-server":
              "name=n; zone=a; instance=0000000000000001; log=0",
          },
        });
      },
    });
    await t.ping();
    t.close();
  });

  test("silenceMs must be positive", () => {
    for (const silenceMs of [0, -1, Number.NaN, 2147483648]) {
      expect(() => http({ host: "h", port: 1, token: "t", silenceMs })).toThrow(
        RangeError,
      );
    }
  });
});

describe("the global fetch", () => {
  test("is called without a `this`, which Workers and browsers refuse", async () => {
    const real = globalThis.fetch;
    const receivers: unknown[] = [];
    globalThis.fetch = Object.assign(
      function (this: unknown) {
        receivers.push(this);
        return Promise.resolve(new Response(null, { headers: HEADERS }));
      },
      { preconnect: real.preconnect },
    );
    try {
      await http({ host: "cache", port: 80, token: "t" }).ping();
    } finally {
      globalThis.fetch = real;
    }
    expect(receivers).toEqual([globalThis]);
  });
});

describe("a token outside ASCII", () => {
  const TOKEN = "sécret-ключ";
  let server: TestServer;
  beforeAll(async () => {
    server = await startServer({ OXICACHE_TOKEN: TOKEN });
  });
  afterAll(() => server.stop());

  test("goes out as its UTF-8 bytes, as over TCP", async () => {
    let sent: string | undefined;
    const c = await over(
      http({
        host: "cache",
        port: 80,
        token: TOKEN,
        fetch: async (_url, init) => {
          sent = (init.headers as Record<string, string>).authorization;
          return new Response(null, { headers: HEADERS });
        },
      }),
    );
    await c.ping();
    const bytes = Uint8Array.from(must(sent), (ch) => ch.charCodeAt(0));
    expect(new TextDecoder().decode(bytes)).toBe(`Bearer ${TOKEN}`);
  });

  test("the server takes it over HTTP and over TCP alike", async () => {
    const h = await over(http({ ...server.http, token: TOKEN }));
    await h.set("u", 1);
    expect(await h.get<number>("u")).toBe(1);
    h.close();
    const t = await over(
      tcp({ host: "127.0.0.1", port: server.port, token: TOKEN }),
    );
    expect(await t.get<number>("u")).toBe(1);
    t.close();
  });

  test("what cannot be a host or a port is refused up front", () => {
    for (const host of ["[::1]", "cache a", "cache/x", "me@cache", ""]) {
      expect(() => http({ host, port: 80, token: "t" }), host).toThrow(
        RangeError,
      );
    }
    expect(() => http({ host: "cache", port: 70000, token: "t" })).toThrow(
      RangeError,
    );
  });

  test("one no header can carry intact is refused up front", () => {
    for (const token of ["a\r\nb", "a\0", " lead", "trail\t", "\ud800"]) {
      expect(() => http({ host: "cache", port: 80, token })).toThrow(
        RangeError,
      );
    }
  });
});

describe("http transport over tls", () => {
  let server: TestServer;
  beforeAll(async () => {
    server = await startServer({ OXICACHE_TLS_CERT: SERVER_PEM });
  });
  afterAll(() => server.stop());

  test("a trusted CA gets through, an untrusted one does not", async () => {
    expect(server.http.tls).toBe(true);
    const c = await over(
      http({ ...server.http, token: "any", tls: { ca: CA_PEM } }),
    );
    await c.set("t", "secure");
    expect(await c.get<string>("t")).toBe("secure");
    c.close();
    // Without the CA the certificate is not trusted, and with the wrong
    // name it is not the server's; plain http is refused.
    for (const tls of [
      true,
      { ca: CA_PEM, serverName: "example.com" },
      false,
    ]) {
      // biome-ignore lint/performance/noAwaitInLoops: one refusal at a time
      await expect(
        over(http({ ...server.http, tls, token: "any" })),
      ).rejects.toThrow();
    }
  });
});
