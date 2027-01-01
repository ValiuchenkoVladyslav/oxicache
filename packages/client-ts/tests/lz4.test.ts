/** Compressed values: the codec, and clients with and without a threshold on one server. */
import {
  afterAll,
  beforeAll,
  describe,
  expect,
  type Mock,
  spyOn,
  test,
} from "bun:test";
import {
  type Client,
  ClosedError,
  cluster,
  DecodeError,
  encodeValue,
  Op,
  op,
} from "../src/index";
import { lz4 } from "../src/lz4";
import { http } from "../src/transport/http";
import { tcp } from "../src/transport/tcp";
import { decodeValue, LZ4_MARK } from "../src/value";
import { encodeKeyFrame, MAX_FRAME } from "../src/wire";
import { over } from "./over";
import { CLI, startServer, type TestServer } from "./server";

const COMPRESS_ABOVE = /compressAbove/;
const text = "oxicache ".repeat(200);

describe("codec", () => {
  const { compress, decompress } = lz4;
  /** "a" 100 times as both clients store it: the Rust client's tests hold the same bytes. */
  const shared = Buffer.from("c1660000003fd9646101004a60616161616161", "hex");

  test("writes and reads what the Rust client does", () => {
    const value = encodeValue("a".repeat(100));
    expect(Buffer.from(compress(value)).equals(shared)).toBe(true);
    expect(decodeValue<string>(decompress(shared))).toBe("a".repeat(100));
  });

  test("leaves what does not shrink, or no reader would take, as it is", () => {
    const random = Uint8Array.from({ length: 256 }, (_, i) => i);
    expect(compress(random)).toBe(random);
    const huge = new Uint8Array(MAX_FRAME + 1);
    expect(compress(huge)).toBe(huge);
  });

  test("broken values throw", () => {
    expect(() => decompress(shared.subarray(0, 4))).toThrow(DecodeError);
    expect(() => decompress(shared.subarray(0, 8))).toThrow();
    const claim = new Uint8Array([LZ4_MARK, 255, 255, 255, 255, 0]);
    expect(() => decompress(claim)).toThrow(DecodeError);
  });
});

describe("clients", () => {
  let server: TestServer;
  let low: Client;
  let high: Client;
  let none: Client;
  const open = (compressAbove?: number) =>
    cluster({
      servers: [`127.0.0.1:${server.port}`],
      open: (host, port) => tcp({ host, port, token: "any" }),
      ...(compressAbove !== undefined && { compressAbove }),
    });
  /** Whether what is stored under `key` is compressed. */
  const packed = async (key: string) => {
    const t = http(server.http);
    return (await t.request(encodeKeyFrame(Op.Get, key))).body[0] === LZ4_MARK;
  };

  beforeAll(async () => {
    server = await startServer();
    [low, high, none] = await Promise.all([open(100), open(10_000), open()]);
  });
  afterAll(async () => {
    for (const c of [low, high, none]) c.close();
    await server.stop();
  });

  test("with different thresholds read each other", async () => {
    const clients = [low, high, none];
    for (const [i, writer] of clients.entries()) {
      // biome-ignore lint/performance/noAwaitInLoops: each write replaces the last
      await writer.set("k", text);
      expect(await packed("k")).toBe(i === 0);
      expect(await Promise.all(clients.map((c) => c.get("k")))).toEqual([
        text,
        text,
        text,
      ]);
    }
  });

  test("compress in every call that stores", async () => {
    const c = low;
    expect(await c.add("add", text)).toBe(true);
    const won = await c.get("lease", { lease: 10_000 });
    if (won.kind !== "won") throw new Error(`expected won, got ${won.kind}`);
    expect(await c.set("lease", text, { lease: won.token })).toBe(true);
    const ops = [
      op.set("b:set", text, { ttl: 60_000 }),
      op.add("b:add", text),
      op.set("b:small", 1),
      op.del("b:none"),
    ] as const;
    expect(await c.batch(ops)).toEqual([undefined, true, undefined, false]);
    // The ops are the caller's, to send again.
    expect(ops[0].value).toEqual(encodeValue(text));
    expect(
      await Promise.all(
        ["add", "lease", "b:set", "b:add", "b:small"].map(packed),
      ),
    ).toEqual([true, true, true, true, false]);
    expect(await none.get("lease", { lease: 1 })).toEqual({
      kind: "hit",
      value: text,
    });
    expect(
      await none.batch([
        op.get("b:set"),
        op.getdel("b:add"),
        op.get("b:small"),
      ]),
    ).toEqual([text, text, 1]);
    expect(await none.getdel("add")).toBe(text);
  });

  test("get binary back as plain bytes", async () => {
    await low.set("bin", new Uint8Array(1000));
    expect(await packed("bin")).toBe(true);
    const got = await low.get<Uint8Array>("bin");
    expect(got?.constructor).toBe(Uint8Array);
    expect(got).toEqual(new Uint8Array(1000));
  });

  test("in Rust read them", async () => {
    await low.set("rust", text);
    const cli = Bun.spawn([CLI, "get", "rust"], {
      stderr: "inherit",
      env: {
        ...process.env,
        OXICACHE_ADDR: `127.0.0.1:${server.port}`,
        OXICACHE_TOKEN: "any",
      },
    });
    expect(await new Response(cli.stdout).text()).toContain(text);
  });

  test("refuse a threshold that is not a size", () => {
    expect(open(-1)).rejects.toThrow(COMPRESS_ABOVE);
    expect(open(Number.NaN)).rejects.toThrow(COMPRESS_ABOVE);
  });

  describe("over http", () => {
    let error: Mock<typeof console.error>;
    beforeAll(() => {
      error = spyOn(console, "error").mockImplementation(() => {
        // kept out of the test output
      });
    });
    afterAll(() => error.mockRestore());

    test("cannot have a threshold", async () => {
      const t = http(server.http);
      await expect(
        cluster({
          servers: ["a:1"],
          open: () => t,
          compressAbove: 100,
        }),
      ).rejects.toThrow(COMPRESS_ABOVE);
      await expect(t.ping()).rejects.toBeInstanceOf(ClosedError);
    });

    test("log a compressed value and take it for a miss", async () => {
      const c = await over(http(server.http));
      await low.batch([op.set("h", text), op.set("small", 1)]);
      expect(await c.get("h")).toBeNull();
      expect(error).toHaveBeenCalledTimes(1);
      expect(error.mock.calls[0]?.[0]).toContain('"h" is LZ4-compressed');
      expect(await c.get("h", { lease: 1000 })).toEqual({ kind: "miss" });
      expect(
        await c.batch([op.get(new Uint8Array([0x68])), op.get("small")]),
      ).toEqual([null, 1]);
      expect(error.mock.calls[2]?.[0]).toContain('"h" is LZ4-compressed');
      // Its own values are plain, for every client.
      await c.set("h", text);
      expect(await c.get("h")).toBe(text);
      expect(error).toHaveBeenCalledTimes(3);
    });

    test("fail to remove a compressed value, rather than lose it as a miss", async () => {
      const c = await over(http(server.http));
      await low.batch([op.set("r", text), op.set("s", text), op.set("t", 1)]);
      const lost = expect(c.getdel("r")).rejects;
      await lost.toThrow('the value of "r" was deleted, and is lost');
      const [s, t] = await c.batch([op.getdel("s"), op.getdel("t")]);
      expect(s).toBeInstanceOf(DecodeError);
      expect(t).toBe(1);
      expect(await c.getdel("r")).toBeNull();
      expect(await c.batch([op.getdel("s")])).toEqual([null]);
    });
  });
});
