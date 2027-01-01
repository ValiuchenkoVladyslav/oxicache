import { describe, expect, test } from "bun:test";
import type { AddOp } from "../src/index";
import {
  DecodeError,
  decodeIdentity,
  decodeIncr,
  decodeLeaseToken,
  decodeReplies,
  decodeRetryMs,
  decodeTake,
  decodeTtlMs,
  earlyMs,
  encodeAddFrame,
  encodeBatchFrame,
  encodeExpireFrame,
  encodeIncrFrame,
  encodeKeyFrame,
  encodeLeaseSetFrame,
  encodeRawFrame,
  encodeSetFrame,
  encodeTakeFrame,
  FrameReader,
  HEADER_LEN,
  leaseMs,
  MAX_FRAME,
  MAX_ITEMS,
  Op,
  Status,
  toBytes,
  ttlMs,
} from "../src/wire";
import { must } from "./must";

const NEEDED_100 = /needed 100/;
const TRAILING_1 = /trailing 1 bytes/;
const EXCEEDS_16 = /exceeds the client limit of 16/;
const LONE_SURROGATE = /lone surrogate/;

const le32 = (n: number) => [
  n & 255,
  (n >>> 8) & 255,
  (n >>> 16) & 255,
  (n >>> 24) & 255,
];

describe("encode", () => {
  test("get and del frames carry the key", () => {
    expect([...encodeKeyFrame(Op.Get, "a")]).toEqual([1, ...le32(1), 0x61]);
    expect([...encodeKeyFrame(Op.Del, new Uint8Array([0, 255]))]).toEqual([
      3,
      ...le32(2),
      0,
      255,
    ]);
    expect([...encodeKeyFrame(Op.Get, "")]).toEqual([1, ...le32(0)]);
    expect([...encodeKeyFrame(Op.GetDel, "a")]).toEqual([9, ...le32(1), 0x61]);
  });

  test("set frame", () => {
    const f = encodeSetFrame("k", new Uint8Array([2, 3]));
    expect([...f]).toEqual([2, ...le32(4 + 1 + 2), ...le32(1), 0x6b, 2, 3]);
  });

  test("a set with a ttl is a SETEX: u64 ttl in front of the set body", () => {
    const f = encodeSetFrame("k", new Uint8Array([2, 3]), 1500);
    expect([...f]).toEqual([
      7,
      ...le32(8 + 4 + 1 + 2),
      ...le32(1500),
      ...le32(0),
      ...le32(1),
      0x6b,
      2,
      3,
    ]);
    // Above 2^32 the high word carries the rest.
    const big = encodeSetFrame("k", new Uint8Array(0), 2 ** 40 + 7);
    expect([...big.subarray(HEADER_LEN, HEADER_LEN + 8)]).toEqual([
      ...le32(7),
      ...le32(256),
    ]);
    expect([...encodeSetFrame("k", new Uint8Array([2, 3]), 0)]).toEqual([
      ...encodeSetFrame("k", new Uint8Array([2, 3])),
    ]);
    // A fraction of a millisecond is still a TTL, never "no expiry".
    const frac = encodeSetFrame("k", new Uint8Array(0), 0.5);
    expect(frac[0]).toBe(Op.SetEx);
    expect([...frac.subarray(HEADER_LEN, HEADER_LEN + 8)]).toEqual([
      ...le32(1),
      ...le32(0),
    ]);
    const item = encodeBatchFrame([
      { op: Op.Set, key: "k", value: new Uint8Array(0), ttl: 0.5 },
    ]);
    expect(item[HEADER_LEN + 4]).toBe(Op.SetEx);
    expect(item[HEADER_LEN + 4 + HEADER_LEN]).toBe(1);
  });

  test("a set with a ttl and a window is a SETXF: u32 window after the ttl", () => {
    const f = encodeSetFrame("k", new Uint8Array([2]), 1500, 200);
    expect([...f]).toEqual([
      8,
      ...le32(8 + 4 + 4 + 1 + 1),
      ...le32(1500),
      ...le32(0),
      ...le32(200),
      ...le32(1),
      0x6b,
      2,
    ]);
    // No window is a SETEX, and no TTL a SET whatever the window.
    expect(encodeSetFrame("k", new Uint8Array(0), 1500, 0)[0]).toBe(Op.SetEx);
    expect(encodeSetFrame("k", new Uint8Array(0), 0, 200)[0]).toBe(Op.Set);
    const b = encodeBatchFrame([
      { op: Op.Set, key: "k", value: new Uint8Array([9]), ttl: 300, early: 7 },
      { op: Op.Set, key: "p", value: new Uint8Array([8]), ttl: 300, early: 0 },
    ]);
    const setxf = [8, ...le32(8 + 4 + 4 + 1 + 1), ...le32(300), ...le32(0)];
    const setex = [7, ...le32(8 + 4 + 1 + 1), ...le32(300), ...le32(0)];
    expect([...b]).toEqual([
      6,
      ...le32(4 + setxf.length + 10 + setex.length + 6),
      ...le32(2),
      ...setxf,
      ...le32(7),
      ...le32(1),
      0x6b,
      9,
      ...setex,
      ...le32(1),
      0x70,
      8,
    ]);
  });

  test("expire carries a u64 ttl before its key; persist and ttl the key alone", () => {
    const e = encodeExpireFrame("k", 1500);
    expect([...e]).toEqual([
      13,
      ...le32(8 + 1),
      ...le32(1500),
      ...le32(0),
      0x6b,
    ]);
    expect([...encodeExpireFrame("k", 2 ** 33)]).toEqual([
      13,
      ...le32(9),
      ...le32(0),
      ...le32(2),
      0x6b,
    ]);
    const p = encodeKeyFrame(Op.Persist, "k");
    expect([...p]).toEqual([14, ...le32(1), 0x6b]);
    const t = encodeKeyFrame(Op.Ttl, "k");
    expect([...t]).toEqual([15, ...le32(1), 0x6b]);
    const b = encodeBatchFrame([
      { op: Op.Expire, key: "k", ttl: 1500 },
      { op: Op.Persist, key: "k" },
      { op: Op.Ttl, key: "k" },
    ]);
    expect([...b]).toEqual([
      6,
      ...le32(4 + e.length + p.length + t.length),
      ...le32(3),
      ...e,
      ...p,
      ...t,
    ]);
    expect(decodeTtlMs(new Uint8Array([...le32(7), ...le32(1)]))).toBe(
      2 ** 32 + 7,
    );
    expect(() => decodeTtlMs(new Uint8Array(7))).toThrow(DecodeError);
    // 0 would be no expiry on the wire: an expire built by hand cannot send it.
    for (const ttl of [0, -1, Number.NaN, 2 ** 53]) {
      expect(() => encodeExpireFrame("k", ttl)).toThrow(RangeError);
      expect(() =>
        encodeBatchFrame([{ op: Op.Expire, key: "k", ttl }]),
      ).toThrow(RangeError);
    }
    expect([...encodeExpireFrame("k", 0.5)]).toEqual([
      ...encodeExpireFrame("k", 1),
    ]);
  });

  test("incr and decr carry an i64 delta and a u64 ttl before their key", () => {
    const i = encodeIncrFrame(Op.Incr, "k", -2, 1500);
    expect([...i]).toEqual([
      17,
      ...le32(16 + 1),
      ...le32(0xffff_fffe),
      ...le32(0xffff_ffff),
      ...le32(1500),
      ...le32(0),
      0x6b,
    ]);
    const d = encodeIncrFrame(Op.Decr, "k", 2 ** 33 + 1);
    expect([...d]).toEqual([
      18,
      ...le32(17),
      ...le32(1),
      ...le32(2),
      ...le32(0),
      ...le32(0),
      0x6b,
    ]);
    // Halves that a wrong carry would get wrong.
    for (const n of [-(2 ** 32), -(2 ** 33) - 1, Number.MIN_SAFE_INTEGER]) {
      const f = encodeIncrFrame(Op.Incr, "", n);
      expect(decodeIncr(f.subarray(HEADER_LEN, HEADER_LEN + 8))).toBe(n);
    }
    const b = encodeBatchFrame([
      { op: Op.Incr, key: "k", delta: -2, ttl: 1500 },
      { op: Op.Decr, key: "k", delta: 2 ** 33 + 1, ttl: 0 },
    ]);
    expect([...b]).toEqual([
      6,
      ...le32(4 + i.length + d.length),
      ...le32(2),
      ...i,
      ...d,
    ]);
    expect(() => decodeIncr(new Uint8Array(7))).toThrow(DecodeError);
  });

  test("a take carries each bucket's limits before its key", () => {
    const f = encodeTakeFrame([
      { key: "a", capacity: 3, refillEveryMs: 2 ** 32 },
      { key: new Uint8Array([9]), capacity: 0xffff_ffff, refillEveryMs: 0.3 },
    ]);
    const us = 2 ** 32 * 1000;
    expect([...f]).toEqual([
      16,
      ...le32(4 + 2 * (4 + 8 + 4 + 1)),
      ...le32(2),
      ...le32(3),
      ...le32(us % 2 ** 32),
      ...le32(Math.floor(us / 2 ** 32)),
      ...le32(1),
      0x61,
      ...le32(0xffff_ffff),
      ...le32(300),
      ...le32(0),
      ...le32(1),
      9,
    ]);
    const good = { key: "k", capacity: 1, refillEveryMs: 1 };
    for (const bad of [
      [],
      Array.from({ length: 17 }, () => good),
      ...[0, -1, 1.5, Number.NaN, 2 ** 32].map((capacity) => [
        { ...good, capacity },
      ]),
      ...[0, -1, Number.NaN, Number.POSITIVE_INFINITY].map((refillEveryMs) => [
        { ...good, refillEveryMs },
      ]),
      [{ ...good, key: "\ud800" }],
    ]) {
      expect(() => encodeTakeFrame(bad)).toThrow(RangeError);
    }

    const reply = [...le32(7), ...le32(1), ...le32(1), ...le32(4), ...le32(5)];
    expect(decodeTake(new Uint8Array(reply), 2)).toEqual({
      retryUs: 2 ** 32 + 7,
      refusedBy: 1,
      remaining: [4, 5],
    });
    for (const n of [1, 3]) {
      expect(() => decodeTake(new Uint8Array(reply), n)).toThrow(DecodeError);
    }
    // A place past the last bucket names none.
    expect(() => decodeTake(new Uint8Array(reply.slice(0, 16)), 1)).toThrow(
      DecodeError,
    );
  });

  test("an add carries a SETXF body under its own op, ttl and window or not", () => {
    const f = encodeAddFrame("k", new Uint8Array([2]), 1500, 200);
    expect([...f]).toEqual([
      12,
      ...le32(8 + 4 + 4 + 1 + 1),
      ...le32(1500),
      ...le32(0),
      ...le32(200),
      ...le32(1),
      0x6b,
      2,
    ]);
    const bare = [12, ...le32(8 + 4 + 4 + 1 + 1), ...le32(0), ...le32(0)];
    expect([...encodeAddFrame("k", new Uint8Array([2]))]).toEqual([
      ...bare,
      ...le32(0),
      ...le32(1),
      0x6b,
      2,
    ]);
    const b = encodeBatchFrame([
      {
        op: Op.Add,
        key: "k",
        value: new Uint8Array([2]),
        ttl: 1500,
        early: 200,
      },
      { op: Op.Add, key: "k", value: new Uint8Array([2]) } as AddOp,
    ]);
    expect([...b]).toEqual([
      6,
      ...le32(4 + 2 * f.length),
      ...le32(2),
      ...f,
      ...bare,
      ...le32(0),
      ...le32(1),
      0x6b,
      2,
    ]);
    expect(Status[8]).toBe("Exists");
  });

  test("earlyMs rounds up, caps at u32 and needs a ttl", () => {
    expect(earlyMs(undefined, 0)).toBe(0);
    expect(earlyMs(undefined, 100)).toBe(0);
    expect(earlyMs(0, 100)).toBe(0);
    expect(earlyMs(0.2, 100)).toBe(1);
    expect(earlyMs(2 ** 40, 100)).toBe(0xffff_ffff);
    expect(() => earlyMs(5, 0)).toThrow(RangeError);
    for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => earlyMs(bad, 100)).toThrow(RangeError);
    }
  });

  test("a raw window past u32 is capped, not wrapped round to none", () => {
    // 2^32 would wrap to 0, a SETEX; capped it stays a SETXF.
    const f = encodeSetFrame("k", new Uint8Array(0), 100, 2 ** 32);
    expect([...f.subarray(HEADER_LEN + 8, HEADER_LEN + 12)]).toEqual(
      le32(0xffff_ffff),
    );
    const b = encodeBatchFrame([
      {
        op: Op.Set,
        key: "k",
        value: new Uint8Array(0),
        ttl: 100,
        early: 2 ** 40,
      },
    ]);
    const at = HEADER_LEN + 4 + HEADER_LEN + 8;
    expect([...b.subarray(at, at + 4)]).toEqual(le32(0xffff_ffff));
  });

  test("requests the server would refuse are refused here", () => {
    const big = new Uint8Array(MAX_FRAME);
    expect(() => encodeSetFrame("k", big)).toThrow(RangeError);
    expect(() =>
      encodeBatchFrame([{ op: Op.Set, key: "k", value: big }]),
    ).toThrow(RangeError);
    expect(encodeKeyFrame(Op.Get, new Uint8Array(MAX_FRAME)).length).toBe(
      HEADER_LEN + MAX_FRAME,
    );
    expect(() => encodeKeyFrame(Op.Get, new Uint8Array(MAX_FRAME + 1))).toThrow(
      RangeError,
    );
  });

  test("ttlMs rounds up to whole milliseconds and refuses nonsense", () => {
    expect(ttlMs(undefined)).toBe(0);
    expect(ttlMs(null as unknown as undefined)).toBe(0);
    expect(ttlMs(0)).toBe(1);
    expect(ttlMs(0.2)).toBe(1);
    expect(ttlMs(1.5)).toBe(2);
    expect(ttlMs(60_000)).toBe(60_000);
    for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 60]) {
      expect(() => ttlMs(bad)).toThrow(RangeError);
    }
  });

  test("leaseMs rounds up, caps at u32 and refuses nonsense", () => {
    expect(leaseMs(1.5)).toBe(2);
    expect(leaseMs(2 ** 40)).toBe(2 ** 32 - 1);
    for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => leaseMs(bad)).toThrow(RangeError);
    }
  });

  test("a string key longer than any before it", () => {
    const k = "é".repeat(5000);
    expect([...encodeKeyFrame(Op.Get, k).subarray(HEADER_LEN)]).toEqual([
      ...toBytes(k),
    ]);
  });

  test("the wait of a retry is a u32, and nothing else", () => {
    expect(decodeRetryMs(new Uint8Array(le32(70_000)))).toBe(70_000);
    expect(() => decodeRetryMs(new Uint8Array(3))).toThrow(DecodeError);
  });

  test("batch frame nests one frame per item", () => {
    const f = encodeBatchFrame([
      { op: Op.Get, key: "a" },
      { op: Op.Set, key: "k", value: new Uint8Array([9]) },
      { op: Op.Del, key: "" },
    ]);
    const get = [1, ...le32(1), 0x61];
    const set = [2, ...le32(4 + 1 + 1), ...le32(1), 0x6b, 9];
    const del = [3, ...le32(0)];
    expect([...f]).toEqual([
      6,
      ...le32(4 + get.length + set.length + del.length),
      ...le32(3),
      ...get,
      ...set,
      ...del,
    ]);
    expect([...encodeBatchFrame([])]).toEqual([6, ...le32(4), ...le32(0)]);
  });

  test("a batch set with a ttl is a SETEX item", () => {
    const f = encodeBatchFrame([
      { op: Op.Set, key: "k", value: new Uint8Array([9]), ttl: 300 },
      { op: Op.Set, key: "p", value: new Uint8Array([8]), ttl: 0 },
    ]);
    const setex = [7, ...le32(8 + 4 + 1 + 1), ...le32(300), ...le32(0)];
    const set = [2, ...le32(4 + 1 + 1), ...le32(1), 0x70, 8];
    expect([...f]).toEqual([
      6,
      ...le32(4 + setex.length + 6 + set.length),
      ...le32(2),
      ...setex,
      ...le32(1),
      0x6b,
      9,
      ...set,
    ]);
  });

  test("raw frame and utf-8 strings", () => {
    const f = encodeRawFrame(Op.Auth, new TextEncoder().encode("é"));
    expect([...f]).toEqual([4, ...le32(2), 0xc3, 0xa9]);
    expect(encodeKeyFrame(Op.Get, "é").length).toBe(HEADER_LEN + 2);
  });

  test("a string key with a lone surrogate is refused, not collapsed to U+FFFD", () => {
    // Each would encode as ef bf bd: two keys sharing one entry.
    for (const key of ["\ud800", "a\udc00", "😀".slice(0, 1)]) {
      expect(() => encodeKeyFrame(Op.Get, key)).toThrow(LONE_SURROGATE);
      expect(() => encodeSetFrame(key, new Uint8Array(0))).toThrow(
        LONE_SURROGATE,
      );
      expect(() => encodeBatchFrame([{ op: Op.Del, key }])).toThrow(
        LONE_SURROGATE,
      );
      expect(() => toBytes(key)).toThrow(LONE_SURROGATE);
    }
    // A whole surrogate pair is an ordinary character.
    expect([...encodeKeyFrame(Op.Get, "😀").subarray(HEADER_LEN)]).toEqual([
      0xf0, 0x9f, 0x98, 0x80,
    ]);
  });

  test("rejects too many items", () => {
    const items = new Array(MAX_ITEMS + 1).fill({ op: Op.Get, key: "" });
    expect(() => encodeBatchFrame(items)).toThrow(RangeError);
  });
});

describe("decode", () => {
  test("replies", () => {
    const body = new Uint8Array([
      ...le32(3),
      Status.Ok,
      ...le32(1),
      0x78,
      Status.NotFound,
      ...le32(0),
      Status.TooLarge,
      ...le32(2),
      0x6e,
      0x6f,
    ]);
    const r = decodeReplies(body);
    expect(r.length).toBe(3);
    expect(must(r[0]).status).toBe(Status.Ok);
    expect([...must(r[0]).body]).toEqual([0x78]);
    expect(must(r[1])).toEqual({
      status: Status.NotFound,
      body: new Uint8Array(0),
    });
    expect([...must(r[2]).body]).toEqual([0x6e, 0x6f]);
    expect(decodeReplies(new Uint8Array(le32(0)))).toEqual([]);
  });

  test("rejects malformed", () => {
    expect(() => decodeReplies(new Uint8Array([1, 0]))).toThrow(DecodeError);
    expect(() =>
      decodeReplies(new Uint8Array([...le32(1), 0, ...le32(100)])),
    ).toThrow(NEEDED_100);
    expect(() => decodeReplies(new Uint8Array([...le32(0), 9]))).toThrow(
      TRAILING_1,
    );
  });
});

describe("identity", () => {
  /** An answer to AUTH: `u64 instance`, `u8 log`, name, zone, version. */
  const body = (name: string, zone: string, log = 1) =>
    new Uint8Array([
      ...[0xff, 1, 0, 0, 0, 0, 0, 0, log],
      ...le32(name.length),
      ...Buffer.from(name),
      ...le32(zone.length),
      ...Buffer.from(zone),
      ...Buffer.from("1.2.3"),
    ]);

  test("is an instance, a name, a zone, and whether there is a log", () => {
    const who = {
      name: "cache-0",
      zone: "eu/a",
      instance: "00000000000001ff",
      hasLog: true,
    };
    expect(decodeIdentity(body("cache-0", "eu/a"))).toEqual(who);
    expect(decodeIdentity(body("cache-0", "eu/a", 0))).toEqual({
      ...who,
      hasLog: false,
    });
  });

  test("is refused if it is none, cut short or not a label", () => {
    for (const bad of [
      new Uint8Array(0),
      body("a", "b").subarray(0, 15),
      body("", "b"),
      body("a", "b c"),
      body("a".repeat(256), "b"),
    ]) {
      expect(() => decodeIdentity(bad)).toThrow(DecodeError);
    }
  });

  test("a lease token is 64 bits of the server's", () => {
    const token = new Uint8Array([...Array(7).fill(0xff), 2]);
    expect(decodeLeaseToken(token)).toBe((3n << 56n) - 1n);
    expect(() => decodeLeaseToken(token.subarray(4))).toThrow(DecodeError);
    const f = encodeLeaseSetFrame("k", new Uint8Array(0), 3n << 56n, 0, 0);
    expect([...f.subarray(HEADER_LEN, HEADER_LEN + 8)]).toEqual([
      ...Array(7).fill(0),
      3,
    ]);
  });
});

describe("FrameReader", () => {
  test("reassembles frames split across chunks", () => {
    const r = new FrameReader();
    const frame = [0, ...le32(3), 7, 8, 9];
    const all = new Uint8Array([...frame, ...frame, 1, ...le32(0)]);
    const got: number[][] = [];
    for (let i = 0; i < all.length; i++) {
      r.push(all.subarray(i, i + 1));
      for (let f = r.next(); f; f = r.next()) got.push([f.status, ...f.body]);
    }
    expect(got).toEqual([[0, 7, 8, 9], [0, 7, 8, 9], [1]]);
  });

  test("body outlives later pushes", () => {
    const r = new FrameReader();
    r.push(new Uint8Array([0, ...le32(1), 42]));
    const f = must(r.next());
    r.push(new Uint8Array([0, ...le32(1), 43]));
    r.next();
    expect([...f.body]).toEqual([42]);
  });

  test("a body whole in one chunk is a plain view of it, the rest are copies", () => {
    const r = new FrameReader();
    const chunk = Buffer.from([0, ...le32(1), 42, 0, ...le32(2), 43]);
    r.push(chunk);
    const { body } = must(r.next());
    expect(Buffer.isBuffer(body)).toBe(false);
    expect([...body]).toEqual([42]);
    expect(body.buffer).toBe(chunk.buffer);
    expect(r.next()).toBeNull();
    r.push(Buffer.from([44]));
    const split = must(r.next()).body;
    expect([...split]).toEqual([43, 44]);
    expect(split.buffer.byteLength).toBe(2);
  });

  test("grows past the initial buffer", () => {
    const r = new FrameReader();
    const big = new Uint8Array(1 << 20).fill(5);
    r.push(new Uint8Array([0, ...le32(big.length)]));
    expect(r.next()).toBeNull();
    for (let off = 0; off < big.length; off += 100_000)
      r.push(big.subarray(off, off + 100_000));
    const f = must(r.next());
    expect(f.body.length).toBe(big.length);
    expect(f.body[big.length - 1]).toBe(5);
  });

  test("takes chunks pushed without a read in between", () => {
    const r = new FrameReader();
    r.push(new Uint8Array([0, ...le32(1), 1, 0]));
    expect(must(r.next()).body).toEqual(Uint8Array.of(1));
    r.push(new Uint8Array([...le32(2), 2]));
    r.push(new Uint8Array([3, 0, ...le32(1), 4]));
    expect(must(r.next()).body).toEqual(Uint8Array.of(2, 3));
    expect(must(r.next()).body).toEqual(Uint8Array.of(4));
    expect(r.next()).toBeNull();
  });

  test("makes room at the front of its buffer before it grows", () => {
    const r = new FrameReader();
    const body = new Uint8Array(20_000).map((_, i) => i);
    const frames = Array.from({ length: 9 }, () => [
      ...[0, ...le32(body.length)],
      ...body,
    ]).flat();
    let read = 0;
    // Chunks that never end where a frame does.
    for (let at = 0; at < frames.length; at += 30_001) {
      r.push(Uint8Array.from(frames.slice(at, at + 30_001)));
      for (let f = r.next(); f; f = r.next()) {
        expect(f.body).toEqual(body);
        read++;
      }
    }
    expect(read).toBe(9);
  });

  test("rejects oversized frames", () => {
    const r = new FrameReader(16);
    r.push(new Uint8Array([0, ...le32(17)]));
    expect(() => r.next()).toThrow(EXCEEDS_16);
  });

  test("a length of 2^31 or more is too large, not negative", () => {
    for (const len of [2 ** 31, 2 ** 32 - 1]) {
      const r = new FrameReader();
      r.push(new Uint8Array([0, ...le32(len), 1, 2, 3]));
      expect(() => r.next()).toThrow(`response of ${len} bytes`);
    }
  });
});
