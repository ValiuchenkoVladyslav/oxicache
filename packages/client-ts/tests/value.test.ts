import { describe, expect, spyOn, test } from "bun:test";
import { decode, Encoder } from "@msgpack/msgpack";
import { BIGINT_EXT, decodeValue, encodeValue } from "../src/value";

const KEY = /type of key/;

const rt = <T>(v: T): T => decodeValue<T>(encodeValue(v));

describe("value codec", () => {
  test("primitives round-trip", () => {
    expect(rt(null)).toBeNull();
    expect(rt(true)).toBe(true);
    expect(rt(0)).toBe(0);
    expect(rt(-1)).toBe(-1);
    expect(rt(1.5)).toBe(1.5);
    expect(rt(2 ** 53)).toBe(2 ** 53);
    expect(rt(NaN)).toBeNaN();
    expect(rt(Infinity)).toBe(Infinity);
    expect(rt("")).toBe("");
    expect(rt("héllo wörld ✓")).toBe("héllo wörld ✓");
    expect(rt(5n)).toBe(5n);
    expect(rt(2n ** 63n - 1n)).toBe(2n ** 63n - 1n);
    expect(rt(-(2n ** 63n))).toBe(-(2n ** 63n));
  });

  test("a long string keeps its byte order mark", () => {
    const csv = `\ufeffid,name\n${"7,alice\n".repeat(100)}`;
    // Compared as a boolean: a diff would not show what is missing.
    expect(decodeValue<string>(encodeValue(csv)) === csv).toBe(true);
    expect(decodeValue<unknown>(encodeValue({ [csv]: [csv] }))).toEqual({
      [csv]: [csv],
    });
  });

  test("an invalid date is refused, and does no harm to what comes next", () => {
    expect(() => encodeValue({ at: new Date("garbage") })).toThrow(RangeError);
    const at = new Date(1234);
    expect(decodeValue<unknown>(encodeValue({ at }))).toEqual({ at });
  });

  test("strings of every length and script round-trip", () => {
    const seeds = [
      "a",
      "ab é",
      "жук ",
      "漢字",
      "x😀",
      "\ufeffbom",
      "\ufffd is itself",
      "lone \ud800 high",
      "lone low \udc00",
    ];
    for (const seed of seeds) {
      for (let n = 1; n <= 40; n++) {
        // Half a surrogate pair survives only in the strings the library
        // encodes itself, up to 50 UTF-16 units.
        const s = seed.repeat(n).slice(0, 50);
        expect(rt(s)).toBe(s);
        expect(rt({ [s]: [s, s] })).toEqual({ [s]: [s, s] });
      }
    }
    for (const seed of seeds.slice(0, 5)) {
      const s = seed.repeat(300);
      expect(rt([s, 1])).toEqual([s, 1]);
    }
  });

  test("a string cut short is an error", () => {
    const b = encodeValue("a string longer than sixteen bytes");
    for (let n = 1; n < b.length; n++) {
      expect(() => decodeValue(b.slice(0, n))).toThrow();
    }
  });

  test("binary is preserved byte for byte", () => {
    const b = new Uint8Array([0, 1, 2, 255, 128]);
    // A copy: what it is decoded from may be a view of a socket's chunk.
    const from = Buffer.from(encodeValue(b));
    const own = decodeValue<Uint8Array>(from);
    from.fill(0);
    expect(Buffer.isBuffer(own)).toBe(false);
    expect(own.buffer.byteLength).toBe(b.length);
    expect(own).toEqual(b);
    const got = rt(b);
    expect(got).toBeInstanceOf(Uint8Array);
    expect([...got]).toEqual([...b]);
    const big = new Uint8Array(1 << 20).map((_, i) => i & 255);
    expect(Buffer.from(rt(big)).equals(Buffer.from(big))).toBe(true);
  });

  test("dates round-trip with millisecond precision", () => {
    const d = new Date("2026-08-29T12:34:56.789Z");
    const got = rt(d);
    expect(got).toBeInstanceOf(Date);
    expect(got.getTime()).toBe(d.getTime());
  });

  test("nested objects and arrays", () => {
    const v = {
      id: 7,
      name: "x",
      tags: ["a", "b"],
      nested: { deep: [1, [2, [3, null]]], bin: new Uint8Array([9]) },
      empty: {},
      list: [] as number[],
    };
    const got = rt(v);
    expect(got.id).toBe(7);
    expect(got.tags).toEqual(["a", "b"]);
    expect(got.nested.deep).toEqual([1, [2, [3, null]]]);
    expect([...got.nested.bin]).toEqual([9]);
    expect(got.empty).toEqual({});
    expect(got.list).toEqual([]);
    expect(Object.keys(got)).toEqual(Object.keys(v));
  });

  test("class instances become plain objects", () => {
    class P {
      constructor(
        public x: number,
        public y: number,
      ) {}
    }
    expect(rt(new P(1, 2))).toEqual({ x: 1, y: 2 });
  });

  test("a property that is undefined is left out", () => {
    class User {
      // Every instance has it, set or not.
      nick?: string;
      constructor(public id: number) {}
    }
    const back = rt(new User(7));
    expect(back.nick).toBeUndefined();
    expect(Object.keys(back)).toEqual(["id"]);
    expect([...encodeValue({ a: undefined, b: { c: undefined } })]).toEqual([
      0x81, 0xa1, 0x62, 0x80,
    ]);
    // In every form of a map's length, and with more behind it.
    for (const n of [15, 16, 17, 0xffff, 0x10000]) {
      const some = Array.from({ length: n }, (_, i) => [`k${i}`, i] as const);
      const holes = Object.fromEntries(
        some.map(([k, i]) => [k, i % 3 === 0 ? undefined : i]),
      );
      const filled = Object.fromEntries(some.filter(([, i]) => i % 3 !== 0));
      expect(rt<unknown>([holes, "next"])).toEqual([filled, "next"]);
      expect(Object.keys(rt(holes))).toEqual(Object.keys(filled));
    }
    // An array has a place for it.
    expect(rt<unknown>([undefined, 1])).toEqual([null, 1]);
  });

  test("bigints travel as a decimal-string extension of any size", () => {
    const huge = 2n ** 200n + 7n;
    expect(rt(huge)).toBe(huge);
    expect(rt(-huge)).toBe(-huge);
    const raw = encodeValue(5n);
    expect(raw[0]).toBe(0xd4); // fixext 1
    expect(raw[1]).toBe(BIGINT_EXT);
    expect(raw[2]).toBe(0x35); // "5"
    // Plain numbers keep msgpack's own integer formats, so a decoder
    // without the extension reads them as numbers, never as bigints.
    expect(decode(encodeValue(2 ** 40))).toBe(2 ** 40);
    expect(rt(2 ** 40)).toBe(2 ** 40);
  });

  test("64-bit integers are exact both ways, as rmp-serde writes and reads them", () => {
    const u64 = (hex: string) =>
      new Uint8Array([0xcf, ...Buffer.from(hex, "hex")]);
    const i64 = (hex: string) =>
      new Uint8Array([0xd3, ...Buffer.from(hex, "hex")]);
    // What rmp-serde writes for a u64 or i64 past 32 bits: a safe integer
    // is a number, as every smaller msgpack integer is; anything else a
    // bigint, never a rounded number.
    expect(decodeValue(u64("0000000100000000"))).toBe(2 ** 32);
    expect(decodeValue(u64("001fffffffffffff"))).toBe(2 ** 53 - 1);
    expect(decodeValue(u64("0020000000000001"))).toBe(2n ** 53n + 1n);
    expect(decodeValue(u64("ffffffffffffffff"))).toBe(2n ** 64n - 1n);
    expect(decodeValue(i64("fffffffffffffffe"))).toBe(-2);
    expect(decodeValue(i64("ffe0000000000001"))).toBe(-(2 ** 53 - 1));
    expect(decodeValue(i64("ffdfffffffffffff"))).toBe(-(2n ** 53n) - 1n);
    expect(decodeValue(i64("8000000000000000"))).toBe(-(2n ** 63n));
    expect(
      decodeValue(new Uint8Array([0x91, ...u64("8000000000000000")])),
    ).toEqual([2n ** 63n]);
    // A bigint a plain number cannot hold goes out as int64/uint64, which
    // rmp-serde reads as u64/i64 and which comes back as the same bigint.
    expect([...encodeValue(2n ** 63n - 1n)]).toEqual([
      ...u64("7fffffffffffffff"),
    ]);
    expect([...encodeValue(2n ** 64n - 1n)]).toEqual([
      ...u64("ffffffffffffffff"),
    ]);
    expect([...encodeValue(-(2n ** 63n))]).toEqual([
      ...i64("8000000000000000"),
    ]);
    expect([...encodeValue(2n ** 53n)]).toEqual([...u64("0020000000000000")]);
    for (const v of [2n ** 53n, 2n ** 64n - 1n, -(2n ** 53n), -(2n ** 63n)]) {
      expect(rt(v)).toBe(v);
      expect(rt({ v }).v).toBe(v);
    }
    // Safe bigints and those past 64 bits stay on the extension, so that
    // they too come back as bigints.
    expect(encodeValue(2n ** 53n - 1n)[1]).toBe(BIGINT_EXT);
    expect(encodeValue(2n ** 64n)[2]).toBe(BIGINT_EXT);
    expect(encodeValue(-(2n ** 63n) - 1n)[2]).toBe(BIGINT_EXT);
  });

  test("integer keys of any size, as of a Rust map, are property names", () => {
    const max = [0xcf, 255, 255, 255, 255, 255, 255, 255, 255];
    expect(
      decodeValue<unknown>(new Uint8Array([0x82, 7, 1, ...max, 2])),
    ).toEqual({ 7: 1, "18446744073709551615": 2 });
    // One that no property can be called.
    expect(() => decodeValue(new Uint8Array([0x81, 0xc3, 1]))).toThrow(KEY);
  });

  test("a key called __proto__ is a property like any other", () => {
    const json =
      '{"a":1,"__proto__":{"isAdmin":true,"__proto__":[2]},"b":"__proto__"}';
    const back = rt(JSON.parse(json));
    expect(JSON.stringify(back)).toBe(json);
    expect(Object.getPrototypeOf(back)).toBe(Object.prototype);
    expect(back.isAdmin).toBeUndefined();
    expect(rt("__proto__")).toBe("__proto__");
  });

  test("an encode re-entered from a getter still writes int64", () => {
    let inner: Uint8Array = new Uint8Array(0);
    const v = {
      get x() {
        inner = encodeValue(2n ** 60n);
        return 1;
      },
    };
    expect(rt(v)).toEqual({ x: 1 });
    expect(inner[0]).toBe(0xcf);
  });

  test("emits standard msgpack", () => {
    expect([...encodeValue({ a: 1 })]).toEqual([0x81, 0xa1, 0x61, 0x01]);
    expect([...encodeValue([1, "b", null])]).toEqual([
      0x93, 0x01, 0xa1, 0x62, 0xc0,
    ]);
    expect([...encodeValue(new Uint8Array([1, 2]))]).toEqual([
      0xc4, 0x02, 0x01, 0x02,
    ]);
  });

  test("a large value does not leave its buffer behind", () => {
    // Asked of the encoder in use, and not of the garbage collector: that may
    // take what is left on the stack for a use of the one that was let go.
    const held = () => {
      const encode = spyOn(Encoder.prototype, "encode");
      encodeValue(1);
      const [encoder] = encode.mock.contexts;
      encode.mockRestore();
      return (encoder as unknown as { bytes: Uint8Array }).bytes.length;
    };
    const small = () => {
      for (let i = 0; i < 100; i++) expect(rt(i)).toBe(i);
    };
    encodeValue("x".repeat(64 << 20));
    // Not at once, as the next may be large too.
    expect(held()).toBeGreaterThan(64 << 20);
    small();
    expect(held()).toBeLessThan(1 << 20);
    // Nor does one that is refused halfway.
    const wrong = ["x".repeat(64 << 20), () => 1];
    expect(() => encodeValue(wrong)).toThrow();
    expect(held()).toBeGreaterThan(64 << 20);
    small();
    expect(held()).toBeLessThan(1 << 20);
  });

  test("decoding garbage throws", () => {
    expect(() => decodeValue(new Uint8Array(0))).toThrow();
    expect(() => decodeValue(new Uint8Array([0xa5, 0x61]))).toThrow();
    expect(() => decodeValue(new Uint8Array([0x92, 0x01]))).toThrow();
  });
});
