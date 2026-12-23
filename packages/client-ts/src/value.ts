import {
  Decoder,
  Encoder,
  ExtensionCodec,
  DecodeError as MsgpackError,
} from "@msgpack/msgpack";

/** Leaf types a value may contain. */
export type Primitive =
  null | boolean | number | bigint | string | Uint8Array | Date;

/** Anything the client can store: msgpack-representable data. */
export type Value =
  Primitive | readonly Value[] | { readonly [key: string]: Value };

/**
 * `T` if every part of it is msgpack-representable, otherwise a type nothing
 * is assignable to. Unlike a plain `Value` constraint this accepts interfaces
 * and class instances, which lack the implicit index signature `Value` needs.
 */
export type Encodable<T> = T extends Primitive
  ? T
  : T extends readonly (infer U)[]
    ? readonly Encodable<U>[]
    : T extends (...args: never[]) => unknown
      ? never
      : T extends object
        ? { readonly [K in keyof T]: Encodable<T[K]> }
        : never;

/**
 * Extension type carrying a `bigint` as its decimal string, so integers of
 * any size survive. Used for a `bigint` that a plain number could also hold
 * (a safe integer) and for one past 64 bits; any other `bigint` is written as
 * msgpack's own int64/uint64, which `rmp-serde` reads as `i64`/`u64`.
 */
export const BIGINT_EXT = 0;

/**
 * First byte of a value stored LZ4-compressed: the one byte the MessagePack
 * format never uses, so no plain value starts with it.
 */
export const LZ4_MARK = 0xc1;

const utf8 = new TextEncoder();
const utf8d = new TextDecoder();

const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE = -MAX_SAFE;
const MAX_U64 = (1n << 64n) - 1n;
const MIN_I64 = -(1n << 63n);

/**
 * Whether `v` goes out as msgpack int64/uint64: in 64-bit range but not a
 * safe integer. Safe ones stay on the extension so that they come back as a
 * `bigint` rather than a number; see {@link exact}.
 */
function asInt64(v: bigint): boolean {
  return (v > MAX_SAFE && v <= MAX_U64) || (v < MIN_SAFE && v >= MIN_I64);
}

/**
 * A msgpack int64/uint64 as JavaScript holds it exactly: a number when it is
 * a safe integer, as every smaller msgpack integer is, otherwise a `bigint`.
 * The library's own choices are an inexact number or always a `bigint`.
 */
function exact(v: bigint): number | bigint {
  return v >= MIN_SAFE && v <= MAX_SAFE ? Number(v) : v;
}

const codec = new ExtensionCodec();
codec.register({
  type: BIGINT_EXT,
  encode: (v: unknown) =>
    typeof v === "bigint" ? utf8.encode(v.toString()) : null,
  decode: (data: Uint8Array) => BigInt(utf8d.decode(data)),
});

/**
 * The members of the library's classes that the subclasses below override or
 * call. They are private in its typings but plain methods at run time. The
 * encoder's `clone` override keeps its behaviour when the library clones it
 * for a reentrant encode (a getter that encodes, say).
 */
interface EncoderInternals {
  encode(object: unknown): Uint8Array;
  doEncode(object: unknown, depth: number): void;
  encodeObject(object: unknown, depth: number): void;
  encodeMap(object: Record<string, unknown>, depth: number): void;
  encodeString(object: string): void;
  encodeBigInt64(object: bigint): void;
  writeU8(value: number): void;
  writeU16(value: number): void;
  writeU32(value: number): void;
  bytes: Uint8Array;
  pos: number;
}
interface DecoderInternals {
  decode(bytes: Uint8Array): unknown;
  decodeUtf8String(byteLength: number, headerOffset: number): string;
  decodeBinary(byteLength: number, headOffset: number): Uint8Array;
  stateIsMapKey(): boolean;
  stack: { top(): { map: object } };
  bytes: Uint8Array;
  view: DataView;
  pos: number;
}
type Options = { extensionCodec: ExtensionCodec };

const BaseEncoder = Encoder as unknown as new (o: Options) => EncoderInternals;
const BaseDecoder = Decoder as unknown as new (
  o: Options & {
    mapKeyConverter: (this: DecoderInternals, key: unknown) => string | number;
  },
) => DecoderInternals;

class ValueEncoder extends BaseEncoder {
  override encodeObject(object: unknown, depth: number): void {
    if (typeof object === "bigint" && asInt64(object)) {
      // 0xcf for one at or above 0, 0xd3 below; the buffer is grown first.
      this.encodeBigInt64(object);
    } else if (object instanceof Date && Number.isNaN(object.getTime())) {
      // The library would write it as 1970.
      throw new RangeError("an invalid Date cannot be stored");
    } else {
      super.encodeObject(object, depth);
    }
  }
  /**
   * Without the properties that are `undefined`, as JSON does: an optional one
   * that was not set would come back as `null`, which its type does not allow.
   * The library's own option for that reads every property twice.
   */
  override encodeMap(object: Record<string, unknown>, depth: number): void {
    const keys = Object.keys(object);
    const head = this.pos;
    let size = keys.length;
    this.writeMapSize(size, size);
    for (const key of keys) {
      const value = object[key];
      if (value === undefined) {
        size--;
      } else {
        this.encodeString(key);
        this.doEncode(value, depth + 1);
      }
    }
    if (size === keys.length) return;
    const end = this.pos;
    this.pos = head;
    this.writeMapSize(size, keys.length);
    this.pos = end;
  }
  /** The head of a map of `size` entries, in the form that one of `room` takes. */
  private writeMapSize(size: number, room: number): void {
    if (room < 16) {
      this.writeU8(0x80 + size);
    } else if (room < 0x10000) {
      this.writeU8(0xde);
      this.writeU16(size);
    } else {
      this.writeU8(0xdf);
      this.writeU32(size);
    }
  }
  clone(): ValueEncoder {
    return new ValueEncoder({ extensionCodec: codec });
  }
}

/**
 * Strings longer than this, in bytes, are decoded by the runtime rather than
 * by the library, which decodes up to 200 bytes in a JavaScript loop that is
 * several times slower on ASCII (docs/performance.md, round 54). Shorter
 * ones gain little, and map keys up to 16 bytes come from the library's cache.
 */
const NATIVE_STRING_MIN = 16;

/**
 * Strings longer than this, in bytes, the library decodes with a `TextDecoder`
 * of its own, which drops a leading byte order mark: never left to it.
 */
const LIBRARY_LOOP_MAX = 200;

/** Keeps a leading byte order mark, which is part of the string. */
const strings = new TextDecoder("utf-8", { ignoreBOM: true });

const PROTO = "__proto__";
/** What the decoder makes of that name as a key; see {@link propertyName}. */
const PROTO_KEY = { name: PROTO };

class ValueDecoder extends BaseDecoder {
  // What it answers for a key goes to `propertyName` alone.
  override decodeUtf8String(byteLength: number, headerOffset: number): string {
    if (byteLength === PROTO.length) {
      const s = super.decodeUtf8String(byteLength, headerOffset);
      return s === PROTO && this.stateIsMapKey()
        ? (PROTO_KEY as unknown as string)
        : s;
    }
    const start = this.pos + headerOffset;
    const end = start + byteLength;
    const isLong = byteLength > LIBRARY_LOOP_MAX;
    if (
      byteLength > NATIVE_STRING_MIN &&
      end <= this.bytes.length &&
      // Text in another script starts with a byte above ASCII, and Node reads
      // that more slowly than the loop does.
      (isLong || (this.bytes[start] as number) < 0x80)
    ) {
      const s = strings.decode(this.bytes.subarray(start, end));
      // A replacement character may stand for a lone surrogate, which the
      // library writes in short strings and its own loop reads back.
      if (isLong || !s.includes("\ufffd")) {
        this.pos = end;
        return s;
      }
    }
    return super.decodeUtf8String(byteLength, headerOffset);
  }
  /**
   * Copied out, where the library answers a view: an answer is a view of the
   * socket's chunk itself, and a value the caller keeps would keep all of it.
   */
  override decodeBinary(byteLength: number, headOffset: number): Uint8Array {
    return new Uint8Array(super.decodeBinary(byteLength, headOffset));
  }
  readU64(): number | bigint {
    const v = this.view.getBigUint64(this.pos);
    this.pos += 8;
    return exact(v);
  }
  readI64(): number | bigint {
    const v = this.view.getBigInt64(this.pos);
    this.pos += 8;
    return exact(v);
  }
  // No `clone` override, unlike the encoder: a decode is only re-entered
  // from its own extension decoders, and ours never decodes a value.
}

/**
 * What an object calls the entry of a map under `key`. The library's own takes
 * strings and numbers alone, and an integer that is not a safe one, such as a
 * `u64` of a Rust map, is a `bigint` here.
 *
 * The library refuses the key `__proto__`, since assigning it would set the
 * object's prototype. An object can have it all the same, as `JSON.parse` shows,
 * and one that was stored has to be read: made a property of its own first, it
 * is one like any other.
 */
function propertyName(this: DecoderInternals, key: unknown): string | number {
  if (typeof key === "string" || typeof key === "number") return key;
  if (key === PROTO_KEY) {
    Object.defineProperty(this.stack.top().map, PROTO, {
      configurable: true,
      enumerable: true,
      value: undefined,
      writable: true,
    });
    return PROTO;
  }
  if (typeof key === "bigint") return key.toString();
  throw new MsgpackError(
    `The type of key must be string or number but ${typeof key}`,
  );
}

/** The largest buffer the encoder keeps for good, in bytes. */
const ENCODER_KEPT = 8 << 20;
/** After how many values that did not need it a larger one goes: one made anew
 * for each of a row of large values costs more than all else about them. */
const ENCODER_SPARED = 64;

// Shared instances: the per-call `encode`/`decode` helpers build a fresh
// Encoder (2 KiB buffer) or Decoder per value, costing more than small values
// themselves. Reentrant use is safe: the library clones itself when re-entered.
let encoder = new ValueEncoder({ extensionCodec: codec });
/** The values in a row that the large buffer of `encoder` was not needed for. */
let spared = 0;
const decoder = new ValueDecoder({
  extensionCodec: codec,
  mapKeyConverter: propertyName,
});

/**
 * Encode a value as MessagePack (plain, readable by any decoder; `bigint` as
 * int64/uint64 or via {@link BIGINT_EXT}). A property that is `undefined` is
 * left out.
 */
export function encodeValue(value: unknown): Uint8Array {
  // One grown for a large value, up to twice its size, is not kept for good.
  if (encoder.bytes.length > ENCODER_KEPT && ++spared > ENCODER_SPARED) {
    encoder = new ValueEncoder({ extensionCodec: codec });
    spared = 0;
  }
  const bytes = encoder.encode(value);
  if (bytes.length > ENCODER_KEPT / 2) spared = 0;
  return bytes;
}

/**
 * Decode MessagePack produced by {@link encodeValue} (or any other encoder).
 * An int64/uint64 that is not a safe integer decodes as a `bigint`, so a
 * 64-bit value another client wrote is never rounded.
 */
export function decodeValue<T>(bytes: Uint8Array): T {
  return decoder.decode(bytes) as T;
}
