/**
 * Binary wire format shared with the Rust server and client.
 * Every integer is little-endian; values are opaque bytes.
 *
 *   request  := u8 op, u32 len, body      response := u8 status, u32 len, body
 *   GET(1)   key                  -> Ok value | NotFound
 *   SET(2)   u32 klen, key, value -> Ok
 *   DEL(3)   key                  -> Ok | NotFound
 *   AUTH(4)  token                -> Ok
 *   PING(5)  (body ignored)       -> Ok
 *   BATCH(6) u32 count, count × (u8 op, u32 len, body)
 *            -> Ok, u32 count, count × (u8 status, u32 len, body)
 *   SETEX(7) u64 ttl_ms, u32 klen, key, value -> Ok   (SET that expires)
 *   SETXF(8) u64 ttl_ms, u32 early_ms, u32 klen, key, value -> Ok
 *            (SETEX with probabilistic early refresh over `early_ms`)
 *   GETDEL(9) key                 -> Ok value | NotFound (DEL that answers
 *            with the value it removed)
 *   LEASEGET(10) u32 lease_ms, key -> Ok value | Lease u64 token
 *            | Retry u32 wait_ms | NotFound (GET that leases a miss)
 *   LEASESET(11) u64 token, u64 ttl_ms, u32 early_ms, u32 klen, key, value
 *            -> Ok | NotFound (the lease is gone; nothing stored)
 *   ADD(12)  u64 ttl_ms, u32 early_ms, u32 klen, key, value
 *            -> Ok | Exists (SETXF that stores only into a missing key)
 *   EXPIRE(13) u64 ttl_ms, key    -> Ok | NotFound (a cached key's TTL
 *            changed, 0 for none; the value kept: memcached's touch)
 *   PERSIST(14) key               -> Ok | NotFound (its TTL taken off)
 *   TTL(15)  key                  -> Ok u64 ttl_ms | NotFound (the time it has
 *            left, 0 for no expiry)
 *   TAKE(16) u32 count, count × (u32 capacity, u64 refill_us, u32 klen, key)
 *            -> Ok u64 retry_us, u32 refused_by, count × u32 remaining (a token
 *            from each rate limit bucket, or from none; retry_us 0 if taken)
 *   INCR(17) i64 delta, u64 ttl_ms, key -> Ok i64 sum (added to the integer
 *            the key holds, 0 if absent; the TTL only for an entry it makes)
 *   DECR(18) i64 delta, u64 ttl_ms, key -> Ok i64 difference
 */

export const HEADER_LEN = 5;
/** Largest frame body either side accepts. */
export const MAX_FRAME = 64 << 20;
/** Most items in one batch. */
export const MAX_ITEMS = 1 << 16;
/** Most buckets one take is from. */
export const MAX_BUCKETS = 16;

export enum Op {
  Get = 1,
  Set = 2,
  Del = 3,
  Auth = 4,
  /** Keeps a quiet connection open; the server ignores the body. */
  Ping = 5,
  Batch = 6,
  /** SET with a time to live in milliseconds. */
  SetEx = 7,
  /** SETEX with probabilistic early refresh (XFetch). */
  SetXf = 8,
  /** DEL that answers with the value it removed. */
  GetDel = 9,
  /** GET that leases the key to the first reader that misses it. */
  LeaseGet = 10,
  /** SETXF that stores only while the lease it names is out. */
  LeaseSet = 11,
  /** SETXF that stores only if the key is not cached. */
  Add = 12,
  /** Change a cached key's TTL, keeping its value. */
  Expire = 13,
  /** Take a cached key's TTL off. */
  Persist = 14,
  /** The time a cached key has left. */
  Ttl = 15,
  /** Take a token from each of some rate limit buckets, or from none. */
  Take = 16,
  /** Add to the integer a key holds. */
  Incr = 17,
  /** Subtract from the integer a key holds. */
  Decr = 18,
}

export enum Status {
  Ok = 0,
  BadRequest = 1,
  UnknownOp = 2,
  TooLarge = 3,
  Unauthorized = 4,
  NotFound = 5,
  /** A LEASEGET missed and won the lease; the body is its `u64` token. */
  Lease = 6,
  /** A LEASEGET missed while the lease is out; the body is a `u32` wait in ms. */
  Retry = 7,
  /** An ADD found the key cached and stored nothing; the body is empty. */
  Exists = 8,
}

/**
 * How long the TCP transport lets a connection go without a write before it
 * sends a PING: a third of the server's default idle timeout (300 s), so two
 * lost or late heartbeats still leave the connection open.
 */
export const KEEPALIVE_MS = 100_000;

/**
 * Anything accepted as a key or value. Strings are UTF-8 encoded; one with a
 * lone surrogate throws a RangeError (see {@link checkString}).
 */
export type Bin = string | Uint8Array;

const utf8 = new TextEncoder();
const utf8d = new TextDecoder();

/** The body of every response without one, such as a SET's. */
export const EMPTY = new Uint8Array(0);

/**
 * Refuse a string with a lone surrogate (half of an emoji cut in two, say).
 * UTF-8 has no form for one, so encoding would turn each into U+FFFD and
 * every such string into the same bytes: distinct keys that silently share
 * one entry.
 */
function checkString(s: string): void {
  if (!s.isWellFormed()) {
    throw new RangeError(
      "a string key must be well-formed UTF-16: it has a lone surrogate, which UTF-8 cannot carry",
    );
  }
}

export function toBytes(b: Bin): Uint8Array {
  if (typeof b !== "string") return b;
  checkString(b);
  return utf8.encode(b);
}

export class DecodeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "DecodeError";
  }
}

const U32 = 4;
const U64 = 8;

/**
 * A caller's TTL as the wire carries it, in whole milliseconds. Absent
 * (`undefined`, or `null` from untyped callers) is 0, "never expires"; any
 * number, 0 included, is rounded up to at least 1 so it cannot mean that.
 * Throws RangeError for a negative, non-finite or unsafe-integer TTL.
 */
export function ttlMs(ttl: number | undefined): number {
  if (ttl == null) return 0;
  if (!(ttl >= 0 && ttl <= Number.MAX_SAFE_INTEGER)) {
    throw new RangeError(`ttl must be a number of milliseconds, got ${ttl}`);
  }
  return Math.max(1, Math.ceil(ttl));
}

/**
 * An early refresh window as the wire carries it, in whole milliseconds,
 * rounded up and capped at `u32` (the server keeps at most about 46 days).
 * Absent is 0, none; so is 0. It needs a TTL: given one without, it throws
 * a RangeError, as it does for a negative or non-finite window.
 */
export function earlyMs(early: number | undefined, ttl: number): number {
  if (early == null) return 0;
  if (!(early >= 0 && early <= Number.MAX_VALUE)) {
    throw new RangeError(
      `early must be a number of milliseconds, got ${early}`,
    );
  }
  if (ttl === 0) throw new RangeError("early refresh needs a ttl");
  return msU32(early);
}

/** `ms` rounded up and capped at `u32`; 0 if it is not above 0. */
function msU32(ms: number): number {
  return ms > 0 ? Math.min(0xffff_ffff, Math.ceil(ms)) : 0;
}

/** Store `n` (a safe integer) as a little-endian u64 at `pos`. */
function storeU64(b: Uint8Array, pos: number, n: number): void {
  storeU32(b, pos, n >>> 0);
  storeU32(b, pos + U32, Math.floor(n / 0x1_0000_0000));
}

/** The little-endian u32 at `pos`; the caller checked the bound. */
export function loadU32(b: Uint8Array, pos: number): number {
  // `>>> 0` last: `|` yields a signed int32, so a value of 2^31 or more
  // would otherwise come out negative.
  return (
    ((b[pos] as number) |
      ((b[pos + 1] as number) << 8) |
      ((b[pos + 2] as number) << 16) |
      ((b[pos + 3] as number) << 24)) >>>
    0
  );
}

function storeU32(b: Uint8Array, pos: number, n: number): void {
  b[pos] = n & 0xff;
  b[pos + 1] = (n >>> 8) & 0xff;
  b[pos + 2] = (n >>> 16) & 0xff;
  b[pos + 3] = n >>> 24;
}

/**
 * Scratch a string key is UTF-8-encoded into on its way to a frame, saving an
 * allocation. Valid until the next call.
 */
let scratch = new Uint8Array(256);

function scratchKey(key: Bin): Uint8Array {
  if (typeof key !== "string") return key;
  checkString(key);
  if (scratch.length < key.length * 3) {
    // Three bytes per UTF-16 code unit bounds any string's UTF-8 form.
    scratch = new Uint8Array(Math.max(key.length * 3, scratch.length * 2));
  }
  const { written } = utf8.encodeInto(key, scratch);
  return scratch.subarray(0, written);
}

/** Sequential little-endian reads over one frame body, bounds-checked. */
export class Reader {
  private readonly view: DataView;
  pos = 0;
  constructor(private readonly buf: Uint8Array) {
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  }
  get remaining(): number {
    return this.buf.length - this.pos;
  }
  need(n: number): void {
    if (this.remaining < n) {
      throw new DecodeError(
        `unexpected end of frame: needed ${n - this.remaining} more bytes`,
      );
    }
  }
  u8(): number {
    this.need(1);
    // biome-ignore lint/style/noNonNullAssertion: need(1) just checked pos < end
    return this.buf[this.pos++]!;
  }
  u32(): number {
    this.need(U32);
    const n = this.view.getUint32(this.pos, true);
    this.pos += U32;
    return n;
  }
  blob(): Uint8Array {
    const len = this.u32();
    this.need(len);
    const b = this.buf.subarray(this.pos, this.pos + len);
    this.pos += len;
    return b;
  }
  finish(): void {
    if (this.remaining !== 0) {
      throw new DecodeError(`trailing ${this.remaining} bytes after frame`);
    }
  }
}

function checkCount(n: number): void {
  if (n > MAX_ITEMS) {
    throw new RangeError(
      `${n} items in one batch exceeds the limit of ${MAX_ITEMS}`,
    );
  }
}

/** The client side of `MAX_FRAME`: the server would refuse the body and close the connection. */
function checkBody(len: number): void {
  if (len > MAX_FRAME) {
    throw new RangeError(
      `request of ${len} bytes exceeds the limit of ${MAX_FRAME}`,
    );
  }
}

/** A frame of `op` with room for a body of `len` bytes, the header written. */
function newFrame(op: Op, len: number): Uint8Array {
  checkBody(len);
  const f = new Uint8Array(HEADER_LEN + len);
  f[0] = op;
  storeU32(f, 1, len);
  return f;
}

/** A GET, DEL or GETDEL frame: the body is the key. */
function keyFrame(op: Op, key: Bin): Uint8Array {
  const k = scratchKey(key);
  const f = newFrame(op, k.length);
  f.set(k, HEADER_LEN);
  return f;
}

/** `GET key`. */
export function encodeGetFrame(key: Bin): Uint8Array {
  return keyFrame(Op.Get, key);
}

/** `DEL key`. */
export function encodeDelFrame(key: Bin): Uint8Array {
  return keyFrame(Op.Del, key);
}

/** `GETDEL key`. */
export function encodeGetDelFrame(key: Bin): Uint8Array {
  return keyFrame(Op.GetDel, key);
}

/** `PERSIST key`. */
export function encodePersistFrame(key: Bin): Uint8Array {
  return keyFrame(Op.Persist, key);
}

/** `TTL key`. */
export function encodeTtlFrame(key: Bin): Uint8Array {
  return keyFrame(Op.Ttl, key);
}

/**
 * An EXPIRE's TTL as sent, in whole milliseconds. It must be above 0: on the
 * wire 0 is no expiry, which is PERSIST's to ask for, so an op built by hand
 * cannot ask for it by mistake. Throws RangeError otherwise. Only such an op
 * can fail it: `Client.expire` and `op.expire` give it a TTL from `ttlMs`.
 */
function expireU64(ttl: number): number {
  if (!(ttl > 0 && ttl <= Number.MAX_SAFE_INTEGER)) {
    throw new RangeError(`an expire's ttl must be above 0 ms, got ${ttl}`);
  }
  return Math.ceil(ttl);
}

/**
 * A frame of `op` whose body is a `prefix`-byte number, written into the
 * frame at its offset by `put`, and then the key.
 */
function prefixedKeyFrame(
  op: Op,
  key: Bin,
  prefix: number,
  put: (f: Uint8Array, at: number) => void,
): Uint8Array {
  const k = scratchKey(key);
  const f = newFrame(op, prefix + k.length);
  put(f, HEADER_LEN);
  f.set(k, HEADER_LEN + prefix);
  return f;
}

/** `EXPIRE u64 ttl_ms, key`, `ttl_ms` as {@link ttlMs} gives it (above 0). */
export function encodeExpireFrame(key: Bin, ttl: number): Uint8Array {
  const ms = expireU64(ttl);
  return prefixedKeyFrame(Op.Expire, key, U64, (f, at) => storeU64(f, at, ms));
}

/** An INCR's or DECR's `delta` checked: a safe integer, so sent exactly. */
export function checkDelta(delta: number): number {
  if (!Number.isSafeInteger(delta)) {
    throw new RangeError(`delta must be a safe integer, got ${delta}`);
  }
  return delta;
}

/** Store an INCR or DECR body's `i64 delta, u64 ttl` at `pos`. */
function storeIncr(
  b: Uint8Array,
  pos: number,
  delta: number,
  ttl: number,
): void {
  // `>>> 0` and the floor give the two's complement halves of a negative.
  storeU64(b, pos, checkDelta(delta));
  storeU64(b, pos + U64, Math.ceil(ttl));
}

/**
 * `INCR i64 delta, u64 ttl_ms, key`, or a `DECR` of the same body, `ttl` as
 * {@link ttlMs} gives it (0 for none).
 */
export function encodeIncrFrame(
  op: Op.Incr | Op.Decr,
  key: Bin,
  delta: number,
  ttl = 0,
): Uint8Array {
  return prefixedKeyFrame(op, key, U64 + U64, (f, at) =>
    storeIncr(f, at, delta, ttl),
  );
}

/** What an INCR or DECR answers: an `i64`, to the nearest number. */
export function decodeIncr(body: Uint8Array): number {
  checkU64(body, "counter");
  const view = new DataView(body.buffer, body.byteOffset, U64);
  return Number(view.getBigInt64(0, true));
}

/** Check that an answer's body is one `u64`, `what` naming it if not. */
function checkU64(body: Uint8Array, what: string): void {
  if (body.length !== U64) {
    throw new DecodeError(`${what} of ${body.length} bytes, not 8`);
  }
}

/**
 * The milliseconds left of a TTL answer, 0 for no expiry. Exact: the server
 * keeps deadlines below 2^40 ms.
 */
export function decodeTtlMs(body: Uint8Array): number {
  checkU64(body, "ttl");
  return loadU32(body, 0) + loadU32(body, U32) * 0x1_0000_0000;
}

/** A rate limit bucket as a TAKE names it. */
export interface TakeBucket {
  readonly key: Bin;
  readonly capacity: number;
  readonly refillEveryMs: number;
}

/**
 * `TAKE u32 count, count × (u32 capacity, u64 refill_us, u32 klen, key)`.
 * Throws RangeError for what the server would refuse: other than 1 to
 * {@link MAX_BUCKETS} buckets, a capacity that is not a whole number above
 * 0, or a refill that is not a time above 0. A refill is sent to the nearest
 * microsecond, and at least one.
 */
export function encodeTakeFrame(buckets: readonly TakeBucket[]): Uint8Array {
  if (buckets.length < 1 || buckets.length > MAX_BUCKETS) {
    throw new RangeError(
      `a take is from 1 to ${MAX_BUCKETS} buckets, got ${buckets.length}`,
    );
  }
  const keys = buckets.map((b) => toBytes(b.key));
  const fixed = U32 + U64 + U32;
  const len = keys.reduce((n, k) => n + fixed + k.length, U32);
  const f = newFrame(Op.Take, len);
  storeU32(f, HEADER_LEN, buckets.length);
  let pos = HEADER_LEN + U32;
  for (const [i, { capacity, refillEveryMs }] of buckets.entries()) {
    if (
      !(Number.isInteger(capacity) && capacity > 0 && capacity <= 0xffff_ffff)
    ) {
      throw new RangeError(
        `capacity must be a whole number of tokens above 0, got ${capacity}`,
      );
    }
    const us = Math.max(1, Math.round(refillEveryMs * 1000));
    if (!(refillEveryMs > 0 && us <= Number.MAX_SAFE_INTEGER)) {
      throw new RangeError(
        `refillEveryMs must be a number of milliseconds above 0, got ${refillEveryMs}`,
      );
    }
    // biome-ignore lint/style/noNonNullAssertion: one key per bucket
    const key = keys[i]!;
    storeU32(f, pos, capacity);
    storeU64(f, pos + U32, us);
    storeU32(f, pos + U32 + U64, key.length);
    f.set(key, pos + fixed);
    pos += fixed + key.length;
  }
  return f;
}

/** A TAKE's answer. */
export interface TakeReply {
  /** Microseconds until every bucket has a token, 0 if one was taken from each. */
  readonly retryUs: number;
  /** The place of the bucket that takes longest to have one, if refused. */
  readonly refusedBy: number;
  /** The whole tokens each bucket has left. */
  readonly remaining: readonly number[];
}

/** The answer to a TAKE of `n` buckets. */
export function decodeTake(body: Uint8Array, n: number): TakeReply {
  const r = new Reader(body);
  // Exact: no bucket takes longer than 17 years to fill, under 2^50 us.
  const retryUs = r.u32() + r.u32() * 0x1_0000_0000;
  const refusedBy = r.u32();
  const remaining = Array.from({ length: n }, () => r.u32());
  r.finish();
  if (refusedBy >= n) {
    throw new DecodeError(`refused by bucket ${refusedBy} of ${n}`);
  }
  return { retryUs, refusedBy, remaining };
}

/**
 * A lease's length as the wire carries it, in whole milliseconds, rounded up
 * and capped at `u32` (the server keeps at most an hour). Throws RangeError
 * for a negative or non-finite one.
 */
export function leaseMs(lease: number): number {
  if (!(lease >= 0 && lease <= Number.MAX_VALUE)) {
    throw new RangeError(
      `lease must be a number of milliseconds, got ${lease}`,
    );
  }
  return msU32(lease);
}

/** `LEASEGET u32 lease_ms, key`, `lease_ms` as {@link leaseMs} gives it. */
export function encodeLeaseGetFrame(key: Bin, lease: number): Uint8Array {
  return prefixedKeyFrame(Op.LeaseGet, key, U32, (f, at) =>
    storeU32(f, at, lease),
  );
}

/**
 * `LEASESET u64 token, u64 ttl, u32 early, u32 klen, key, value`, `ttl` and
 * `early` in whole milliseconds as {@link ttlMs} and {@link earlyMs} give
 * them (0 for none).
 */
export function encodeLeaseSetFrame(
  key: Bin,
  value: Uint8Array,
  token: bigint,
  ttl = 0,
  early = 0,
): Uint8Array {
  const k = scratchKey(key);
  const p = U64 + U64 + U32;
  const f = newFrame(Op.LeaseSet, p + U32 + k.length + value.length);
  const view = new DataView(f.buffer);
  view.setBigUint64(HEADER_LEN, BigInt.asUintN(64, token), true);
  storeU64(f, HEADER_LEN + U64, Math.ceil(ttl));
  storeU32(f, HEADER_LEN + U64 + U64, msU32(early));
  storeKeyValue(f, HEADER_LEN + p, k, value);
  return f;
}

/** The SET, SETEX or SETXF frame that stores what a LEASESET one does, without
 * the lease. */
export function plainSetFrame(lease: Uint8Array): Uint8Array {
  const at = HEADER_LEN + U64;
  const view = new DataView(lease.buffer, lease.byteOffset, lease.length);
  const early = view.getUint32(at + U64, true);
  const op = setOp(view.getBigUint64(at, true) > 0n ? 1 : 0, early);
  const rest = lease.subarray(at + U64 + U32);
  const prefix = setPrefix(op);
  const f = newFrame(op, prefix + rest.length);
  f.set(lease.subarray(at, at + prefix), HEADER_LEN);
  f.set(rest, HEADER_LEN + prefix);
  return f;
}

/**
 * The token of a `Lease` answer as the cluster passes it on: the server's 64
 * bits and, above them, the `u32` it put behind them for the zone that gave
 * the lease (`./route.ts`). The Rust client's `LeaseToken::get` is the same
 * number, and {@link encodeLeaseSetFrame} sends the low 64 bits of it.
 */
export function decodeLeaseToken(body: Uint8Array): bigint {
  if (body.length !== U64 + U32) {
    throw new DecodeError(`lease token of ${body.length - U32} bytes, not 8`);
  }
  const view = new DataView(body.buffer, body.byteOffset, body.length);
  const zone = BigInt(view.getUint32(U64, true));
  return view.getBigUint64(0, true) | (zone << 64n);
}

/** What places a server's keys: its name, and the zone it is in. */
export interface ServerId {
  readonly name: string;
  readonly zone: string;
}

/** Who a server says it is. */
export interface Identity extends ServerId {
  /** Made anew each time the server starts, in 16 hexadecimal digits. */
  readonly instance: string;
}

/** What a server's name and its zone can be. */
const LABEL = /^[A-Za-z0-9._:/-]{1,255}$/;

/** Whether `s` can be a server's name, or a zone's. */
export function isLabel(s: string): boolean {
  return LABEL.test(s);
}

/** Who a server says it is in its answer to AUTH: `u64 instance`, `u32`
 * length and name, `u32` length and zone, and its version. A `DecodeError` if
 * it does not say, as one from before servers had names. */
export function decodeIdentity(body: Uint8Array): Identity {
  if (body.length === 0) {
    throw new DecodeError("the server does not say who it is");
  }
  const r = new Reader(body);
  r.need(U64);
  const instance = new DataView(body.buffer, body.byteOffset, U64)
    .getBigUint64(0, true)
    .toString(16)
    .padStart(16, "0");
  r.pos += U64;
  const [name, zone] = [utf8d.decode(r.blob()), utf8d.decode(r.blob())];
  if (!isLabel(name) || !isLabel(zone)) {
    throw new DecodeError("the server does not say who it is");
  }
  return { name, zone, instance };
}

/** The wait in milliseconds of a `Retry` answer. */
export function decodeRetryMs(body: Uint8Array): number {
  if (body.length !== U32) {
    throw new DecodeError(`retry wait of ${body.length} bytes, not 4`);
  }
  return loadU32(body, 0);
}

/** Bytes of a lease op's prefix before its key (LEASEGET) or `u32 klen` (LEASESET). */
export function leasePrefix(op: Op): number {
  return op === Op.LeaseGet ? U32 : U64 + U64 + U32;
}

/** The op a SET with `ttl` and `early` (whole milliseconds) goes out as. */
function setOp(ttl: number, early: number): Op {
  return ttl > 0 ? (early > 0 ? Op.SetXf : Op.SetEx) : Op.Set;
}

/** Bytes of a set op's (or an ADD's) prefix before `u32 klen`: TTL, and window. */
export function setPrefix(op: Op): number {
  return op === Op.SetXf || op === Op.Add
    ? U64 + U32
    : op === Op.SetEx
      ? U64
      : 0;
}

/** Store a body's `u32 klen, key, value` at `pos`. */
function storeKeyValue(
  b: Uint8Array,
  pos: number,
  key: Uint8Array,
  value: Uint8Array,
): void {
  storeU32(b, pos, key.length);
  b.set(key, pos + U32);
  b.set(value, pos + U32 + key.length);
}

/** A frame of a set op or an ADD: {@link setPrefix}, then key and value. */
function setFrame(
  op: Op,
  key: Bin,
  value: Uint8Array,
  ttl: number,
  early: number,
): Uint8Array {
  const k = scratchKey(key);
  const t = setPrefix(op);
  const f = newFrame(op, t + U32 + k.length + value.length);
  // Rounded up: a fraction sent as 0 would mean "never expires".
  if (t) storeU64(f, HEADER_LEN, Math.ceil(ttl));
  if (t > U64) storeU32(f, HEADER_LEN + U64, msU32(early));
  storeKeyValue(f, HEADER_LEN + t, k, value);
  return f;
}

/**
 * `ADD u64 ttl, u32 early, u32 klen, key, value`, `ttl` and `early` in whole
 * milliseconds as {@link ttlMs} and {@link earlyMs} give them (0 for none).
 */
export function encodeAddFrame(
  key: Bin,
  value: Uint8Array,
  ttl = 0,
  early = 0,
): Uint8Array {
  return setFrame(Op.Add, key, value, ttl, early);
}

/**
 * `SET u32 klen, key, value`, or with a `ttl` in whole milliseconds (see
 * {@link ttlMs}) above 0, `SETEX u64 ttl, u32 klen, key, value`, and with an
 * `early` window as well (see {@link earlyMs}),
 * `SETXF u64 ttl, u32 early, u32 klen, key, value`.
 */
export function encodeSetFrame(
  key: Bin,
  value: Uint8Array,
  ttl = 0,
  early = 0,
): Uint8Array {
  return setFrame(setOp(ttl, early), key, value, ttl, early);
}

/**
 * One request of a batch, ready to encode. A SET with a `ttl` above 0 (whole
 * milliseconds) goes out as a SETEX, and with an `early` window above 0 too
 * as a SETXF. An ADD always carries both, 0 for none.
 */
export type BatchItem =
  | {
      readonly op: Op.Get | Op.Del | Op.GetDel | Op.Persist | Op.Ttl;
      readonly key: Bin;
    }
  | { readonly op: Op.Expire; readonly key: Bin; readonly ttl: number }
  | {
      readonly op: Op.Incr | Op.Decr;
      readonly key: Bin;
      readonly delta: number;
      readonly ttl: number;
    }
  | {
      readonly op: Op.Set | Op.Add;
      readonly key: Bin;
      readonly value: Uint8Array;
      readonly ttl?: number;
      readonly early?: number;
    };

/**
 * A BATCH frame: `u32 count, count × (u8 op, u32 len, body)`, each body what
 * the standalone op would carry. Throws RangeError past `MAX_ITEMS`.
 *
 * String keys are encoded straight into a frame sized for their longest UTF-8
 * form and then trimmed: one allocation per batch, not one per key.
 */
export function encodeBatchFrame(items: readonly BatchItem[]): Uint8Array {
  checkCount(items.length);
  let bound = HEADER_LEN + U32;
  for (let i = 0; i < items.length; i++) {
    // biome-ignore lint/style/noNonNullAssertion: i < items.length
    const item = items[i]!;
    const k = item.key;
    // Three bytes per UTF-16 code unit bounds any string's UTF-8 form.
    bound += HEADER_LEN + (typeof k === "string" ? k.length * 3 : k.length);
    if (item.op === Op.Set || item.op === Op.Add)
      bound += U64 + U32 + U32 + item.value.length;
    else if (item.op === Op.Expire) bound += U64;
    else if (item.op === Op.Incr || item.op === Op.Decr) bound += U64 + U64;
  }
  const f = new Uint8Array(bound);
  f[0] = Op.Batch;
  storeU32(f, HEADER_LEN, items.length);
  let pos = HEADER_LEN + U32;
  for (let i = 0; i < items.length; i++) {
    // biome-ignore lint/style/noNonNullAssertion: same bounds as the sizing pass
    const item = items[i]!;
    const valued = item.op === Op.Set || item.op === Op.Add;
    const ttl = valued ? (item.ttl ?? 0) : 0;
    const early = valued ? (item.early ?? 0) : 0;
    const op = item.op === Op.Set ? setOp(ttl, early) : item.op;
    const counts = item.op === Op.Incr || item.op === Op.Decr;
    const t = counts ? U64 + U64 : op === Op.Expire ? U64 : setPrefix(op);
    f[pos] = op;
    const at = pos + HEADER_LEN + t + (valued ? U32 : 0);
    const k = item.key;
    let klen: number;
    if (typeof k === "string") {
      checkString(k);
      klen = utf8.encodeInto(k, f.subarray(at)).written;
    } else {
      f.set(k, at);
      klen = k.length;
    }
    if (valued) {
      storeU32(f, pos + 1, t + U32 + klen + item.value.length);
      if (t) storeU64(f, pos + HEADER_LEN, Math.ceil(ttl));
      if (op === Op.SetXf || op === Op.Add) {
        storeU32(f, pos + HEADER_LEN + U64, msU32(early));
      }
      storeU32(f, pos + HEADER_LEN + t, klen);
      f.set(item.value, at + klen);
      pos = at + klen + item.value.length;
    } else {
      storeU32(f, pos + 1, t + klen);
      if (item.op === Op.Expire)
        storeU64(f, pos + HEADER_LEN, expireU64(item.ttl));
      else if (counts) storeIncr(f, pos + HEADER_LEN, item.delta, item.ttl);
      pos = at + klen;
    }
  }
  checkBody(pos - HEADER_LEN);
  storeU32(f, 1, pos - HEADER_LEN);
  return f.subarray(0, pos);
}

/**
 * A BATCH frame of items already encoded inside another batch: what a cluster
 * sends each server when it splits one. Throws RangeError past `MAX_ITEMS`.
 */
export function encodeBatchOf(items: readonly Uint8Array[]): Uint8Array {
  checkCount(items.length);
  let size = HEADER_LEN + U32;
  for (const item of items) size += item.length;
  checkBody(size - HEADER_LEN);
  const f = new Uint8Array(size);
  f[0] = Op.Batch;
  storeU32(f, 1, size - HEADER_LEN);
  storeU32(f, HEADER_LEN, items.length);
  let pos = HEADER_LEN + U32;
  for (const item of items) {
    f.set(item, pos);
    pos += item.length;
  }
  return f;
}

/** One answer inside a BATCH response. */
export interface Reply {
  status: number;
  body: Uint8Array;
}

/** The replies of a BATCH response: `u32 count, count × (u8 status, u32 len, body)`. */
export function decodeReplies(body: Uint8Array): Reply[] {
  const r = new Reader(body);
  const n = r.u32();
  const out: Reply[] = [];
  for (let i = 0; i < n; i++) {
    const status = r.u8();
    out.push({ status, body: r.blob() });
  }
  r.finish();
  return out;
}

/** The body of a BATCH response: what {@link decodeReplies} reads back. */
export function encodeReplies(replies: readonly Reply[]): Uint8Array {
  let size = U32;
  for (const r of replies) size += HEADER_LEN + r.body.length;
  const b = new Uint8Array(size);
  storeU32(b, 0, replies.length);
  let pos = U32;
  for (const r of replies) {
    b[pos] = r.status;
    storeU32(b, pos + 1, r.body.length);
    b.set(r.body, pos + HEADER_LEN);
    pos += HEADER_LEN + r.body.length;
  }
  return b;
}

export function encodeRawFrame(op: Op, body: Uint8Array): Uint8Array {
  const f = new Uint8Array(HEADER_LEN + body.length);
  f[0] = op;
  storeU32(f, 1, body.length);
  f.set(body, HEADER_LEN);
  return f;
}

/** A complete PING request: header only. */
export function encodePingFrame(): Uint8Array {
  return encodeRawFrame(Op.Ping, EMPTY);
}

/** What a reader's buffer starts with, in bytes. */
const BUF = 64 << 10;

export interface Frame {
  tag: number;
  body: Uint8Array;
}

/**
 * Accumulates stream chunks and yields complete frames. The body of a frame
 * that is whole inside one chunk is a view of the chunk, so a chunk pushed
 * must never be written to again, and a caller that keeps a body for long
 * should copy it: it keeps the whole chunk.
 */
export class FrameReader {
  private buf = new Uint8Array(BUF);
  private start = 0;
  private end = 0;
  /**
   * The chunk being parsed in place. Frames are usually whole inside one
   * chunk, so only a trailing partial frame is copied into `buf`.
   */
  private direct: Uint8Array | null = null;
  private dpos = 0;

  constructor(private readonly maxFrame = MAX_FRAME) {}

  /** Append `chunk`, then call `next()` until it returns null. */
  push(chunk: Uint8Array): void {
    if (this.direct !== null) {
      // Pushed without draining: carry the unparsed tail over first.
      this.copyIn(this.direct.subarray(this.dpos));
      this.direct = null;
    }
    if (this.end === this.start) {
      this.direct = chunk;
      this.dpos = 0;
      return;
    }
    this.copyIn(chunk);
  }

  /**
   * Let go of a buffer that grew for a large frame, once that is out of it: the
   * connection would hold on to it for good.
   */
  trim(): void {
    if (this.start === this.end && this.buf.length > 4 * BUF)
      this.buf = new Uint8Array(BUF);
  }

  private copyIn(chunk: Uint8Array): void {
    const need = this.end + chunk.length;
    if (need > this.buf.length) {
      const live = this.end - this.start;
      if (live + chunk.length <= this.buf.length) {
        this.buf.copyWithin(0, this.start, this.end);
      } else {
        const grown = new Uint8Array(
          Math.max(this.buf.length * 2, live + chunk.length),
        );
        grown.set(this.buf.subarray(this.start, this.end));
        this.buf = grown;
      }
      this.start = 0;
      this.end = live;
    }
    this.buf.set(chunk, this.end);
    this.end += chunk.length;
  }

  /** The next complete frame, or null if more input is needed. */
  next(): Frame | null {
    const d = this.direct;
    if (d !== null) {
      const avail = d.length - this.dpos;
      if (avail >= HEADER_LEN) {
        const s = this.dpos;
        const len = this.frameLen(d, s);
        if (avail >= HEADER_LEN + len) {
          this.dpos = s + HEADER_LEN + len;
          if (this.dpos === d.length) this.direct = null;
          return {
            // biome-ignore lint/style/noNonNullAssertion: avail >= HEADER_LEN
            tag: d[s]!,
            body:
              len === 0
                ? EMPTY
                : new Uint8Array(d.buffer, d.byteOffset + s + HEADER_LEN, len),
          };
        }
      }
      this.copyIn(d.subarray(this.dpos));
      this.direct = null;
      return null;
    }
    const avail = this.end - this.start;
    if (avail < HEADER_LEN) return null;
    const b = this.buf;
    const s = this.start;
    const len = this.frameLen(b, s);
    if (avail < HEADER_LEN + len) return null;
    const body = b.slice(s + HEADER_LEN, s + HEADER_LEN + len);
    this.start = s + HEADER_LEN + len;
    if (this.start === this.end) this.start = this.end = 0;
    // biome-ignore lint/style/noNonNullAssertion: avail >= HEADER_LEN
    return { tag: b[s]!, body };
  }

  /** Body length of the frame header at `s`; the caller checked the bound. */
  private frameLen(b: Uint8Array, s: number): number {
    const len = loadU32(b, s + 1);
    if (len > this.maxFrame) {
      throw new DecodeError(
        `response of ${len} bytes exceeds the client limit of ${this.maxFrame}`,
      );
    }
    return len;
  }
}
