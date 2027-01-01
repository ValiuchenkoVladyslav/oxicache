/**
 * The typed API over a cluster: one key per call, or a
 * {@link Client.batch} of any number of GET/SET/ADD/DEL/GETDEL/EXPIRE/PERSIST/TTL/INCR/DECR
 * requests answered in
 * one exchange. Values are MessagePack ({@link encodeValue}); keys are
 * strings (UTF-8) or bytes.
 */
import type { ClusterTransport } from "./route.js";
import { isAnswer, StatusError } from "./transport.js";
import {
  decodeValue,
  type Encodable,
  encodeValue,
  LZ4_MARK,
  type Value,
} from "./value.js";
import {
  type Bin,
  checkDelta,
  checkMs,
  DecodeError,
  decodeIncr,
  decodeLeaseToken,
  decodeRetryMs,
  decodeTake,
  decodeTtlMs,
  earlyMs,
  encodeAddFrame,
  encodeBatchFrame,
  encodeExpireFrame,
  encodeIncrFrame,
  encodeKeyFrame,
  encodeLeaseGetFrame,
  encodeLeaseSetFrame,
  encodeSetFrame,
  encodeTakeFrame,
  leaseMs,
  Op,
  Reader,
  Status,
  toBytes,
  ttlMs,
} from "./wire.js";

/**
 * What `get(key, { lease })` answers: the value (`hit`); a miss and the
 * lease, whose `token` stores the refill with `set(key, value, { lease:
 * token })` (`won`); a miss while another caller holds the lease, to ask
 * again after `ms` milliseconds (`wait`); or a miss with no lease to be
 * had, to refill with a plain `set` (`miss`).
 */
export type Lease<T = Value> =
  | { readonly kind: "hit"; readonly value: T }
  | { readonly kind: "won"; readonly token: bigint }
  | { readonly kind: "wait"; readonly ms: number }
  | { readonly kind: "miss" };

/**
 * A rate limit bucket for {@link Client.takeTokens}: `key` holds `capacity`
 * tokens, so that many requests may come at once, and gets one back every
 * `refillEveryMs` milliseconds (kept to the microsecond, so fractions count).
 */
export interface Bucket<K extends Bin = Bin> {
  readonly key: K;
  readonly capacity: number;
  readonly refillEveryMs: number;
}

/** Options for {@link Client.takeTokens}. */
export interface TakeOptions {
  /**
   * Send the take to the server that owns this rather than to the one that
   * owns the bucket's key: needed for several buckets when a zone has several
   * servers, as they are taken from in one step only on one server. The
   * limit's name does. Every call that names a bucket must give the same
   * route, or finds another one, full; and calls by key, such as `del`, ask
   * the key's own server, so they do not find a routed bucket.
   */
  readonly route?: Bin | undefined;
}

/**
 * What {@link Client.takeTokens} answers: whether a token was taken from every
 * bucket, and the whole tokens each has left, in the order they were given.
 * If not, none was taken, and `retryAfterMs` is how long (rounded up) until
 * each has one if no one else takes it; `refusedBy` is the key of the bucket
 * that takes longest.
 */
export type Tokens<K extends Bin = Bin> =
  | {
      readonly allowed: true;
      readonly buckets: readonly { readonly remaining: number }[];
    }
  | {
      readonly allowed: false;
      readonly retryAfterMs: number;
      readonly refusedBy: K;
      readonly buckets: readonly { readonly remaining: number }[];
    };

/**
 * How long a stored value lives, in milliseconds: without `ttl` it never
 * expires; `early` is an early refresh window and needs a `ttl` (see
 * {@link Client.set}). Every field is optional, but options whose type lets
 * `early` be set while `ttl` is not do not type-check: see {@link Checked}.
 */
export interface Expiry {
  readonly ttl?: number | undefined;
  readonly early?: number | undefined;
}

/**
 * Options for {@link Client.set}: an {@link Expiry}, and a lease's `token`
 * to store only while that lease holds (the set then answers whether it
 * stored).
 */
export interface SetOptions extends Expiry {
  readonly lease?: bigint | undefined;
}

/** What options whose `early` may be set without a `ttl` are checked against. */
export interface EarlyNeedsTtl {
  readonly "an early refresh window needs a ttl": never;
}

/**
 * `O` (each member of a union on its own) if its type keeps `early` with a `ttl`: `early` absent or always
 * `undefined`, or `ttl` always present and a number. Otherwise
 * {@link EarlyNeedsTtl}, which no options object is. Unlike a union of
 * the valid shapes, this also refuses a non-literal
 * `{ ttl?: number; early?: number }` under `exactOptionalPropertyTypes`.
 */
export type Checked<O> = O extends unknown // each member of a union alone
  ? "early" extends keyof O
    ? [Exclude<O["early" & keyof O], undefined>] extends [never]
      ? O
      : "ttl" extends keyof O
        ? Record<never, never> extends Pick<O, "ttl" & keyof O>
          ? EarlyNeedsTtl
          : [Extract<O["ttl" & keyof O], undefined>] extends [never]
            ? O
            : EarlyNeedsTtl
        : EarlyNeedsTtl
    : O
  : never;

/**
 * `O` checked as {@link Checked} does, with any key `Allowed` does not have
 * refused: an options type is inferred, so the compiler's own check for
 * unknown keys in an object literal does not apply.
 */
export type Valid<O, Allowed> = O extends unknown
  ? Checked<O> & { readonly [K in Exclude<keyof O, keyof Allowed>]: never }
  : never;

/** Options for {@link Client.get}: `lease` milliseconds to lease a miss for. */
export interface GetOptions {
  readonly lease?: number | undefined;
}

/** Options for {@link Client.incr} and {@link Client.decr}. */
export interface IncrOptions {
  /**
   * Milliseconds to live for the counter made if the key is missing. One that
   * is there keeps the TTL it has, or its lack of one.
   */
  readonly ttl?: number | undefined;
}

/** A GET in a batch, as the transport sees it. */
export interface AnyGetOp {
  readonly op: Op.Get;
  readonly key: Bin;
}

/** A GET in a batch; `T` is what the value decodes to (not checked at runtime). */
export interface GetOp<T = Value> extends AnyGetOp {
  /** Type-level only: carries `T` so the result tuple can name it. */
  readonly __type?: T;
}

/** A SET in a batch; the value is encoded when the op is built. */
export interface SetOp {
  readonly op: Op.Set;
  readonly key: Bin;
  readonly value: Uint8Array;
  /**
   * Whole milliseconds to live as sent, 0 for never. `op.set` puts 0 here
   * only for an absent TTL: a TTL of 0 it was given becomes 1.
   */
  readonly ttl?: number;
  /** Whole milliseconds of early refresh window as sent, 0 for none. */
  readonly early?: number;
}

/** An ADD in a batch: a SET that stores only into a missing key. */
export interface AddOp {
  readonly op: Op.Add;
  readonly key: Bin;
  readonly value: Uint8Array;
  /** Whole milliseconds to live as sent, 0 for never. */
  readonly ttl: number;
  /** Whole milliseconds of early refresh window as sent, 0 for none. */
  readonly early: number;
}

/** A DEL in a batch. */
export interface DelOp {
  readonly op: Op.Del;
  readonly key: Bin;
}

/** An EXPIRE in a batch. */
export interface ExpireOp {
  readonly op: Op.Expire;
  readonly key: Bin;
  /** Whole milliseconds to live as sent, at least 1. */
  readonly ttl: number;
}

/** A PERSIST in a batch. */
export interface PersistOp {
  readonly op: Op.Persist;
  readonly key: Bin;
}

/** A TTL in a batch. */
export interface TtlOp {
  readonly op: Op.Ttl;
  readonly key: Bin;
}

/** An INCR or a DECR in a batch. */
export interface IncrOp {
  readonly op: Op.Incr | Op.Decr;
  readonly key: Bin;
  readonly delta: number;
  /** Whole milliseconds to live as sent, 0 for never. */
  readonly ttl: number;
}

/** A GETDEL in a batch, as the transport sees it. */
export interface AnyGetDelOp {
  readonly op: Op.GetDel;
  readonly key: Bin;
}

/** A GETDEL in a batch; `T` is what the value decodes to (not checked at runtime). */
export interface GetDelOp<T = Value> extends AnyGetDelOp {
  /** Type-level only: carries `T` so the result tuple can name it. */
  readonly __type?: T;
}

/**
 * Any op a batch takes. `AnyGetOp`, not `GetOp<unknown>`, so the element type
 * does not steer `op.get`'s inference away from its default.
 */
export type BatchOp =
  | AnyGetOp
  | SetOp
  | AddOp
  | DelOp
  | AnyGetDelOp
  | ExpireOp
  | PersistOp
  | TtlOp
  | IncrOp;

/**
 * What one batch op resolves to: get → value or null, set → undefined,
 * add → whether it stored, del, expire and persist → whether the key
 * existed, getdel → the removed value or null, ttl → milliseconds left,
 * `Infinity` for no expiry, or null, incr and decr → the new number.
 */
export type BatchResult<O> =
  O extends GetOp<infer T>
    ? T | null
    : O extends SetOp
      ? undefined
      : O extends AddOp
        ? boolean
        : O extends DelOp
          ? boolean
          : O extends GetDelOp<infer T>
            ? T | null
            : O extends ExpireOp | PersistOp
              ? boolean
              : O extends TtlOp
                ? number | null
                : O extends IncrOp
                  ? number
                  : never;

/** The results of a batch, positionally typed after its ops. That of an op the
 * server refused, or whose value cannot be decoded, or whose server failed, is the
 * error. */
export type BatchResults<O extends readonly BatchOp[]> = {
  -readonly [I in keyof O]: BatchResult<O[I]> | Error;
};

/**
 * Builders for {@link Client.batch}:
 * `c.batch([op.get<User>("u:1"), op.set("seen", 1), op.del("tmp")])`.
 * `op.set` encodes its value at once, so a value that cannot be encoded
 * throws here rather than inside the batch.
 */
export const op = {
  get<T = Value>(key: Bin): GetOp<T> {
    return { op: Op.Get, key };
  },
  /** `ttl` and `early` as in {@link Client.set}; a batch takes no lease. */
  set<V, const O extends Expiry = Record<never, never>>(
    key: Bin,
    value: V & Encodable<V>,
    opts?: O & Valid<O, Expiry>,
  ): SetOp {
    // One object shape with or without a TTL, so batches stay monomorphic.
    const t = ttlMs(opts?.ttl);
    return {
      op: Op.Set,
      key,
      value: encodeValue(value),
      ttl: t,
      early: earlyMs(opts?.early, t),
    };
  },
  /** `ttl` and `early` as in {@link Client.add}. */
  add<V, const O extends Expiry = Record<never, never>>(
    key: Bin,
    value: V & Encodable<V>,
    opts?: O & Valid<O, Expiry>,
  ): AddOp {
    const t = ttlMs(opts?.ttl);
    return {
      op: Op.Add,
      key,
      value: encodeValue(value),
      ttl: t,
      early: earlyMs(opts?.early, t),
    };
  },
  del(key: Bin): DelOp {
    return { op: Op.Del, key };
  },
  getdel<T = Value>(key: Bin): GetDelOp<T> {
    return { op: Op.GetDel, key };
  },
  /** `ttl` as in {@link Client.expire}. */
  expire(key: Bin, ttl: number): ExpireOp {
    return { op: Op.Expire, key, ttl: expireMs(ttl) };
  },
  persist(key: Bin): PersistOp {
    return { op: Op.Persist, key };
  },
  ttl(key: Bin): TtlOp {
    return { op: Op.Ttl, key };
  },
  /** `delta` and `ttl` as in {@link Client.incr}. */
  incr(key: Bin, delta = 1, opts?: IncrOptions): IncrOp {
    return {
      op: Op.Incr,
      key,
      delta: checkDelta(delta),
      ttl: ttlMs(opts?.ttl),
    };
  },
  /** `delta` and `ttl` as in {@link Client.decr}. */
  decr(key: Bin, delta = 1, opts?: IncrOptions): IncrOp {
    return {
      op: Op.Decr,
      key,
      delta: checkDelta(delta),
      ttl: ttlMs(opts?.ttl),
    };
  },
} as const;

/** An EXPIRE's TTL as the wire carries it: as {@link ttlMs}, but required. */
function expireMs(ttl: number): number {
  // An untyped caller may leave it out, which must not read as "no expiry".
  checkMs("ttl", ttl);
  return ttlMs(ttl);
}

/** A TTL answer's body as {@link Client.ttl} answers it. */
function ttlLeft(body: Uint8Array): number {
  const ms = decodeTtlMs(body);
  return ms === 0 ? Number.POSITIVE_INFINITY : ms;
}

const utf8 = new TextDecoder();

/** A key as a message has it. */
function quoted(key: Bin): string {
  return JSON.stringify(typeof key === "string" ? key : utf8.decode(key));
}

/** A client of a cluster of one or more servers; what `cluster` returns. */
export class Client {
  constructor(
    private readonly transport: ClusterTransport,
    /** The longest encoded value, in bytes, stored as it is. */
    private readonly compressAbove: number,
  ) {}

  /**
   * The value stored under `key`, or `null`. `T` is not checked at runtime.
   *
   * With `lease`, a GET with a lease on a miss (memcache leases), answering
   * a {@link Lease}: of the callers that miss `key`, the first gets `won`
   * and a token, and is expected to compute the value and store it with
   * `set(key, value, { lease: token })`; the others get `wait` while it
   * does, instead of all computing. A write or delete of `key` in the
   * meantime cancels the lease, and the refill with it, so a value read
   * before an invalidation cannot land after it. The lease lasts `lease`
   * milliseconds (rounded up, at most an hour on the server).
   *
   * With several zones, this is how to store what was read from the database:
   * such a refill is no change of the data, and stays in the zone it was made
   * in. A `set` without the lease has the other zones delete their good copies.
   */
  get<T = Value>(
    key: Bin,
    opts?: { readonly lease?: undefined },
  ): Promise<T | null>;
  get<T = Value>(key: Bin, opts: { readonly lease: number }): Promise<Lease<T>>;
  async get<T = Value>(
    key: Bin,
    opts?: GetOptions,
  ): Promise<T | null | Lease<T>> {
    const lease = opts?.lease;
    if (lease !== undefined) {
      const r = await this.transport.request(
        encodeLeaseGetFrame(key, leaseMs(lease)),
      );
      switch (r.status) {
        case Status.Ok: {
          const plain = this.plain(key, r.body);
          return plain === null
            ? { kind: "miss" }
            : { kind: "hit", value: decodeValue<T>(plain) };
        }
        case Status.Lease:
          return { kind: "won", token: decodeLeaseToken(r.body) };
        case Status.Retry:
          return { kind: "wait", ms: decodeRetryMs(r.body) };
        default:
          return { kind: "miss" };
      }
    }
    const r = await this.transport.request(encodeKeyFrame(Op.Get, key));
    return r.status === Status.NotFound ? null : this.value<T>(key, r.body);
  }

  /**
   * Store `value` under `key`, replacing any old value. With `ttl`, the entry
   * expires after that many milliseconds (rounded up, at least 1); without it,
   * never. A negative or non-finite `ttl` throws a `RangeError`.
   *
   * With `early` as well, the entry is refreshed early (XFetch): a GET `r`
   * milliseconds before the TTL runs out finds it missing with probability
   * `exp(-r / early)`, each GET drawing for itself, so one reader refreshes
   * it a little before it expires while the others still read it. `early`
   * is about how long the value takes to recompute, in milliseconds (kept
   * within an eighth below, up to about 46 days); 0 is none. It needs a
   * `ttl`: without one it does not type-check (and throws a `RangeError`
   * if forced), nor does a negative one at runtime.
   *
   * With `lease`, a token from `get(key, { lease })`, the value is stored
   * only if that is still the lease out on `key`, and the set answers
   * whether it was. A write or delete of `key` since the lease was granted,
   * or its running out, means it is not, and nothing is stored.
   *
   * Without `lease` this says that the data has changed: the servers of all zones
   * are told to delete what they have under `key`. If the answer is lost, so may
   * be what they were told, and the client has the next server delete `key` in all
   * of them; the set still rejects.
   *
   * A value too large for the server rejects with a `StatusError`, and what
   * `key` held is gone: it was to be replaced.
   */
  set<
    V,
    const O extends Expiry & { readonly lease?: undefined } = Record<
      never,
      never
    >,
  >(
    key: Bin,
    value: V & Encodable<V>,
    opts?: O & Valid<O, SetOptions>,
  ): Promise<void>;
  set<V, const O extends Expiry & { readonly lease: bigint }>(
    key: Bin,
    value: V & Encodable<V>,
    opts: O & Valid<O, SetOptions>,
  ): Promise<boolean>;
  async set(key: Bin, value: unknown, opts?: SetOptions): Promise<unknown> {
    const t = ttlMs(opts?.ttl);
    const early = earlyMs(opts?.early, t);
    const lease = opts?.lease;
    if (lease === undefined) {
      await this.transport.request(
        encodeSetFrame(key, this.encode(value), t, early),
      );
      return;
    }
    if (typeof lease !== "bigint") {
      throw new TypeError(`lease must be a bigint token, got ${typeof lease}`);
    }
    const r = await this.transport.request(
      encodeLeaseSetFrame(key, this.encode(value), lease, t, early),
    );
    return r.status === Status.Ok;
  }

  /**
   * Store `value` under `key` only if `key` is not cached (ADD, or SET NX),
   * and answer whether it stored. The look and the store are one step on
   * the server, so of several callers racing to add a missing key exactly
   * one gets `true`: the primitive for a lock or for deduplication. Give a
   * lock a `ttl`, so that a holder that dies does not hold it for good. Each
   * zone has its own: a lock that is held in one is free in another.
   * `ttl` and `early` are as in {@link Client.set}.
   *
   * An entry whose TTL has run out is missing; one inside its early refresh
   * window is not. Storing cancels a lease out on `key`, as any write does.
   * Not re-sent if the connection is lost after it was written: a second
   * copy would find the first one's value and answer `false`.
   */
  async add<V, const O extends Expiry = Record<never, never>>(
    key: Bin,
    value: V & Encodable<V>,
    opts?: O & Valid<O, Expiry>,
  ): Promise<boolean> {
    const t = ttlMs(opts?.ttl);
    const early = earlyMs(opts?.early, t);
    const r = await this.transport.request(
      encodeAddFrame(key, this.encode(value), t, early),
    );
    return r.status === Status.Ok;
  }

  /** Remove `key`; whether it existed. */
  async del(key: Bin): Promise<boolean> {
    const r = await this.transport.request(encodeKeyFrame(Op.Del, key));
    return r.status === Status.Ok;
  }

  /**
   * Give `key` a TTL of `ttl` milliseconds from now (rounded up, at least 1),
   * keeping its value; whether `key` is cached. memcached's `touch`: only the
   * expiry changes, not the value, an `early` window it was set with, or a
   * lease out on it. An entry whose TTL has run out is missing, and stays
   * so. A negative or non-finite `ttl` throws a `RangeError`. Not re-sent if
   * the connection is lost after it was written.
   */
  async expire(key: Bin, ttl: number): Promise<boolean> {
    const r = await this.transport.request(
      encodeExpireFrame(key, expireMs(ttl)),
    );
    return r.status === Status.Ok;
  }

  /** Take the TTL off `key`, keeping its value; whether `key` is cached. */
  async persist(key: Bin): Promise<boolean> {
    const r = await this.transport.request(encodeKeyFrame(Op.Persist, key));
    return r.status === Status.Ok;
  }

  /**
   * The milliseconds `key` has left: `Infinity` if it has no TTL, `null` if
   * it is not cached.
   */
  async ttl(key: Bin): Promise<number | null> {
    const r = await this.transport.request(encodeKeyFrame(Op.Ttl, key));
    return r.status === Status.NotFound ? null : ttlLeft(r.body);
  }

  /**
   * Add `delta` to the integer under `key`, and answer the sum. A missing key
   * counts as 0, and `ttl` is for the counter made for it: it counts for that
   * long from its first increment and then starts over. One step on the
   * server, so no increment is lost to another's.
   *
   * A counter is an ordinary value: `get` reads it, and a `set` of an integer
   * starts it. Anything else (a fraction, a string, a `bigint` that a number
   * could hold) and a sum past 64 bits reject with a `StatusError` and are
   * left as they were. A sum past `Number.MAX_SAFE_INTEGER` is answered to the
   * nearest number and kept exactly; `get` reads it as a `bigint`. A counter
   * can be evicted as any key can, and then starts from 0. Not re-sent if the
   * connection is lost after it was written, as it may have been added.
   *
   * A `delta` that is not a safe integer throws a `RangeError`.
   */
  async incr(key: Bin, delta = 1, opts?: IncrOptions): Promise<number> {
    const r = await this.transport.request(
      encodeIncrFrame(Op.Incr, key, delta, ttlMs(opts?.ttl)),
    );
    return decodeIncr(r.body);
  }

  /**
   * Subtract `delta` from the integer under `key`, and answer the difference:
   * {@link Client.incr} downwards, in all else the same. It goes below 0.
   */
  async decr(key: Bin, delta = 1, opts?: IncrOptions): Promise<number> {
    const r = await this.transport.request(
      encodeIncrFrame(Op.Decr, key, delta, ttlMs(opts?.ttl)),
    );
    return decodeIncr(r.body);
  }

  /**
   * Remove `key` and return the value it held, or `null` if there was none.
   * The read and the removal are one step on the server, so of several
   * callers racing for a key exactly one gets its value. `T` is not checked
   * at runtime. A value that cannot be decoded, as one that is compressed over
   * `http`, is a `DecodeError`, and gone all the same.
   */
  async getdel<T = Value>(key: Bin): Promise<T | null> {
    const r = await this.transport.request(encodeKeyFrame(Op.GetDel, key));
    return r.status === Status.NotFound ? null : this.removed<T>(key, r.body);
  }

  /**
   * Take a token from every one of `buckets` (up to 16), or from none if one
   * of them is empty: a rate limit.
   *
   * A bucket no one has taken from yet is full, and one is made by the first
   * take; it goes by itself once it is full again. The server keeps its level
   * alone, not its limits, so every caller of a key should bring the same
   * ones. The look and the take are one step on the server, so of callers
   * racing for a last token exactly one gets it.
   *
   * Each zone has its own buckets, so a limit applies in every zone by itself.
   *
   * With several buckets in a zone of several servers, give a `route` (see
   * {@link TakeOptions}); it rejects without one. Not re-sent if the
   * connection is lost after it was written, as it may have taken its tokens.
   * A key that holds anything but a bucket rejects with a `StatusError`.
   *
   * ```ts
   * const r = await c.takeTokens([
   *   { key: `invite:user:${userId}`, capacity: 10, refillEveryMs: 60_000 },
   *   { key: `invite:ip:${ip}`, capacity: 30, refillEveryMs: 60_000 },
   * ]);
   * if (!r.allowed) throw tooManyRequests(r.retryAfterMs);
   * ```
   */
  async takeTokens<K extends Bin>(
    buckets: readonly Bucket<K>[],
    opts?: TakeOptions,
  ): Promise<Tokens<K>> {
    const frame = encodeTakeFrame(buckets);
    // The caller may reuse the array before the answer is in.
    const keys = buckets.map((b) => b.key);
    const { body } = await this.transport.take(frame, keys, opts?.route);
    const t = decodeTake(body, keys.length);
    const left = t.remaining.map((remaining) => ({ remaining }));
    if (t.retryUs === 0) return { allowed: true, buckets: left };
    return {
      allowed: false,
      retryAfterMs: Math.ceil(t.retryUs / 1000),
      // biome-ignore lint/style/noNonNullAssertion: decodeTake checked it
      refusedBy: keys[t.refusedBy]!,
      buckets: left,
    };
  }

  /**
   * Send `ops` in one request; one typed result per op, in order (see
   * {@link op}). A missing key is `null`/`false`, not an error. An op that fails
   * alone has the error in its place, and the others their results: a
   * `StatusError` if the server refused it (a value too large, say).
   *
   * So do all ops for a server that fails, with the error a call of their own would
   * have had, a `ClosedError` if the connection was lost. That goes for writes too,
   * so look at every result: that the call succeeds does not say that they were
   * made. It rejects only if no server answered, always so with one server that
   * fails, or if one answered something else than a result for each op.
   *
   * More than `MAX_ITEMS` ops throws a `RangeError` before anything is sent.
   */
  async batch<const O extends readonly BatchOp[]>(
    ops: O,
  ): Promise<BatchResults<O>> {
    const frame = encodeBatchFrame(this.compressed(ops));
    // The caller may reuse the array before the answer is in.
    const sent = ops.slice();
    const { body: replies, failures } = await this.transport.batch(frame);
    // One pass over the response body, with no intermediate reply objects.
    const r = new Reader(replies);
    const n = r.u32() + (failures?.size ?? 0);
    if (n !== sent.length) {
      throw new DecodeError(
        `server answered ${n} replies for ${sent.length} ops`,
      );
    }
    const out = new Array<unknown>(n);
    for (let i = 0; i < n; i++) {
      const failure = failures?.get(i);
      if (failure !== undefined) {
        out[i] = failure;
        continue;
      }
      const [status, body] = [r.u8(), r.blob()];
      try {
        // biome-ignore lint/style/noNonNullAssertion: i < n === sent.length
        out[i] = this.result(sent[i]!, status, body, i);
      } catch (e) {
        out[i] = e;
      }
    }
    r.finish();
    return out as BatchResults<O>;
  }

  /** Round-trip an empty request to every server of the zone in use, those that
   * are down included; resolves once all have answered. */
  async ping(): Promise<void> {
    await this.transport.zones.ping();
  }

  /** The name of the zone in use: home, or while that is down another. */
  get zone(): string {
    return this.transport.zones.zone.name ?? "";
  }

  /** Which server of the zone in use has `key` right now, by name: its own, or the
   * one that stands in for it while that is down. Empty if none does. */
  nodeFor(key: Bin): string {
    return this.transport.zones.seat(toBytes(key))?.name ?? "";
  }

  /** The servers of the zone in use that are up, by name, in the order given or
   * found; dropped ones are missing until they answer. */
  live(): string[] {
    const { seats } = this.transport.zones.zone.view;
    return seats.filter((s) => s.member.isUp).map((s) => s.name);
  }

  /** Whether the client can still be used: until {@link close}, since its
   * servers come and go under it. */
  get isOpen(): boolean {
    return this.transport.zones.dead === null;
  }

  /** Close every connection; every in-flight and later call rejects with
   * `ClosedError`, or for a batch has it for what was not answered yet. An update
   * under way may have been made then without the other servers hearing of it, and
   * nothing makes up for that any more: wait for those first. */
  close(): void {
    this.transport.zones.close();
  }

  /** `value` as it is stored: compressed if longer than the threshold. */
  private encode(value: unknown): Uint8Array {
    const encoded = encodeValue(value);
    const c = this.transport.zones.compression;
    return c !== undefined && encoded.length > this.compressAbove
      ? c.compress(encoded)
      : encoded;
  }

  /** `ops` with the values longer than the threshold compressed: only now,
   * since `op.set` encodes without knowing the client. */
  private compressed(ops: readonly BatchOp[]): readonly BatchOp[] {
    const c = this.transport.zones.compression;
    if (c === undefined || this.compressAbove === Number.POSITIVE_INFINITY)
      return ops;
    return ops.map((o) =>
      (o.op === Op.Set || o.op === Op.Add) &&
      o.value.length > this.compressAbove
        ? { ...o, value: c.compress(o.value) }
        : o,
    );
  }

  /** The MessagePack of a stored value, or `null`, logged, for a compressed
   * one the transports cannot decompress. */
  private plain(key: Bin, stored: Uint8Array): Uint8Array | null {
    if (stored[0] !== LZ4_MARK) return stored;
    const c = this.transport.zones.compression;
    if (c !== undefined) return c.decompress(stored);
    console.error(
      `oxicache: the value of ${quoted(key)} is LZ4-compressed and is treated as a miss: it was stored by a client with a compression threshold, and only the tcp transport can decompress. Read it over TCP, or store it without compression.`,
    );
    return null;
  }

  /** A stored value decoded, or `null` if it cannot be decompressed here. */
  private value<T>(key: Bin, stored: Uint8Array): T | null {
    const plain = this.plain(key, stored);
    return plain === null ? null : decodeValue<T>(plain);
  }

  /** The same for one that is not stored any more: to take it for a miss would
   * lose it without the caller knowing. */
  private removed<T>(key: Bin, stored: Uint8Array): T | null {
    const isLost =
      stored[0] === LZ4_MARK && this.transport.zones.compression === undefined;
    if (!isLost) return this.value<T>(key, stored);
    throw new DecodeError(
      `the value of ${quoted(key)} was deleted, and is lost: it is LZ4-compressed, and only the tcp transport can decompress`,
    );
  }

  /** One batch reply as its op's result, or what is wrong with it is thrown. */
  private result(
    o: BatchOp,
    status: number,
    body: Uint8Array,
    i: number,
  ): unknown {
    if (!isAnswer(status) || (o.op === Op.Set && status !== Status.Ok)) {
      throw new StatusError(
        status as Status,
        `item ${i}: ${utf8.decode(body)}`,
      );
    }
    switch (o.op) {
      case Op.Get:
        return status === Status.NotFound ? null : this.value(o.key, body);
      case Op.GetDel:
        return status === Status.NotFound ? null : this.removed(o.key, body);
      case Op.Set:
        return undefined;
      case Op.Add:
      case Op.Del:
      case Op.Expire:
      case Op.Persist:
        return status === Status.Ok;
      case Op.Ttl:
        return status === Status.NotFound ? null : ttlLeft(body);
      case Op.Incr:
      case Op.Decr:
        return decodeIncr(body);
    }
  }
}
