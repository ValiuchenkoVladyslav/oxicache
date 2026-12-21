/**
 * The typed API over a {@link Transport}: one key per call, or a
 * {@link Client.batch} of any number of GET/SET/DEL/GETDEL requests answered in
 * one exchange. Values are MessagePack ({@link encodeValue}); keys are
 * strings (UTF-8) or bytes.
 */
import { isAnswer, StatusError, type Transport } from "./transport.js";
import {
  decodeValue,
  type Encodable,
  encodeValue,
  type Value,
} from "./value.js";
import {
  type BatchItem,
  type Bin,
  DecodeError,
  decodeLeaseToken,
  decodeRetryMs,
  earlyMs,
  encodeBatchFrame,
  encodeDelFrame,
  encodeGetDelFrame,
  encodeGetFrame,
  encodeLeaseGetFrame,
  encodeLeaseSetFrame,
  encodePingFrame,
  encodeSetFrame,
  leaseMs,
  Op,
  Reader,
  Status,
  ttlMs,
} from "./wire.js";

/**
 * What {@link Client.leaseGet} answers: the value (`hit`); a miss and the
 * lease, whose `token` stores the refill with {@link Client.leaseSet}
 * (`won`); a miss while another caller holds the lease, to ask again after
 * `ms` milliseconds (`wait`); or a miss with no lease to be had, to refill
 * with a plain `set` (`miss`).
 */
export type Lease<T = Value> =
  | { readonly kind: "hit"; readonly value: T }
  | { readonly kind: "won"; readonly token: bigint }
  | { readonly kind: "wait"; readonly ms: number }
  | { readonly kind: "miss" };

/** How {@link Client.getOrCompute} leases and stores. */
export interface ComputeOptions {
  /**
   * How long the lease lasts, in milliseconds: it should outlast the
   * computation. If the caller computing fails, the others wait this long
   * and then one of them computes.
   */
  lease: number;
  /** Milliseconds the stored value lives, as in {@link Client.set}; absent is never. */
  ttl?: number;
  /** Early refresh window, as in {@link Client.set}; needs `ttl`. */
  early?: number;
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

/** A DEL in a batch. */
export interface DelOp {
  readonly op: Op.Del;
  readonly key: Bin;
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
export type BatchOp = AnyGetOp | SetOp | DelOp | AnyGetDelOp;

/**
 * What one batch op resolves to: get → value or null, set → undefined,
 * del → whether the key existed, getdel → the removed value or null.
 */
export type BatchResult<O> =
  O extends GetOp<infer T>
    ? T | null
    : O extends SetOp
      ? undefined
      : O extends DelOp
        ? boolean
        : O extends GetDelOp<infer T>
          ? T | null
          : never;

/** The results of a batch, positionally typed after its ops. */
export type BatchResults<O extends readonly BatchOp[]> = {
  -readonly [I in keyof O]: BatchResult<O[I]>;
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
  /** `ttl` and `early` as in {@link Client.set}. */
  set<V>(
    key: Bin,
    value: V & Encodable<V>,
    ttl?: number,
    early?: number,
  ): SetOp {
    // One object shape with or without a TTL, so batches stay monomorphic.
    const t = ttlMs(ttl);
    return {
      op: Op.Set,
      key,
      value: encodeValue(value),
      ttl: t,
      early: earlyMs(early, t),
    };
  },
  del(key: Bin): DelOp {
    return { op: Op.Del, key };
  },
  getdel<T = Value>(key: Bin): GetDelOp<T> {
    return { op: Op.GetDel, key };
  },
} as const;

const utf8 = new TextDecoder();

export class Client {
  private constructor(private readonly transport: Transport) {}

  /**
   * Wrap a transport, e.g. `Client.connect(tcp({ port: 4433 }))` or
   * `Client.connect(http({ url: "http://cache:4434" }))`.
   */
  static async connect(
    transport: Transport | Promise<Transport>,
  ): Promise<Client> {
    return new Client(await transport);
  }

  /** The value stored under `key`, or `null`. `T` is not checked at runtime. */
  async get<T = Value>(key: Bin): Promise<T | null> {
    const r = await this.transport.request(encodeGetFrame(key));
    return r.status === Status.NotFound ? null : decodeValue<T>(r.body);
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
   * `ttl`; without one, or negative, it throws a `RangeError`.
   */
  async set<V>(
    key: Bin,
    value: V & Encodable<V>,
    ttl?: number,
    early?: number,
  ): Promise<void> {
    const t = ttlMs(ttl);
    await this.transport.request(
      encodeSetFrame(key, encodeValue(value), t, earlyMs(early, t)),
    );
  }

  /** Remove `key`; whether it existed. */
  async del(key: Bin): Promise<boolean> {
    const r = await this.transport.request(encodeDelFrame(key));
    return r.status === Status.Ok;
  }

  /**
   * Remove `key` and return the value it held, or `null` if there was none.
   * The read and the removal are one step on the server, so of several
   * callers racing for a key exactly one gets its value. `T` is not checked
   * at runtime.
   */
  async getdel<T = Value>(key: Bin): Promise<T | null> {
    const r = await this.transport.request(encodeGetDelFrame(key));
    return r.status === Status.NotFound ? null : decodeValue<T>(r.body);
  }

  /**
   * Send `ops` in one request; one typed result per op, in order (see
   * {@link op}). A missing key is `null`/`false`, not an error, but an op the
   * server refuses (a value too large, say) rejects the whole call with a
   * `StatusError` naming its index. More than `MAX_ITEMS` ops throws a
   * `RangeError` before anything is sent.
   */
  async batch<const O extends readonly BatchOp[]>(
    ops: O,
  ): Promise<BatchResults<O>> {
    const frame = encodeBatchFrame(ops as readonly BatchItem[]);
    // One pass over the response body, with no intermediate reply objects.
    const r = new Reader((await this.transport.request(frame)).body);
    const n = r.u32();
    if (n !== ops.length) {
      throw new DecodeError(
        `server answered ${n} replies for ${ops.length} ops`,
      );
    }
    const out = new Array<unknown>(n);
    for (let i = 0; i < n; i++) {
      // biome-ignore lint/style/noNonNullAssertion: i < n === ops.length
      out[i] = result(ops[i]!, r.u8(), r.blob(), i);
    }
    r.finish();
    return out as BatchResults<O>;
  }

  /**
   * GET with a lease on a miss (memcache leases): of the callers that miss
   * `key`, the first gets `won` and a token, and is expected to compute the
   * value and store it with {@link leaseSet}; the others get `wait` while it
   * does, instead of all computing. A write or delete of `key` in the
   * meantime cancels the lease, and the refill with it, so a value read
   * before an invalidation cannot land after it. The lease lasts `lease`
   * milliseconds (rounded up, at most an hour on the server).
   * {@link getOrCompute} runs the whole protocol. `T` is not checked at
   * runtime.
   */
  async leaseGet<T = Value>(key: Bin, lease: number): Promise<Lease<T>> {
    const r = await this.transport.request(
      encodeLeaseGetFrame(key, leaseMs(lease)),
    );
    switch (r.status) {
      case Status.Ok:
        return { kind: "hit", value: decodeValue<T>(r.body) };
      case Status.Lease:
        return { kind: "won", token: decodeLeaseToken(r.body) };
      case Status.Retry:
        return { kind: "wait", ms: decodeRetryMs(r.body) };
      default:
        return { kind: "miss" };
    }
  }

  /**
   * Store `value` under `key` as {@link set} would, if `token` is still the
   * lease out on it: whether it was, and so whether the value was stored.
   * A write or delete of `key` since {@link leaseGet} granted it, or its
   * running out, means it is not, and nothing is stored.
   */
  async leaseSet<V>(
    key: Bin,
    token: bigint,
    value: V & Encodable<V>,
    ttl?: number,
    early?: number,
  ): Promise<boolean> {
    const t = ttlMs(ttl);
    const r = await this.transport.request(
      encodeLeaseSetFrame(key, encodeValue(value), token, t, earlyMs(early, t)),
    );
    return r.status === Status.Ok;
  }

  /**
   * The value under `key`, or else the one `compute` makes, stored as
   * `opts` says, with a lease so that of the callers that miss together
   * only one computes (see {@link leaseGet}): the rest wait as the server
   * says, then read what it stored. The computed value is answered even if
   * a write or delete of `key` meanwhile kept it from being stored.
   */
  async getOrCompute<T>(
    key: Bin,
    compute: () => Promise<T & Encodable<T>> | (T & Encodable<T>),
    opts: ComputeOptions,
  ): Promise<T> {
    while (true) {
      // biome-ignore lint/performance/noAwaitInLoops: each try waits on the last
      const l = await this.leaseGet<T>(key, opts.lease);
      switch (l.kind) {
        case "hit":
          return l.value;
        case "wait":
          await new Promise((resolve) => setTimeout(resolve, l.ms));
          break;
        case "won": {
          const v = await compute();
          await this.leaseSet(key, l.token, v, opts.ttl, opts.early);
          return v;
        }
        case "miss": {
          const v = await compute();
          await this.set(key, v, opts.ttl, opts.early);
          return v;
        }
      }
    }
  }

  /** Round-trip an empty request; resolves once the server has answered. */
  async ping(): Promise<void> {
    await this.transport.request(encodePingFrame());
  }

  /** Whether the transport can still be used. */
  get isOpen(): boolean {
    return this.transport.isOpen;
  }

  /** Release the transport; every in-flight and later call rejects with `ClosedError`. */
  close(): void {
    this.transport.close();
  }
}

/** One batch reply as its op's result. */
function result(
  o: BatchOp,
  status: number,
  body: Uint8Array,
  i: number,
): unknown {
  if (!isAnswer(status) || (o.op === Op.Set && status !== Status.Ok)) {
    throw new StatusError(status as Status, `item ${i}: ${utf8.decode(body)}`);
  }
  switch (o.op) {
    case Op.Get:
    case Op.GetDel:
      return status === Status.NotFound ? null : decodeValue(body);
    case Op.Set:
      return undefined;
    case Op.Del:
      return status === Status.Ok;
  }
}
