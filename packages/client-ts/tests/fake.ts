/** A server that is a `Map`, for tests that need no socket. */
import {
  type Identity,
  MovedError,
  type ServerId,
  Status,
  type Transport,
} from "../src/index";
import { isSame } from "../src/transport";
import {
  decodeIncr,
  encodeRawFrame,
  encodeReplies,
  HEADER_LEN,
  Op,
  Reader,
  type Reply,
} from "../src/wire";

const EMPTY = new Uint8Array(0);
const utf8 = new TextDecoder();

/** A `u64` read off a body, exact below 2^53. */
function readU64(r: Reader): number {
  return r.u32() + r.u32() * 2 ** 32;
}

/** A body that is `n` as a `u64`. */
function u64Body(n: number): Uint8Array {
  const b = new Uint8Array(8);
  new DataView(b.buffer).setBigUint64(0, BigInt(n), true);
  return b;
}

/**
 * A server in a Map: it answers frames exactly as the real one does, so a
 * `Client` over a cluster of these exercises every step but the socket.
 */
export class Fake implements Transport {
  readonly store = new Map<string, Uint8Array>();
  /** The TTL each key was last written with; 0 for none. */
  readonly ttls = new Map<string, number>();
  /** SETXF windows by whole body; only their count is checked. */
  readonly windows = new Map<string, number>();
  /** The counters of INCRs and DECRs, apart from `store`. */
  readonly counters = new Map<string, number>();
  /** Requests answered, so a test can see which server a call reached. */
  seen = 0;
  /** Their ops, in order. */
  readonly ops: Op[] = [];
  /** While set, every request fails with it. */
  fail: Error | null = null;
  /** Answer a batch with one reply too few: a server that miscounts. */
  miscount: boolean = false;
  isOpen = true;
  /** Who it is, and who it has said it is. */
  who: Identity;
  identity: Identity | null = null;

  constructor(
    /** What it is called. */
    name = "a",
    zone = "a",
  ) {
    this.who = { name, zone, instance: "0" };
  }

  close(): void {
    this.isOpen = false;
  }

  async ping(): Promise<void> {
    await this.request(encodeRawFrame(Op.Ping, EMPTY));
  }

  request(frame: Uint8Array, to?: ServerId): Promise<Reply> {
    if (this.fail !== null) return Promise.reject(this.fail);
    this.identity = this.who;
    if (to !== undefined && !isSame(this.who, to))
      return Promise.reject(new MovedError(this.who, to));
    this.seen++;
    const op = frame[0] as Op;
    this.ops.push(op);
    const body = frame.subarray(HEADER_LEN);
    if (op === Op.Batch) {
      const r = new Reader(body);
      const n = r.u32();
      const replies: Reply[] = [];
      for (let i = 0; i < n; i++) replies.push(this.item(r.u8(), r.blob()));
      r.finish();
      if (this.miscount) replies.pop();
      return Promise.resolve({
        status: Status.Ok,
        body: encodeReplies(replies),
      });
    }
    if (op === Op.Ping)
      return Promise.resolve({ status: Status.Ok, body: EMPTY });
    return Promise.resolve(this.item(op, body));
  }

  /**
   * One GET, SET, SETEX, SETXF, ADD, DEL, EXPIRE, PERSIST or TTL, answered the
   * way the protocol says (a TTL as it was written, not counted down); and a
   * LEASESET as if its token were good.
   */
  private item(op: number, body: Uint8Array): Reply {
    if (op === Op.Incr || op === Op.Decr) {
      const key = utf8.decode(body.subarray(16));
      const delta = decodeIncr(body.subarray(0, 8));
      const n =
        (this.counters.get(key) ?? 0) + (op === Op.Incr ? delta : -delta);
      this.counters.set(key, n);
      return { status: Status.Ok, body: u64Body(n) };
    }
    if (op === Op.Expire || op === Op.Persist || op === Op.Ttl) {
      const at = op === Op.Expire ? 8 : 0;
      const key = utf8.decode(body.subarray(at));
      if (!this.store.has(key)) return { status: Status.NotFound, body: EMPTY };
      if (op === Op.Ttl) {
        return { status: Status.Ok, body: u64Body(this.ttls.get(key) ?? 0) };
      }
      this.ttls.set(key, op === Op.Expire ? readU64(new Reader(body)) : 0);
      return { status: Status.Ok, body: EMPTY };
    }
    if (op === Op.Set || op === Op.SetEx || op === Op.SetXf || op === Op.Add) {
      const r = new Reader(body);
      const ttl = op !== Op.Set ? readU64(r) : 0;
      if (op === Op.SetXf) this.windows.set(utf8.decode(body), r.u32());
      if (op === Op.Add) r.u32();
      const key = utf8.decode(r.blob());
      if (op === Op.Add && this.store.has(key))
        return { status: Status.Exists, body: EMPTY };
      this.store.set(key, body.subarray(r.pos));
      this.ttls.set(key, ttl);
      return { status: Status.Ok, body: EMPTY };
    }
    if (op === Op.LeaseSet) {
      const r = new Reader(body);
      // Its token, TTL and window.
      for (let i = 0; i < 5; i++) r.u32();
      const key = utf8.decode(r.blob());
      this.store.set(key, body.subarray(r.pos));
      return { status: Status.Ok, body: EMPTY };
    }
    const key = utf8.decode(body);
    const value = this.store.get(key);
    if (op === Op.Del) {
      return {
        status: this.store.delete(key) ? Status.Ok : Status.NotFound,
        body: EMPTY,
      };
    }
    if (op === Op.GetDel) this.store.delete(key);
    return value === undefined
      ? { status: Status.NotFound, body: EMPTY }
      : { status: Status.Ok, body: value };
  }
}
