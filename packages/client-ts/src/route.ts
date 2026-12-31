/**
 * What becomes of a request. It goes to the server that has its key in the zone in
 * use (`./zones.ts`), and its answer to the caller. A batch is split over the
 * servers of its keys, and one that fails costs the items it was sent. When the
 * server at an address turns out to be another one by now, a request is placed
 * anew.
 *
 * An *update* (`SET`, `SETEX`, `SETXF`, `DEL`, `GETDEL`, `EXPIRE`) that was not
 * answered may have been made without its server having written it to the
 * invalidation log, or not have been made at all. Either way, what others hold may
 * be out of date. A `DEL` of the key is then sent to the next server on the ring,
 * which writes that to the log, and every server deletes the key
 * ({@link ClusterTransport.makeUp}). Repeating a `SET` might undo what somebody
 * else has set since. Where there is no log only the server itself can delete the
 * key.
 *
 * The Rust client's `src/route.rs` does the same.
 */
import { unreachable } from "./member.js";
import {
  type Compression,
  isSame,
  MovedError,
  NoRouteError,
} from "./transport.js";
import {
  type Bin,
  DecodeError,
  decodeReplies,
  EMPTY,
  encodeBatchOf,
  encodeDelFrame,
  encodeReplies,
  HEADER_LEN,
  leasePrefix,
  loadU32,
  Op,
  Reader,
  type Reply,
  Status,
  setPrefix,
  toBytes,
} from "./wire.js";
import type { Seat } from "./zone.js";
import type { Zones } from "./zones.js";

/** Bytes in the `u32` length that a SET body puts its key behind. */
const U32 = 4;
const U64 = 8;

/** How often a request looks for its server anew when another one answers at the
 * address, before it is a failure. */
const MOVES = 3;

/** How many times servers are asked to delete what an update has left behind. */
const TRIES = 16;

/**
 * The key a request body is routed by: GET, DEL and GETDEL carry it alone, a
 * SET puts it behind its `u32` length, a SETEX puts that behind its `u64` TTL, a
 * SETXF behind a TTL and a `u32` window, as does an ADD; a LEASEGET puts it
 * behind its `u32` lease, a LEASESET behind a token, a TTL, a window and its
 * length; an EXPIRE behind its `u64` TTL, an INCR and a DECR behind a delta and
 * a TTL, and PERSIST and TTL carry it alone. Not via `Reader`, so routing
 * allocates nothing.
 */
function keyOf(op: number, body: Uint8Array): Uint8Array {
  if (op === Op.LeaseGet) return body.subarray(leasePrefix(op));
  if (op === Op.Expire) return body.subarray(U64);
  if (op === Op.Incr || op === Op.Decr) return body.subarray(U64 + U64);
  if (
    op !== Op.Set &&
    op !== Op.SetEx &&
    op !== Op.SetXf &&
    op !== Op.Add &&
    op !== Op.LeaseSet
  )
    return body;
  const s = op === Op.LeaseSet ? leasePrefix(op) : setPrefix(op);
  const len = loadU32(body, s);
  return body.subarray(s + U32, s + U32 + len);
}

/** Whether the other copies of its key are wrong once it is made. */
function isUpdate(op: number): boolean {
  return (
    op === Op.Set ||
    op === Op.SetEx ||
    op === Op.SetXf ||
    op === Op.Del ||
    op === Op.GetDel ||
    op === Op.Expire
  );
}

/** One item of a batch. */
interface Item {
  /** Its place there. */
  readonly at: number;
  readonly op: number;
  readonly key: Uint8Array;
  /** As it is in the batch, op and length included. */
  readonly raw: Uint8Array;
}

/** Items of a batch that were not answered, all for the same reason. */
interface Failed {
  readonly items: readonly Item[];
  readonly e: unknown;
}

/** What became of a batch. */
export interface Answers {
  /** The replies to the items that were answered, in order, laid out as a server
   * lays out its own. */
  readonly body: Uint8Array;
  /** Why the others were not, by their place in the batch: what their server
   * failed with. */
  readonly failures?: ReadonlyMap<number, Error>;
}

/** A server answered a batch with what is no reply to it. That is wrong with more
 * than its items. */
class NoReplyError extends DecodeError {}

/** The items of a batch's body. */
function itemsOf(body: Uint8Array): Item[] {
  const r = new Reader(body);
  const items: Item[] = [];
  for (let at = 0, n = r.u32(); at < n; at++) {
    const start = r.pos;
    const op = r.u8();
    const item = r.blob();
    const raw = body.subarray(start, r.pos);
    items.push({ at, op, key: keyOf(op, item), raw });
  }
  r.finish();
  return items;
}

/** Put `item` in the parcel for `seat`. */
function put<T>(parcels: Map<Seat, T[]>, seat: Seat, item: T): void {
  const parcel = parcels.get(seat);
  if (parcel === undefined) parcels.set(seat, [item]);
  else parcel.push(item);
}

/** What `cluster` returns a {@link Client} of: the servers as one. */
export class ClusterTransport {
  constructor(private readonly zones: Zones) {}

  get compression(): Compression | undefined {
    return this.zones.compression;
  }

  /** Whether the cluster is usable; its servers come and go under it. */
  get isOpen(): boolean {
    return this.zones.dead === null;
  }

  close(): void {
    this.zones.close();
  }

  /** The name of the zone in use. */
  get zone(): string {
    return this.zones.zone.name ?? "";
  }

  nodeFor(key: Bin): string {
    return this.zones.seat(toBytes(key))?.name ?? "";
  }

  live(): string[] {
    const { seats } = this.zones.zone.view;
    return seats.filter((s) => s.member.isUp).map((s) => s.name);
  }

  /** A TAKE from as many `buckets`, the key of one of them `first`, at the server
   * of `route`. */
  async take(
    frame: Uint8Array,
    buckets: number,
    first: Bin,
    route: Bin | undefined,
  ): Promise<Reply> {
    if (this.zones.dead) throw this.zones.dead;
    if (route === undefined && buckets > 1 && this.zones.mostServers > 1) {
      throw new NoRouteError(buckets);
    }
    this.zones.wake();
    return this.send(toBytes(route ?? first), frame, MOVES);
  }

  /** Send a request of one key where it goes, or a ping everywhere. */
  request(frame: Uint8Array): Promise<Reply> {
    const { zones } = this;
    if (zones.dead) return Promise.reject(zones.dead);
    const op = frame[0] as Op;
    // A ping is for the cluster, not for one key: every server answers it,
    // which is also how a dropped server is found to be back early.
    if (op === Op.Ping) return this.ping();
    zones.wake();
    return this.send(keyOf(op, frame.subarray(HEADER_LEN)), frame, MOVES);
  }

  private async ping(): Promise<Reply> {
    await this.zones.ping();
    return { status: Status.Ok, body: EMPTY };
  }

  /** Send a request to the server that has `key`, or by now has it: `moves` times
   * at most. Every `await` on the way is felt, so what a failure takes is in
   * {@link again}. */
  private async send(
    key: Uint8Array,
    frame: Uint8Array,
    moves: number,
  ): Promise<Reply> {
    const seat = this.zones.seat(key) ?? (await this.zones.find(key));
    try {
      return await this.zones.call(seat, frame);
    } catch (e) {
      return this.again(e, seat, key, frame, moves);
    }
  }

  /** After a request for `key` failed at `seat` with `e`: send it to the server
   * that has the key if that is another one, or else fail. */
  private async again(
    e: unknown,
    seat: Seat,
    key: Uint8Array,
    frame: Uint8Array,
    moves: number,
  ): Promise<Reply> {
    let failure = e;
    if (e instanceof MovedError && moves > 0) {
      const next = await this.zones.find(key).catch((none) => {
        failure = none;
        return null;
      });
      if (next && !(next.member === seat.member && isSame(next, seat))) {
        // The one that is there did it all the same, and is the one to ask.
        if (e.answer !== null && isSame(e.is, next)) return e.answer;
        return this.send(key, frame, moves - 1);
      }
    }
    const op = frame[0] as Op;
    if (!isUpdate(op) || !unreachable(failure)) throw failure;
    // What was not made is made up for, and if it was a DEL it is made by that.
    const [deleted] = await this.makeUp(seat, [key]);
    if (op === Op.Del && deleted !== undefined) return deleted;
    throw failure;
  }

  /**
   * Have `keys` deleted everywhere after an update of them at `failed` was not
   * answered: by the next server on the ring, and if that fails too by the one
   * after it, in the next zone if there is none left in this one. If `failed`
   * is all there is, it is asked itself, as it is where there is no log. What the
   * server that did it replied, for each.
   */
  private async makeUp(
    failed: Seat,
    keys: readonly Uint8Array[],
  ): Promise<(Reply | undefined)[]> {
    const { zones } = this;
    const replies: (Reply | undefined)[] = keys.map(() => undefined);
    let left = keys.map((key, at) => ({ key, at }));
    const logs = (s: Seat) => s.member.identity?.hasLog;
    /** Whether `failed` has a log, as far as is known. */
    let hasLog = logs(failed) ?? true;
    /** Those that failed, but `failed` only once it was asked again. */
    const tried = new Set<unknown>();
    /** Those where another server was than before. */
    const moved = new Set<unknown>();
    const isLeft = (s: Seat) => s.member.isUp && !tried.has(s.member);
    // It may be at another address by now.
    const isIt = (s: Seat) => isSame(s, failed);
    const isNext = (s: Seat) =>
      hasLog && logs(s) !== false && !isIt(s) && isLeft(s);
    for (let tries = 0; tries < TRIES && left.length > 0; tries++) {
      // biome-ignore lint/performance/noAwaitInLoops: one after the other
      await zones.turned();
      const { zone } = zones;
      const parcels = new Map<Seat, typeof left>();
      const nowhere: typeof left = [];
      for (const item of left) {
        const next = zone.locate(item.key, isNext);
        const itself = zone.view.seats.find((s) => isIt(s) && isLeft(s));
        const seat = next !== null && isNext(next) ? next : itself;
        if (seat !== undefined) put(parcels, seat, item);
        else nowhere.push(item);
      }
      left = [];
      if (nowhere.length > 0) {
        // The last server may have been dropped just then. Or they all failed, but
        // not often enough for the client to leave the zone: until it does, or one
        // answers, they are asked again.
        const isUp = zone.view.seats.some(
          (s) => tried.has(s.member) && s.member.isUp,
        );
        if (zones.isLeaving(zone)) left = nowhere;
        else if (isUp && zones.canLeave) {
          tried.clear();
          left = nowhere;
        }
      }
      const asked = [...parcels].map(async ([seat, items]) => {
        const frame = encodeBatchOf(items.map((i) => encodeDelFrame(i.key)));
        try {
          const { body } = await zones.call(seat, frame);
          const got = repliesTo(items.length, body);
          // Without a log it has told nobody, and nor may `failed` have one.
          if (logs(seat) === false && !isIt(seat)) {
            hasLog = logs(failed) ?? false;
            return items;
          }
          for (const [i, { at }] of items.entries()) replies[at] = got[i];
          return [];
        } catch (e) {
          // Another server is there by now: that one may be asked, but once.
          const isFirst = e instanceof MovedError && !moved.has(seat.member);
          (isFirst ? moved : tried).add(seat.member);
          return items;
        }
      });
      left.push(...(await Promise.all(asked)).flat());
    }
    if (replies.includes(undefined))
      console.warn(
        "oxicache: an update was not confirmed, and could not be made up for: other servers may keep an old value",
      );
    return replies;
  }

  /**
   * Send every item of a batch where it would go alone, one request per server
   * and all at once, and put the answers back in order. A server that fails costs
   * its items: each has that failure, and the others their answers. The call fails
   * if no server answered its share, or one with something else than a reply to
   * each item.
   */
  async batch(frame: Uint8Array): Promise<Answers> {
    const { zones } = this;
    if (zones.dead) throw zones.dead;
    zones.wake();
    const body = frame.subarray(HEADER_LEN);
    const n = loadU32(body, 0);
    // An empty batch asks nobody anything.
    if (n === 0) return { body: encodeReplies([]) };
    await zones.turned();
    const { seats } = zones.zone.view;
    const only = seats.length === 1 ? zones.seat(EMPTY) : null;
    const replies: Reply[] = [];
    let failed: Failed[];
    if (only === null) failed = await this.split(itemsOf(body), MOVES, replies);
    else {
      // The only server there is gets it whole, with no key looked at.
      try {
        return await zones.call(only, frame);
      } catch (e) {
        const items = itemsOf(body);
        const again = await this.notAnswered(only, items, e, MOVES, replies);
        failed = await this.split(again, MOVES - 1, replies);
      }
    }
    const [first] = failed;
    if (first === undefined) return { body: encodeReplies(replies) };
    const missed = failed.reduce((sum, f) => sum + f.items.length, 0);
    if (missed === n || failed.some((f) => f.e instanceof NoReplyError))
      throw first.e;
    const failures = new Map<number, Error>();
    for (const { items, e } of failed) {
      // The caller tells it from a value by that.
      const why = e instanceof Error ? e : new Error(String(e), { cause: e });
      // A delete among them may have been made up for.
      for (const { at } of items) if (!replies[at]) failures.set(at, why);
    }
    // Nothing is at the places of those.
    const answered = Object.values(replies);
    return { body: encodeReplies(answered), failures };
  }

  /** Send `items` in a parcel for each server, and have `replies` at the place of
   * each but those that failed. */
  private async split(
    items: readonly Item[],
    moves: number,
    replies: Reply[],
  ): Promise<Failed[]> {
    let left = items;
    const failed: Failed[] = [];
    for (let more = moves; left.length > 0; more--) {
      // biome-ignore lint/performance/noAwaitInLoops: again only if servers are others
      await this.zones.turned();
      const parcels = new Map<Seat, Item[]>();
      const nowhere: Item[] = [];
      for (const item of left) {
        const seat = this.zones.seat(item.key);
        if (seat === null) nowhere.push(item);
        else put(parcels, seat, item);
      }
      if (nowhere.length > 0)
        failed.push({ items: nowhere, e: this.zones.noSeat() });
      // Every server is waited for even after one fails: each is applying its
      // share.
      const landed = [...parcels].map(async ([seat, items]) => {
        try {
          const frame = encodeBatchOf(items.map((i) => i.raw));
          const { body } = await this.zones.call(seat, frame);
          const got = repliesTo(items.length, body);
          // biome-ignore lint/style/noNonNullAssertion: as many replies as items
          for (const [i, { at }] of items.entries()) replies[at] = got[i]!;
          return [];
        } catch (e) {
          return this.notAnswered(seat, items, e, more, replies).catch(
            (e: unknown) => {
              failed.push({ items, e });
              return [];
            },
          );
        }
      });
      const again = (await Promise.all(landed)).flat();
      left = again.sort((a, b) => a.at - b.at);
    }
    return failed;
  }

  /**
   * The `items` that went to `seat` were not answered, for the reason `e`: those
   * of them to send again, as another server is there by now. If there are none,
   * what they update is deleted, which is the answer to those that were to do just
   * that. If there are others it fails with `e`: they have none.
   */
  private async notAnswered(
    seat: Seat,
    items: readonly Item[],
    e: unknown,
    moves: number,
    replies: Reply[],
  ): Promise<readonly Item[]> {
    if (e instanceof MovedError && moves > 0) {
      await this.zones.turned();
      const now = items.map((i) => this.zones.seat(i.key));
      if (now.some((s) => s?.member !== seat.member || !isSame(s, seat))) {
        const { is, answer } = e;
        // The one that is there did them all the same, and may be the one to ask.
        const got = answer === null ? [] : repliesTo(items.length, answer.body);
        return items.filter((item, i) => {
          const [to, reply] = [now[i], got[i]];
          if (!(to && reply && isSame(to, is))) return true;
          replies[item.at] = reply;
          return false;
        });
      }
    }
    if (!unreachable(e)) throw e;
    const updates = items.filter((i) => isUpdate(i.op));
    const deleted = await this.makeUp(
      seat,
      updates.map((i) => i.key),
    );
    for (const [i, { op, at }] of updates.entries()) {
      const reply = deleted[i];
      if (op === Op.Del && reply !== undefined) replies[at] = reply;
    }
    if (items.some((i) => replies[i.at] === undefined)) throw e;
    return [];
  }
}

/** The replies to `n` items. */
function repliesTo(n: number, body: Uint8Array): Reply[] {
  let got: Reply[];
  try {
    got = decodeReplies(body);
  } catch (e) {
    throw new NoReplyError((e as Error).message);
  }
  if (got.length !== n)
    throw new NoReplyError(
      `server answered ${got.length} replies for ${n} ops`,
    );
  return got;
}
