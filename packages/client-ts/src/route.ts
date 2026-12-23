/**
 * Where every request goes in a cluster of zones, each holding a copy:
 *
 * | op | where it goes |
 * |---|---|
 * | `GET`, `TTL` | own zone; on a miss or a failure, one other |
 * | `LEASEGET` | own zone; another only on a failure |
 * | `SET`, `SETEX`, `SETXF`, `EXPIRE`, `PERSIST` | every zone; waits for the own one |
 * | `DEL` | every zone that is up; waits for all of them |
 * | `LEASESET` | the zone that gave the lease, then as a plain write to the others |
 * | `ADD`, `GETDEL`, `INCR`, `DECR` | the home zone; if that changed the key, a `DEL` to the others |
 * | `TAKE` | the home zone |
 * | `BATCH` | each item as it would go alone |
 *
 * The *own* zone is the one the client was given, or the fastest; the *home*
 * zone the one whose name sorts first, up or not, so that every client has the
 * same. The *other* zone of a read is the home one, or the next by name after
 * it.
 *
 * What a request does not wait for is still sent before what the caller asks
 * next, so one caller's requests take effect in every zone in the order they
 * were made. The writes after a `LEASESET` cannot be, and are left out if the
 * caller went on to change the key.
 *
 * The Rust client's `src/route.rs` does the same.
 */
import { hash } from "./ring.js";
import type { Seat, Servers, Zone } from "./servers.js";
import { isZoneUp, MOVES, NotSentError, unreachable } from "./servers.js";
import {
  ClosedError,
  type Compression,
  IdentityError,
  MovedError,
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
  plainSetFrame,
  Reader,
  type Reply,
  Status,
  setPrefix,
  toBytes,
} from "./wire.js";

/** Bytes in the `u32` length that a SET body puts its key behind. */
const U32 = 4;
const U64 = 8;

/**
 * The most that is under way to one server with nobody waiting for it, in
 * bytes. Past it, what a server that stopped answering is not told is a write
 * its zone misses, as if it were down.
 */
const BEHIND_MAX = 64 << 20;

/** What a request takes besides its frame, about. */
const REQUEST_SIZE = 256;

const utf8 = new TextEncoder();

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

/** How an op goes; see the table above. */
type Kind = "read" | "write" | "del" | "home";

function kindOf(op: number): Kind {
  switch (op) {
    case Op.Set:
    case Op.SetEx:
    case Op.SetXf:
    case Op.Expire:
    case Op.Persist:
      return "write";
    case Op.Del:
      return "del";
    case Op.Add:
    case Op.GetDel:
    case Op.Incr:
    case Op.Decr:
      return "home";
    default:
      return "read";
  }
}

/** Whether every zone is told `op` as it is. */
function isToAll(op: number): boolean {
  const kind = kindOf(op);
  return kind === "write" || kind === "del";
}

/** Resolves when `p` is done, whatever came of it. */
function settled(p: Promise<unknown>): Promise<unknown> {
  return p.catch(() => undefined);
}

/** Whether what a request to `seat` asked for may have been done although it
 * failed. `wasUp`, whether anyone thought the server was there. */
function isLost(e: unknown, seat: Seat, wasUp: boolean): boolean {
  if (e instanceof ClosedError || e instanceof DecodeError) return true;
  // `tcp` says when it lost a request that was sent; a failed `fetch` may be
  // anything.
  return (
    !seat.member.ordered &&
    wasUp &&
    unreachable(e) &&
    !(e instanceof IdentityError || e instanceof NotSentError)
  );
}

/** The `u32` a lease token has for the zone that gave it. */
function zoneHash(name: string): number {
  return hash(utf8.encode(name));
}

/** The name of a key in one zone, for a map. */
function tag(zone: string, key: Uint8Array): string {
  let s = `${zone}\0`;
  for (const b of key) s += String.fromCharCode(b);
  return s;
}

function isMiss(reply: Reply | undefined): boolean {
  return reply === undefined || reply.status === Status.NotFound;
}

/** A LEASESET under way. */
interface Fill {
  /** Whether the lease is of the home zone. */
  readonly atHome: boolean;
  /**
   * What was asked for the key since: the EXPIRE or PERSIST that the other
   * zones are to have after the value, or something that the value is not to be
   * written over.
   */
  since: Uint8Array | "overtaken" | null;
  /**
   * Of a lease that is not of the home zone: the calls made since that the home
   * zone has yet to decide. If they change nothing, the value is copied after
   * all.
   */
  readonly undecided: Promise<unknown>[];
}

/** What the next request for some keys waits for. */
interface Turn {
  readonly done: Promise<unknown>;
  /** The keys, by zone. */
  readonly tags: string[];
  /** It is done, and stays only until those that waited have been sent. */
  isOver: boolean;
}

/** One item of a batch. */
interface Item {
  /** Its place among those sent together. */
  readonly at: number;
  readonly op: number;
  readonly key: Uint8Array;
  /** As it is in the batch, op and length included. */
  readonly raw: Uint8Array;
}

/** The items of a batch that go to one server. */
interface Parcel {
  readonly zone: Zone;
  readonly seat: Seat;
  readonly items: Item[];
  /** Whether an answer in it is waited for. */
  awaited: boolean;
}

/** The parcels of a batch, one per server. */
class Parcels {
  readonly all = new Map<Seat, Parcel>();

  constructor(
    private readonly servers: Servers,
    // One clock reading routes them all, as in the Rust client.
    private readonly now: number,
  ) {}

  add(zone: Zone, item: Item, awaited: boolean): void {
    const seat = this.servers.seat(zone, item.key, this.now);
    if (seat === null) throw noneLeft(zone);
    let parcel = this.all.get(seat);
    if (parcel === undefined) {
      parcel = { zone, seat, items: [], awaited: false };
      this.all.set(seat, parcel);
    }
    parcel.items.push(item);
    parcel.awaited ||= awaited;
  }
}

/** What came of the items of a batch in each zone they were sent to. */
class Replies {
  private readonly got = new Map<string, Reply[]>();
  /** The items that failed somewhere after they may have been done there. */
  readonly lost = new Set<number>();
  failure: { e: unknown } | null = null;

  at(zone: Zone, item: number): Reply | undefined {
    return this.got.get(zone.name)?.[item];
  }

  set(zone: Zone, item: number, reply: Reply): void {
    let got = this.got.get(zone.name);
    if (got === undefined) {
      got = [];
      this.got.set(zone.name, got);
    }
    got[item] = reply;
  }

  fail(e: unknown): void {
    this.failure ??= { e };
  }
}

function noneLeft(zone: Zone): IdentityError {
  return new IdentityError(
    `no server of zone ${JSON.stringify(zone.name)} can be used: they were refused`,
  );
}

/**
 * How many of the items after `start` can go out at once, with several zones.
 *
 * The items for one key are applied in order, which takes more than sending
 * them in order when an item is not done with its first answer: a read that may
 * go on to another zone must not find there what a later write put, and what
 * follows a change at home must wait for the other zones to be told.
 */
function stageEnd(items: readonly Item[], start: number): number {
  const read = new Set<string>();
  const changed = new Set<string>();
  for (let i = start; i < items.length; i++) {
    // biome-ignore lint/style/noNonNullAssertion: i < length
    const { op, key } = items[i]!;
    const kind = kindOf(op);
    const k = tag("", key);
    // Two in a row at home are in order there, and tell the others alike.
    if (
      (changed.has(k) && kind !== "home") ||
      (read.has(k) && kind !== "read")
    ) {
      return i;
    }
    if (kind === "read") read.add(k);
    if (kind === "home") changed.add(k);
  }
  return items.length;
}

/** Copies of the keyspace, one per zone, each spread over its servers: what a
 * `Client` sends its requests to. */
export class ClusterTransport {
  /** Requests under way that no caller waits for. */
  private readonly behind = new Set<Promise<unknown>>();
  /** Calls under way that may still have something to tell the other zones,
   * whether or not anyone waits for them. */
  private readonly calls = new Set<Promise<unknown>>();
  /**
   * The last write for each key and zone, over transports that do not keep
   * requests in order: what the next request for the key waits for. Calls that
   * overlap would otherwise leave each zone with the value of another. Over
   * those that do, what is being sent again since its server is another one by
   * now, which a later request would overtake.
   */
  private readonly last = new Map<string, Turn>();
  /**
   * The lease sets under way, by key and in order: their value is still to be
   * written to the other zones, behind whatever this client asks for the key
   * meanwhile, which it must not undo there.
   */
  private readonly filling = new Map<string, Fill[]>();

  constructor(private readonly servers: Servers) {
    servers.onMove = (seat, key, done) => this.hold(seat, [key], done);
  }

  get compression(): Compression | undefined {
    return this.servers.compression;
  }

  /** Whether the cluster is usable; its servers come and go under it. */
  get isOpen(): boolean {
    return this.servers.dead === null;
  }

  close(): void {
    this.servers.close();
  }

  nodeFor(key: Bin): string {
    const now = performance.now();
    const zone = this.servers.own(now);
    return (zone && this.servers.seat(zone, toBytes(key), now)?.name) ?? "";
  }

  nodeIn(name: string, key: Bin): string | null {
    const zone = this.servers.view.zones.find((z) => z.name === name);
    if (zone === undefined) return null;
    const seat = this.servers.seat(zone, toBytes(key), performance.now());
    return seat?.name ?? null;
  }

  zones(): string[] {
    return this.servers.view.zones.map((z) => z.name);
  }

  live(): string[] {
    const now = performance.now();
    const { seats } = this.servers.view;
    return seats.filter((s) => s.member.isUp(now)).map((s) => s.name);
  }

  /** Wait until every zone has answered what the calls made so far did not
   * wait for. What comes meanwhile is not: it may never end. */
  async flush(): Promise<void> {
    // Once these are done, what they had to tell is among the others.
    await Promise.all(this.calls);
    await Promise.all(this.behind);
  }

  /** Have {@link flush} wait for `call`, and for what it leaves behind. */
  private track(call: Promise<Reply>): Promise<Reply> {
    if (this.servers.view.zones.length < 2) return call;
    const done = settled(call);
    this.calls.add(done);
    done.then(() => this.calls.delete(done));
    return call;
  }

  /**
   * Send a TAKE of `buckets` buckets, the first under `first`, to the server of
   * the home zone that `route` belongs to, or without one to the bucket's own.
   * Several buckets are taken from in one step only on one server, so without
   * a route they are refused as soon as the zone has several servers, wherever
   * the keys fall: going by that would refuse some callers and not others.
   */
  async take(
    frame: Uint8Array,
    buckets: number,
    first: Bin,
    route: Bin | undefined,
  ): Promise<Reply> {
    if (this.servers.dead) throw this.servers.dead;
    const { home } = this.servers;
    if (home === null) throw nobody();
    if (route === undefined && buckets > 1 && home.seats.length > 1) {
      throw new Error(
        `taking from ${buckets} buckets at once in a zone of several servers needs a route`,
      );
    }
    return this.send(home, toBytes(route ?? first), frame);
  }

  /** Send a request where its op and key belong; a batch is split and answered
   * as one. A TAKE goes through {@link take}. `lease` is the zone's part of the
   * token of a LEASESET. */
  request(frame: Uint8Array, lease = 0): Promise<Reply> {
    if (this.servers.dead) return Promise.reject(this.servers.dead);
    const op = frame[0] as Op;
    // A ping is for the cluster, not for one key: every server answers it,
    // which is also how a dropped server is found to be back early.
    if (op === Op.Ping) return this.ping();
    if (op === Op.Batch) return this.track(this.batch(frame));
    const now = performance.now();
    const own = this.servers.own(now);
    if (own === null) return Promise.reject(nobody());
    const key = keyOf(op, frame.subarray(HEADER_LEN));
    if (op === Op.LeaseSet)
      return this.track(this.leaseSet(own, key, frame, lease));
    // With one zone there is nobody else to ask or to tell. Not worth a step
    // more: every `await` on the way is felt.
    if (this.servers.view.zones.length === 1 && op !== Op.LeaseGet)
      return this.send(own, key, frame, now);
    const kind = kindOf(op);
    if (kind !== "home") this.asked(op, key, frame);
    switch (kind) {
      case "read":
        return this.read(own, op, key, frame);
      case "write":
        return this.write(own, key, frame);
      case "del":
        return this.del(own, key, frame);
      case "home": {
        const call = this.track(this.atHome(own, key, frame));
        this.deciding(key, call);
        return call;
      }
    }
  }

  private async ping(): Promise<Reply> {
    await this.servers.ping();
    return { status: Status.Ok, body: EMPTY };
  }

  /** The zone to turn to when `own` does not have it: the first by name that is
   * up, which is the home zone unless that is the one. */
  private other(own: Zone, now: number): Zone | undefined {
    return this.servers.up(now).find((z) => z.name !== own.name);
  }

  private others(own: Zone): Zone[] {
    if (this.servers.view.zones.length < 2) return [];
    const up = this.servers.up(performance.now());
    return up.filter((z) => z.name !== own.name);
  }

  private async read(
    own: Zone,
    op: number,
    key: Uint8Array,
    frame: Uint8Array,
  ): Promise<Reply> {
    let from = own;
    let reply: Reply | undefined;
    let failure: { e: unknown } | null = null;
    try {
      reply = await this.send(own, key, frame);
    } catch (e) {
      if (!unreachable(e)) throw e;
      failure = { e };
    }
    if (reply === undefined || (isMiss(reply) && op !== Op.LeaseGet)) {
      const other = this.other(own, performance.now());
      if (other !== undefined) {
        try {
          reply = await this.send(other, key, frame);
          from = other;
          failure = null;
        } catch {
          // It says nothing more than what the own zone did.
        }
      }
    }
    if (failure !== null) throw failure.e;
    const { status, body } = reply as Reply;
    if (status !== Status.Lease) return { status, body };
    // Which zone it is from, for the LEASESET.
    const token = new Uint8Array(body.length + U32);
    token.set(body);
    new DataView(token.buffer).setUint32(
      body.length,
      zoneHash(from.name),
      true,
    );
    return { status, body: token };
  }

  private async write(
    own: Zone,
    key: Uint8Array,
    frame: Uint8Array,
  ): Promise<Reply> {
    const first = this.sendInTurn(own, key, frame);
    const behind = new Map<string, Promise<Reply | null>>();
    for (const zone of this.others(own))
      behind.set(zone.name, this.sendBehind(zone, key, frame));
    const reply = await first;
    if (!isMiss(reply)) return reply;
    // The own zone does not have what a read would find in the other: a
    // counter, say, which only the home zone keeps.
    const other = this.other(own, performance.now());
    return (await behind.get(other?.name ?? "")) ?? reply;
  }

  private async del(
    own: Zone,
    key: Uint8Array,
    frame: Uint8Array,
  ): Promise<Reply> {
    const up = this.servers.up(performance.now());
    const zones = up.length > 0 ? up : [own];
    // Every one is waited for: the one that fails may not be the last to
    // delete it.
    const results = await Promise.allSettled(
      zones.map((zone) => this.sendInTurn(zone, key, frame)),
    );
    let deleted: Reply | undefined;
    for (const result of results) {
      if (result.status === "rejected") throw result.reason;
      if (isMiss(deleted)) deleted = result.value;
    }
    return deleted as Reply;
  }

  private async atHome(
    own: Zone,
    key: Uint8Array,
    frame: Uint8Array,
  ): Promise<Reply> {
    const home = this.servers.home ?? own;
    const now = performance.now();
    const seat = this.servers.seat(home, key, now);
    const wasUp = isZoneUp(home, now);
    const tellOthers = () => {
      this.changed(key);
      const others = this.others(home);
      if (others.length === 0) return;
      const del = encodeDelFrame(key);
      for (const zone of others) this.sendBehind(zone, key, del, true);
    };
    try {
      const reply = await this.send(home, key, frame);
      if (reply.status === Status.Ok) tellOthers();
      return reply;
    } catch (e) {
      // It may have been applied.
      if (seat !== null && isLost(e, seat, wasUp)) tellOthers();
      throw e;
    }
  }

  private async leaseSet(
    own: Zone,
    key: Uint8Array,
    frame: Uint8Array,
    lease: number,
  ): Promise<Reply> {
    const { zones } = this.servers.view;
    const from =
      zones.find((z) => zoneHash(z.name) === lease) ??
      // A token that was not a client's.
      (lease === 0 ? own : undefined);
    // The zone is gone, and its leases with it.
    if (from === undefined) return { status: Status.NotFound, body: EMPTY };
    if (this.servers.view.zones.length === 1)
      return this.send(from, key, frame);
    const fill: Fill = {
      atHome: from.name === this.servers.home?.name,
      since: null,
      undecided: [],
    };
    const name = tag("", key);
    const fills = this.filling.get(name) ?? [];
    this.filling.set(name, fills);
    fills.push(fill);
    let isTaken = false;
    let isLast = false;
    let reply: Reply;
    try {
      // An EXPIRE that overtook it there would find nothing to expire.
      reply = await this.sendInTurn(from, key, frame);
      isTaken = reply.status === Status.Ok;
      while (isTaken && fill.since !== "overtaken" && fill.undecided.length > 0)
        // biome-ignore lint/performance/noAwaitInLoops: more may come meanwhile
        await Promise.all(fill.undecided.splice(0));
    } finally {
      const at = fills.indexOf(fill);
      isLast = at >= 0 && fill.since !== "overtaken";
      // One that was taken goes before all that were made earlier.
      if (at >= 0) fills.splice(isTaken ? 0 : at, isTaken ? at + 1 : 1);
      if (fills.length === 0 && this.filling.get(name) === fills)
        this.filling.delete(name);
    }
    if (isTaken && isLast) {
      const plain = plainSetFrame(frame);
      for (const zone of this.others(from)) {
        this.sendBehind(zone, key, plain);
        if (fill.since instanceof Uint8Array)
          this.sendBehind(zone, key, fill.since);
      }
    }
    return reply;
  }

  /** `op`, which is not decided at home, is being sent for `key`; see
   * {@link filling}. */
  private asked(op: number, key: Uint8Array, frame: Uint8Array): void {
    if (this.filling.size === 0) return;
    if (kindOf(op) === "read") return;
    for (const fill of this.filling.get(tag("", key)) ?? []) {
      if (fill.since === "overtaken") continue;
      const touches = op === Op.Expire || op === Op.Persist;
      fill.since = touches ? frame : "overtaken";
    }
  }

  /** `call` was sent to the home zone, which may change `key` or not:
   * {@link changed} is told before it is done. */
  private deciding(key: Uint8Array, call: Promise<unknown>): void {
    if (this.filling.size === 0) return;
    // In the zone of the lease it comes after the LEASESET, and is answered
    // after it.
    for (const fill of this.filling.get(tag("", key)) ?? [])
      if (!fill.atHome) fill.undecided.push(settled(call));
  }

  /** `key` was changed in the home zone. */
  private changed(key: Uint8Array): void {
    if (this.filling.size === 0) return;
    for (const fill of this.filling.get(tag("", key)) ?? [])
      fill.since = "overtaken";
  }

  /** The zone called that, as it is by now. */
  private zone(name: string): Zone | undefined {
    return this.servers.view.zones.find((z) => z.name === name);
  }

  /** Have a request answered by the server of `zone` that has `key`, up or
   * not. */
  private send(
    zone: Zone,
    key: Uint8Array,
    frame: Uint8Array,
    now = performance.now(),
  ): Promise<Reply> {
    const seat = this.servers.seat(zone, key, now);
    if (seat === null) return Promise.reject(noneLeft(zone));
    const before = this.before(seat, [key]);
    return before === null
      ? this.servers.call(seat, frame, key)
      : before.then(() => {
          // It may be down by now, and another in its place.
          const there = this.zone(zone.name) ?? zone;
          const next = this.servers.seat(there, key, performance.now()) ?? seat;
          const failure = this.servers.givenUp(next, now);
          if (failure !== null) throw failure;
          return this.servers.call(next, frame, key);
        });
  }

  /** The same for a write, which the next request for the key comes after. */
  private sendInTurn(
    zone: Zone,
    key: Uint8Array,
    frame: Uint8Array,
  ): Promise<Reply> {
    const now = performance.now();
    const seat = this.servers.seat(zone, key, now);
    const sent = this.send(zone, key, frame, now);
    if (seat !== null) this.inTurn(seat, [key], sent);
    return sent;
  }

  /** The next request for one of `keys` to the zone of `seat` waits for `sent`,
   * unless the transport sees to that itself. */
  private inTurn(
    seat: Seat,
    keys: readonly Uint8Array[],
    sent: Promise<unknown>,
  ): void {
    if (seat.member.ordered || keys.length === 0) return;
    const turn = this.turn(seat, keys, sent);
    turn.done.then(() => this.end(turn));
  }

  /** The next request for one of `keys` waits for `sent`, which is on its way
   * from `seat` to where they are now. Where requests have no order, it does so
   * already. */
  private hold(
    seat: Seat,
    keys: readonly Uint8Array[],
    sent: Promise<unknown>,
  ): void {
    if (!seat.member.ordered) return;
    const turn = this.turn(seat, keys, sent);
    turn.done.then(() => {
      turn.isOver = true;
      // Not before those that waited have been sent, or one that comes now
      // would overtake them.
      setTimeout(() => this.end(turn));
    });
  }

  private turn(
    seat: Seat,
    keys: readonly Uint8Array[],
    sent: Promise<unknown>,
  ): Turn {
    const tags = keys.map((k) => tag(seat.zone, k));
    const turn = { done: settled(sent), tags, isOver: false };
    for (const t of tags) this.last.set(t, turn);
    return turn;
  }

  private end(turn: Turn): void {
    for (const t of turn.tags)
      if (this.last.get(t) === turn) this.last.delete(t);
  }

  /** What was sent to `seat` for one of `keys` and has to be done first, if
   * anything: a transport that keeps requests in order sees to that itself. */
  private before(
    seat: Seat,
    keys: readonly Uint8Array[],
  ): Promise<unknown> | null {
    if (this.last.size === 0) return null;
    const turns = keys.flatMap((k) => this.last.get(tag(seat.zone, k)) ?? []);
    const [first] = turns;
    if (first === undefined) return null;
    const all = Promise.all(turns.map((turn) => turn.done));
    // The other keys of a batch wait with the one that has to, and what comes
    // next for them is not to go ahead of it.
    if (turns.some((turn) => !turn.isOver)) this.hold(seat, keys, all);
    // No turn of its own: a key that is asked for all the time would never get
    // out of this.
    else
      for (const t of keys.map((k) => tag(seat.zone, k)))
        if (!this.last.has(t)) {
          this.last.set(t, first);
          first.tags.push(t);
        }
    return all;
  }

  /** Send a request to the server of `zone` that has `key` without waiting for
   * it, unless that is down; the answer, or `null` if there is none. */
  private sendBehind(
    zone: Zone,
    key: Uint8Array,
    frame: Uint8Array,
    isStale = false,
  ): Promise<Reply | null> {
    const now = performance.now();
    const seat = this.servers.seat(zone, key, now);
    if (seat === null || !seat.member.isUp(now)) return Promise.resolve(null);
    const item = { at: 0, op: frame[0] as Op, key, raw: frame };
    return this.follow(seat, [item], frame, isStale);
  }

  /**
   * Send what nobody waits for. If it deletes copies that are stale since a
   * change at home, once more if it is lost with its connection: a later write
   * that it then comes after is a miss there, which the home zone answers.
   */
  private follow(
    seat: Seat,
    items: readonly Item[],
    frame: Uint8Array,
    isStale: boolean,
  ): Promise<Reply | null> {
    const { member } = seat;
    const keys = items.map((i) => i.key);
    const size = frame.length + REQUEST_SIZE;
    // One that is larger than the limit goes when nothing else is there.
    if (member.behind > 0 && member.behind + size > BEHIND_MAX) {
      console.warn(
        `oxicache: a write to ${seat.name} in zone ${seat.zone} was left out: too many are under way`,
      );
      return Promise.resolve(null);
    }
    member.behind += size;
    const since = performance.now();
    // The only one there is goes where its server went by itself, unless that
    // has to be looked at first.
    const only = items.length === 1 && !isStale ? keys[0] : undefined;
    const anew = (to: Seat) => (e: MovedError) =>
      this.anew(e, to, items, new Replies(), MOVES, isStale);
    const send = async (to: Seat, again: boolean): Promise<Reply | null> => {
      if (this.servers.givenUp(to, since) !== null) return null;
      try {
        return await this.servers.call(to, frame, only ?? anew(to));
      } catch (e) {
        // By now it may be the home zone, whose own changes are not copies.
        const isLost = unreachable(e) && !(e instanceof MovedError);
        if (again && isLost && to.zone !== this.servers.home?.name)
          return send(to, false);
        return null;
      }
    };
    const before = this.before(seat, keys);
    const done =
      before === null
        ? send(seat, isStale)
        : before.then(async () => {
            // As in `landParcel`.
            if (!member.ordered) return send(seat, isStale);
            if (only === undefined) {
              const replies = new Replies();
              await this.split(seat.zone, items, replies, MOVES, isStale);
              return null;
            }
            const there = this.zone(seat.zone);
            const now = performance.now();
            const next = there && this.servers.seat(there, only, now);
            return send(next ?? seat, isStale);
          });
    this.inTurn(seat, keys, done);
    this.behind.add(done);
    done.then(() => {
      member.behind -= size;
      this.behind.delete(done);
    });
    return done;
  }

  /**
   * Send every item of a batch where it would go alone, one request per server
   * and all at once, and put the answers back in order. The call fails if any
   * request does whose answer it needs (with one zone, any), but that is not
   * atomic: the servers that answered have applied their share.
   */
  private async batch(frame: Uint8Array): Promise<Reply> {
    const body = frame.subarray(HEADER_LEN);
    // An empty batch asks nobody anything.
    if (new Reader(body).u32() === 0)
      return { status: Status.Ok, body: encodeReplies([]) };
    const { zones } = this.servers.view;
    const [only] = zones;
    if (only === undefined) throw nobody();
    const seat = only.seats[0];
    if (
      zones.length === 1 &&
      only.seats.length === 1 &&
      seat !== undefined &&
      this.last.size === 0
    ) {
      // The only server there is gets it whole, with no key looked at, unless
      // something else is to go first.
      return this.servers.call(seat, frame, (e) => {
        const items = itemsOf(body);
        const sent = this.servers.moved(seat, EMPTY).then((next) => {
          if (next === null) throw e;
          return this.stages(items, MOVES - 1);
        });
        this.hold(
          seat,
          items.map((i) => i.key),
          sent,
        );
        return sent;
      });
    }
    return this.stages(itemsOf(body), MOVES);
  }

  /** The items of a batch, those of one key in their order. */
  private async stages(items: readonly Item[], moves: number): Promise<Reply> {
    const n = items.length;
    const out: Reply[] = [];
    while (out.length < n) {
      const start = out.length;
      const end =
        this.servers.view.zones.length > 1 ? stageEnd(items, start) : n;
      const stage = items
        .slice(start, end)
        .map((item, at) => (start === 0 ? item : { ...item, at }));
      const answered = this.stage(stage, moves);
      for (const { op, key } of stage)
        if (kindOf(op) === "home") this.deciding(key, answered);
      // biome-ignore lint/performance/noAwaitInLoops: one has to be done before the next
      out.push(...(await answered));
    }
    return { status: Status.Ok, body: encodeReplies(out) };
  }

  /** Items of which none depends on what comes of another: they all go out at
   * once. */
  private async stage(items: readonly Item[], moves: number): Promise<Reply[]> {
    const now = performance.now();
    const own = this.servers.own(now);
    const home = this.servers.home;
    if (own === null || home === null) throw nobody();
    const other = this.other(own, now);
    const up = this.servers.up(now);
    const dels = up.length > 0 ? up : [own];

    const several = this.servers.view.zones.length > 1;
    const parcels = new Parcels(this.servers, now);
    for (const item of items) {
      // An item is what a request is.
      if (several && kindOf(item.op) !== "home")
        this.asked(item.op, item.key, item.raw);
      switch (kindOf(item.op)) {
        case "read":
          parcels.add(own, item, true);
          break;
        case "home":
          parcels.add(home, item, true);
          break;
        case "del":
          for (const zone of dels) parcels.add(zone, item, true);
          break;
        case "write": {
          parcels.add(own, item, true);
          // These may need what the other says.
          const asks = item.op === Op.Expire || item.op === Op.Persist;
          for (const zone of up)
            if (zone.name !== own.name)
              parcels.add(zone, item, asks && zone.name === other?.name);
          break;
        }
      }
    }
    const replies = new Replies();
    await this.deliver(parcels, replies, moves);

    // Reads that found nothing in the own zone ask the other.
    if (other !== undefined) {
      const again = new Parcels(this.servers, performance.now());
      for (const item of items)
        if (kindOf(item.op) === "read" && isMiss(replies.at(own, item.at)))
          again.add(other, item, true);
      await this.deliver(again, replies, moves);
    }

    // What changed at home, or may have, is gone from the other zones.
    const elsewhere = up.filter((z) => z.name !== home.name);
    const stale = new Parcels(this.servers, performance.now());
    const first = (zones: readonly (Zone | undefined)[], at: number) => {
      const found = zones.flatMap((z) => (z && replies.at(z, at)) ?? []);
      return found.find((reply) => !isMiss(reply)) ?? found[0];
    };
    const answer = ({ op, key, at }: Item): Reply | undefined => {
      switch (kindOf(op)) {
        case "read":
          return first([own, other], at);
        case "write":
          // The own zone has to have it, whatever the others say.
          return replies.at(own, at) && first([own, other], at);
        case "del":
          return dels.every((z) => replies.at(z, at))
            ? first(dels, at)
            : undefined;
        case "home": {
          const reply = replies.at(home, at);
          if (
            reply === undefined
              ? replies.lost.has(at)
              : reply.status === Status.Ok
          ) {
            // An item is what a request is.
            const raw = encodeDelFrame(key);
            this.changed(key);
            for (const zone of elsewhere)
              stale.add(zone, { at, op: Op.Del, key, raw }, false);
          }
          return reply;
        }
      }
    };
    const out = items.map(answer);
    await this.deliver(stale, replies, moves, true);
    const whole = out.filter((reply) => reply !== undefined);
    if (whole.length < out.length)
      throw replies.failure === null ? new ClosedError() : replies.failure.e;
    return whole;
  }

  /** Send every parcel, and wait for those that are waited for. */
  private async deliver(
    parcels: Parcels,
    replies: Replies,
    moves: number,
    isStale = false,
  ): Promise<void> {
    const now = performance.now();
    const waits: Promise<void>[] = [];
    for (const parcel of parcels.all.values()) {
      const { seat, items } = parcel;
      if (parcel.awaited) {
        const landed = this.landParcel(parcel, replies, moves);
        waits.push(landed);
        if (this.servers.view.zones.length > 1) {
          const writes = items.filter(({ op }) => isToAll(op));
          this.inTurn(
            seat,
            writes.map((i) => i.key),
            landed,
          );
        }
      } else if (seat.member.isUp(now)) {
        this.follow(
          seat,
          items,
          encodeBatchOf(items.map((i) => i.raw)),
          isStale,
        );
      }
    }
    await Promise.all(waits);
  }

  /** The answers to a parcel; one whose server is another by now is split anew
   * over those of its zone. Never rejects: `replies` has what failed. */
  private async landParcel(
    { zone, seat, items }: Parcel,
    replies: Replies,
    moves: number,
    isStale = false,
  ): Promise<void> {
    const since = performance.now();
    const wasUp = isZoneUp(zone, since);
    try {
      // One that is sent anew has had its turn.
      const before =
        moves < MOVES
          ? null
          : this.before(
              seat,
              items.map((i) => i.key),
            );
      if (before !== null) {
        await before;
        const failure = this.servers.givenUp(seat, since);
        if (failure !== null) throw failure;
        // It waited for one that was sent again: its server may be another too.
        if (seat.member.ordered) {
          const there = await this.split(zone.name, items, replies, moves);
          if (!there) replies.fail(noneLeft(zone));
          return;
        }
      }
      const frame = encodeBatchOf(items.map((i) => i.raw));
      const reply = await this.servers.call<null>(seat, frame, (e) => {
        if (moves === 0) throw e;
        return this.anew(e, seat, items, replies, moves, isStale);
      });
      if (reply === null) return;
      const got = decodeReplies(reply.body);
      if (got.length !== items.length) {
        throw new DecodeError(
          `server answered ${got.length} replies for ${items.length} ops`,
        );
      }
      for (const [i, item] of items.entries()) {
        // biome-ignore lint/style/noNonNullAssertion: as many replies as items
        replies.set(zone, item.at, got[i]!);
      }
    } catch (e) {
      const isMoved = e instanceof MovedError;
      // As in `follow`: once more, wherever that may be by now.
      if (isStale && moves > 0 && !isMoved && unreachable(e)) {
        if (this.servers.givenUp(seat, since) === null)
          await this.split(zone.name, items, replies, 1, true);
        return;
      }
      if (!isMoved && isLost(e, seat, wasUp))
        for (const { at } of items) replies.lost.add(at);
      replies.fail(e);
    }
  }

  /** Send the items of a parcel again, whose server is another one by now;
   * fails with `e`, which said so, if they have nowhere to go. */
  private anew(
    e: MovedError,
    seat: Seat,
    items: readonly Item[],
    replies: Replies,
    moves: number,
    isStale = false,
  ): Promise<null> {
    const keys = items.map((i) => i.key);
    // biome-ignore lint/style/noNonNullAssertion: a parcel has an item at least
    const sent = this.servers.moved(seat, keys[0]!).then((next) => {
      if (next === null) throw e;
      const there = this.split(seat.zone, items, replies, moves, isStale);
      return there.then((there) => {
        if (!there) throw e;
        return null;
      });
    });
    this.hold(seat, keys, sent);
    return sent;
  }

  /** Send `items` to the servers that `zone` has for them by now, ahead of what
   * waits for them; `false` if it has none. */
  private async split(
    zone: string,
    items: readonly Item[],
    replies: Replies,
    moves: number,
    isStale = false,
  ): Promise<boolean> {
    // As in `follow`: what is the home zone by now has no copies.
    if (isStale && zone === this.servers.home?.name) return false;
    const there = this.zone(zone);
    if (there === undefined || there.seats.length === 0) return false;
    const parcels = new Parcels(this.servers, performance.now());
    for (const item of items) parcels.add(there, item, true);
    await Promise.all(
      [...parcels.all.values()].map((p) =>
        this.landParcel(p, replies, moves - 1, isStale),
      ),
    );
    return true;
  }
}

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

/** No server ever said who it is. */
function nobody(): IdentityError {
  return new IdentityError("no server of the cluster can be used");
}
