/**
 * Where every request goes in a cluster of zones, each holding a copy:
 *
 * | op | where it goes |
 * |---|---|
 * | `GET`, `TTL` | own zone; on a miss or a failure, one other |
 * | `LEASEGET` | own zone; on a miss, a `GET` to one other before the caller hears of the lease |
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
 * it. While the key's server in the own zone is down, the first by name where it
 * is up takes its place (`Servers.reads`). Only in the home zone do the
 * neighbours of a server that is down stand in for it.
 *
 * What a read finds in the other zone only is copied into the first, so that an
 * empty server fills up again. And what a server has missed is deleted in every
 * zone once it answers again (`./missed.ts`).
 *
 * What a request does not wait for is still sent before what the caller asks
 * next, so one caller's requests take effect in every zone in the order they
 * were made. The writes after a `LEASESET` cannot be, and are left out if the
 * caller went on to change the key.
 *
 * The Rust client's `src/route.rs` does the same.
 */
import { unref } from "./discovery.js";
import { Changes, type Miss, Missed, type MissedKey, tag } from "./missed.js";
import { hash } from "./ring.js";
import type { Place, Seat, Servers, Zone } from "./servers.js";
import { isZoneUp, MOVES, NotSentError, unreachable } from "./servers.js";
import {
  ClosedError,
  type Compression,
  IdentityError,
  isAnswer,
  isSame,
  MovedError,
  UnconfirmedError,
} from "./transport.js";
import {
  type Bin,
  DecodeError,
  decodeReplies,
  decodeTtlMs,
  EMPTY,
  encodeAddFrame,
  encodeBatchOf,
  encodeDelFrame,
  encodeGetFrame,
  encodeLeaseSetFrame,
  encodeReplies,
  encodeTtlFrame,
  HEADER_LEN,
  leasePrefix,
  loadU32,
  MAX_FRAME,
  MAX_ITEMS,
  Op,
  plainSetFrame,
  Reader,
  type Reply,
  type ServerId,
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

/**
 * The longest a copy that a read made is kept: a delete that another client
 * makes at that moment may miss it. It is asked for again after that, of the zone
 * that has the original.
 */
const COPY_TTL_MS = 60_000;

/** How many bytes of copies are enough for one request. */
const COPIES_SIZE = 1 << 20;
/** What a LEASESET has beside the key and the value, which no other copy has more
 * of. */
const LEASE_SET_SIZE = 2 * U64 + 2 * U32;

/** How long to wait before a server that is up is told again what it missed. */
const REPLAY_GAP_MS = 1_000;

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

/** Whether `op` leaves the value as it is. */
function isTouch(op: number): boolean {
  return op === Op.Expire || op === Op.Persist;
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

/** The answer in `e`, if the server that gave it is `now` the one to ask: it has
 * done the request, and would do it twice. */
function answerOf(e: MovedError, now: ServerId): Reply | null {
  return isSame(e.is, now) ? e.answer : null;
}

/** The `u32` a lease token has for the zone that gave it. */
function zoneHash(name: string): number {
  return hash(utf8.encode(name));
}

/** The name of a key in one zone, for a map. */
function tagIn(zone: string, key: Uint8Array): string {
  return `${zone}\0${tag(key)}`;
}

function isMiss(reply: Reply | undefined): boolean {
  return reply === undefined || reply.status === Status.NotFound;
}

/** Whether a server did what it was asked, or found nothing to do it to. */
function isTaken(reply: Reply | undefined): boolean {
  return reply !== undefined && isAnswer(reply.status);
}

/** Whether a request can store `value`, which was an answer, with its `key`. */
function fits(key: Uint8Array, value: Uint8Array): boolean {
  return LEASE_SET_SIZE + key.length + value.length <= MAX_FRAME;
}

/** The answer to a request that several zones answered: the first that is not a
 * miss, if there is one. */
function pick(
  replies: readonly (Reply | null | undefined)[],
): Reply | undefined {
  const all = replies.flatMap((reply) => reply ?? []);
  return all.find((reply) => !isMiss(reply)) ?? all[0];
}

/** How long an answer to a TTL says is left: an entry without an end has the
 * most. */
function left({ status, body }: Reply): number {
  if (status !== Status.Ok) return 0;
  return decodeTtlMs(body) || Number.POSITIVE_INFINITY;
}

/** Whether an answer to a TTL may be that of a copy, or is that there is
 * nothing. */
function isBrief(reply: Reply): boolean {
  return left(reply) <= COPY_TTL_MS;
}

/**
 * Whether a value is an integer, and so may be a counter. Only the home zone has
 * those, and a copy that was made there would take the counter with it when it
 * expires; so they are copied nowhere.
 */
function isInteger(value: Uint8Array): boolean {
  const [first = 0xc0] = value;
  return first <= 0x7f || (first >= 0xcc && first <= 0xd3) || first >= 0xe0;
}

/** Resolves once `isEnough`, or all of `waits` are done, which never reject. */
function until(
  isEnough: () => boolean,
  waits: readonly Promise<unknown>[],
): Promise<void> {
  return new Promise((resolve) => {
    if (isEnough()) resolve();
    for (const wait of waits) wait.then(() => isEnough() && resolve());
    Promise.all(waits).then(() => resolve());
  });
}

/** A value found in another zone, and until when it is there, by
 * `performance.now()`, or for good. */
interface Found {
  readonly value: Uint8Array;
  readonly until: number;
}

/** The TTL of a copy of what is there `until` then: 1 ms if that is over. */
function copyTtl(until: number): number {
  const left = Math.floor(until - performance.now());
  return Math.max(Math.min(left, COPY_TTL_MS), 1);
}

/** Where a request went, last if it was sent again. */
interface To {
  seat: Seat;
}

/** What came of a request. */
type Landing =
  | { readonly reply: Reply; readonly failure: null }
  | { readonly reply: null; readonly failure: { readonly e: unknown } };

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

const NO_FILLS: readonly Fill[] = [];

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

/** A key that a server of one zone has changed, for the others to forget it. */
interface Changed {
  readonly key: Uint8Array;
  /** The server; `null` if it is not known to have. */
  readonly by: string | null;
}

/** What is written or deleted: an item, or a request on its own. */
type Change = Pick<Item, "key" | "raw">;

/** What a server is being told that it missed. */
interface Telling {
  /** How many keys were taken off the list. */
  readonly taken: number;
  /** Whether the server confirmed it. */
  readonly confirmed: Promise<boolean>;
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
  /** The servers that are down, each with a change they miss. */
  readonly skipped: (readonly [Seat, Item])[] = [];

  constructor(private readonly servers: Servers) {}

  put(zone: Zone, seat: Seat, item: Item, awaited: boolean): void {
    let parcel = this.all.get(seat);
    if (parcel === undefined) {
      parcel = { zone, seat, items: [], awaited: false };
      this.all.set(seat, parcel);
    }
    parcel.items.push(item);
    parcel.awaited ||= awaited;
  }

  /** Add an item whose answer is waited for; the server it goes to. */
  ask(zone: Zone, item: Item): Seat {
    const seat = this.servers.sendsTo(zone, item.key);
    if (seat === null) throw noneLeft(zone);
    this.put(zone, seat, item, true);
    return seat;
  }

  /** Add a change, whether it is waited for or not; if the server is down only
   * when it `must` go there. Where it goes. */
  change(zone: Zone, item: Item, awaited: boolean, must: boolean): Place {
    const { key } = item;
    const place = this.servers.place(zone, key, must);
    for (const s of place.skipped) this.skipped.push([s, item]);
    if (place.seat !== null) this.put(zone, place.seat, item, awaited);
    return place;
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
    const k = tag(key);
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
  private readonly changes = new Changes();
  private readonly missed = new Missed(
    (name) => this.servers.named(name) !== undefined,
  );

  constructor(
    private readonly servers: Servers,
    /** How many zones have to confirm a change, besides the first. */
    private readonly confirm: number | "all" | null,
  ) {
    servers.onUse = (names) => {
      if (this.missed.isEmpty) return;
      for (const name of names) this.replay(name);
    };
    servers.hasMissed = ({ name }, key) =>
      this.missed.get(name, key) !== undefined;
    servers.onAnswer = (seat) => this.tellAll(seat);
    servers.onReturn = (seat) => {
      const told = this.catchUp(seat);
      this.leaveBehind(told);
      return told;
    };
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
    const own = this.servers.own();
    if (own === null) return "";
    const bytes = toBytes(key);
    const [first] = this.servers.reads(own, bytes);
    return this.servers.sendsTo(first, bytes)?.name ?? "";
  }

  nodeIn(name: string, key: Bin): string | null {
    const zone = this.servers.zoneNamed(name);
    return (zone && this.servers.sendsTo(zone, toBytes(key))?.name) ?? null;
  }

  zones(): string[] {
    return this.servers.view.zones.map((z) => z.name);
  }

  live(): string[] {
    const { seats } = this.servers.view;
    return seats.filter((s) => s.member.isUp).map((s) => s.name);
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
    this.servers.wake();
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
    this.servers.wake();
    const { home } = this.servers;
    if (home === null) return Promise.reject(nobody());
    const key = keyOf(op, frame.subarray(HEADER_LEN));
    if (op === Op.LeaseSet) return this.track(this.leaseSet(key, frame, lease));
    // With one zone there is nobody else to ask or to tell. Not worth a step
    // more: every `await` on the way is felt.
    if (this.servers.view.zones.length === 1 && op !== Op.LeaseGet) {
      if (!isToAll(op)) return this.send(home, key, frame);
      const seat = this.servers.owner(home, key);
      if (seat?.member.isUp && this.confirm === null) {
        const since = this.changes.changedAt(seat.name, key, !isTouch(op));
        const to = { seat };
        const sent = this.sendTo(to, key, frame);
        sent.catch((e) => {
          const miss = { isCopy: false, since };
          const change = { key, raw: frame };
          this.leaveBehind(this.failed(e, to.seat, [change], miss));
        });
        return sent;
      }
    }
    switch (kindOf(op)) {
      case "read":
        return this.read(home, op, key, frame);
      case "write":
      case "del":
        this.asked(op, key, frame);
        return this.change(home, op, key, frame);
      case "home": {
        const call = this.track(this.atHome(home, key, frame));
        this.deciding(key, call);
        return call;
      }
    }
  }

  private async ping(): Promise<Reply> {
    await this.servers.ping();
    return { status: Status.Ok, body: EMPTY };
  }

  /** The zones `key` is read from; see {@link Servers.reads}. */
  private reads(home: Zone, key: Uint8Array): readonly [Zone, Zone | null] {
    return this.servers.reads(this.servers.own() ?? home, key);
  }

  private async read(
    home: Zone,
    op: number,
    key: Uint8Array,
    frame: Uint8Array,
  ): Promise<Reply> {
    const [first, second] = this.reads(home, key);
    let from = first;
    let reply: Reply;
    try {
      reply = await this.send(first, key, frame);
      const more = second && this.elsewhere(first, second, op, key, reply);
      const body = more && (await more);
      if (body !== null) return { status: Status.Ok, body };
    } catch (e) {
      if (second === null || !unreachable(e)) throw e;
      try {
        reply = await this.send(second, key, frame);
        from = second;
      } catch {
        // It says nothing more than what the first did.
        throw e;
      }
    }
    const { status, body } = reply;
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

  /** What the `second` zone knows of `key` that the `first` did not when it
   * answered `op` with `reply`, if it is asked at all. A value is copied into the
   * first. */
  private elsewhere(
    first: Zone,
    second: Zone,
    op: number,
    key: Uint8Array,
    reply: Reply,
  ): Promise<Uint8Array | null> | null {
    if (op === Op.Ttl)
      return isBrief(reply) ? this.longer(second, key, reply) : null;
    if (reply.status === Status.NotFound) return this.fetch(first, second, key);
    return reply.status === Status.Lease
      ? this.fill(first, second, key, reply.body)
      : null;
  }

  /** What `zone` answers a TTL if that is longer than what `reply` says. */
  private async longer(
    zone: Zone,
    key: Uint8Array,
    reply: Reply,
  ): Promise<Uint8Array | null> {
    try {
      const other = await this.send(zone, key, encodeTtlFrame(key));
      return left(other) > left(reply) ? other.body : null;
    } catch {
      return null;
    }
  }

  /** The value the `second` zone has, copied into the `first`. */
  private async fetch(
    first: Zone,
    second: Zone,
    key: Uint8Array,
  ): Promise<Uint8Array | null> {
    const since = this.changes.now;
    const found = await this.find(second, key);
    if (found === null) return null;
    this.copy([{ zone: first, key, ...found }], since);
    return found.value;
  }

  /** The same for a caller that has won the lease with the token `lease` in the
   * `first` zone: instead of that it gets the value. */
  private async fill(
    first: Zone,
    second: Zone,
    key: Uint8Array,
    lease: Uint8Array,
  ): Promise<Uint8Array | null> {
    const ttl = this.send(first, key, encodeTtlFrame(key));
    const [found, there] = await Promise.all([
      this.find(second, key),
      ttl.catch(() => null),
    ]);
    // If it is still there, this is the caller that is to refresh it.
    if (found === null || there?.status !== Status.NotFound) return null;
    // A counter would go with the copy, so it is for the caller to store what the
    // home zone has lost.
    if (first.name === this.servers.home?.name && isInteger(found.value))
      return null;
    const seat = this.servers.owner(first, key);
    if (seat === null || !fits(key, found.value)) return found.value;
    const token = new DataView(lease.buffer, lease.byteOffset, lease.length);
    // Not in anyone's way: a write or delete since has ended the lease.
    const raw = encodeLeaseSetFrame(
      key,
      found.value,
      token.getBigUint64(0, true),
      copyTtl(found.until),
    );
    this.follow(seat, [itemOf(key, raw)], raw, null);
    return found.value;
  }

  /** The value `zone` has under `key`. */
  private async find(zone: Zone, key: Uint8Array): Promise<Found | null> {
    try {
      // In this order: what is left when the value is read is no more.
      const both = encodeBatchOf([encodeTtlFrame(key), encodeGetFrame(key)]);
      const asked = performance.now();
      const { body } = await this.send(zone, key, both);
      const [ttl, inBatch] = decodeReplies(body);
      if (ttl === undefined || isMiss(ttl)) return null;
      // One that is as large as an answer can be has no room beside another.
      const get =
        inBatch?.status === Status.TooLarge
          ? await this.send(zone, key, encodeGetFrame(key))
          : inBatch;
      if (get?.status !== Status.Ok) return null;
      return { value: get.body, until: asked + left(ttl) };
    } catch {
      return null;
    }
  }

  /**
   * Store in each zone what a read that missed there at `since` found in another,
   * unless this client has changed the key since, or the zone has it by now. It
   * may outlive a delete that another client makes at the same time, but not for
   * longer than {@link COPY_TTL_MS}, or than the original.
   */
  private copy(
    found: readonly (Found & { zone: Zone; key: Uint8Array })[],
    since: number,
  ): void {
    const by = new Map<Seat, { items: Item[]; size: number }>();
    const go = (seat: Seat, items: Item[]) =>
      this.follow(seat, items, frameOf(items), null);
    for (const { zone, key, value, until } of found) {
      const seat = this.servers.owner(zone, key);
      if (!seat?.member.isUp || isInteger(value)) continue;
      if (!this.changes.isSame(key, since) || !fits(key, value)) continue;
      const raw = encodeAddFrame(key, value, copyTtl(until));
      const item = itemOf(key, raw);
      // There may be no room for another beside it.
      if (raw.length >= COPIES_SIZE) {
        go(seat, [item]);
        continue;
      }
      const copies = by.get(seat) ?? { items: [], size: 0 };
      by.set(seat, copies);
      copies.items.push(item);
      copies.size += raw.length;
      if (copies.size < COPIES_SIZE) continue;
      go(seat, copies.items);
      by.delete(seat);
    }
    for (const [seat, { items }] of by) go(seat, items);
  }

  /** A SET, DEL, EXPIRE or PERSIST: to every zone. */
  private async change(
    home: Zone,
    op: number,
    key: Uint8Array,
    raw: Uint8Array,
  ): Promise<Reply> {
    const { servers, confirm } = this;
    const { zones } = servers.view;
    const since = this.changes.changedAt(null, key, !isTouch(op));
    const miss = { isCopy: false, since };
    const item = itemOf(key, raw);
    const isDel = op === Op.Del;
    // Every one is waited for: the one that fails may not be the last to delete
    // it.
    const needsAll = isDel && confirm === null;
    const [first, second] = this.reads(home, key);
    const waits = new Map<Zone, Promise<unknown>>();
    const replies = new Map<Zone, Reply>();
    const confirmed = new Set<Zone>();
    let failure: { readonly e: unknown } | null = null;
    // The first of them has to have it, or it is not done.
    let isDone = true;
    for (const zone of zones) {
      // To the first even if nobody seems to be there.
      const { seat, isOwn, skipped } = servers.place(zone, key, zone === first);
      for (const s of skipped) this.missedBy(s, [item], miss);
      if (seat === null) {
        if (zone === first) throw noneLeft(zone);
        continue;
      }
      this.changes.goesTo(seat.name, key, since);
      const land = ({ reply, failure: failed }: Landing) => {
        if (reply !== null) {
          replies.set(zone, reply);
          if (isOwn) confirmed.add(zone);
        } else {
          failure ??= failed;
          isDone &&= zone !== first;
        }
      };
      if (zone === first || isDel || confirm !== null) {
        const to = { seat };
        const sent = this.sendTo(to, key, raw);
        this.inTurn(seat, [key], sent);
        waits.set(zone, this.landed(sent, to, [item], miss).then(land));
      } else {
        waits.set(zone, this.follow(seat, [item], raw, miss).then(land));
      }
    }
    const all = [...waits.values()];
    if (needsAll) await Promise.all(all);
    else await waits.get(first);
    if (failure !== null && (!isDone || needsAll))
      throw (failure as { readonly e: unknown }).e;
    // The own zone does not have what a read would find in the other: a counter,
    // say, which only the home zone keeps.
    if (second !== null && isMiss(replies.get(first))) await waits.get(second);
    if (confirm !== null) {
      const isEnough = () => confirm !== "all" && confirmed.size >= confirm;
      await until(isEnough, all);
      this.confirmed(zones, (zone) => confirmed.has(zone));
    }
    const asked = isDel ? [first, ...zones] : [first, second];
    return pick(asked.map((zone) => zone && replies.get(zone))) as Reply;
  }

  /** Throws unless as many zones have confirmed a change as are to. */
  private confirmed(
    zones: readonly Zone[],
    has: (zone: Zone) => boolean,
  ): void {
    const { confirm } = this;
    if (confirm === null) return;
    const missing = zones.filter((zone) => !has(zone)).map((z) => z.name);
    const isEnough =
      confirm !== "all" && zones.length - missing.length >= confirm;
    missing.push(...this.servers.unknown());
    if (isEnough || (confirm === "all" && missing.length === 0)) return;
    throw new UnconfirmedError(missing);
  }

  private async atHome(
    home: Zone,
    key: Uint8Array,
    frame: Uint8Array,
  ): Promise<Reply> {
    const seat = this.servers.sendsTo(home, key);
    if (seat === null) throw noneLeft(home);
    const wasUp = isZoneUp(home);
    const tellOthers = (by: string | null) => {
      this.changed(key);
      this.delElsewhere(home.name, [{ key, by }], true);
    };
    const to = { seat };
    try {
      const reply = await this.sendTo(to, key, frame);
      if (reply.status === Status.Ok) tellOthers(to.seat.name);
      return reply;
    } catch (e) {
      // It may have been applied.
      if (isLost(e, seat, wasUp)) tellOthers(null);
      throw e;
    }
  }

  /** Delete `keys` in every zone but the one called `except`, where each was
   * changed `by` a server, if by any. If it is their copies that are to go, the
   * home zone keeps what it has. */
  private delElsewhere(
    except: string,
    keys: readonly Changed[],
    isCopy: boolean,
  ): Promise<unknown>[] {
    const home = this.servers.home?.name;
    // What the other servers of that zone missed they still have to be told.
    const numbers = keys.map(({ key, by }) =>
      this.changes.changedAt(by, key, true),
    );
    const since = this.changes.now;
    const done: Promise<unknown>[] = [];
    for (const zone of this.servers.view.zones) {
      if (zone.name === except || (isCopy && zone.name === home)) continue;
      const parcels = new Parcels(this.servers);
      for (const [i, { key }] of keys.entries()) {
        const { seat } = parcels.change(zone, delOf(key), false, false);
        if (seat !== null)
          this.changes.goesTo(seat.name, key, numbers[i] as number);
      }
      done.push(...this.leave(parcels, { isCopy, since }));
    }
    return done;
  }

  /** Send parcels of changes that nobody waits for, and remember what of them
   * goes to no server. If it `isThere`, what is to go, the server it is at does
   * not become another while the request waits for its turn. */
  private leave(
    parcels: Parcels,
    miss: Miss,
    isThere = false,
  ): Promise<unknown>[] {
    for (const [seat, item] of parcels.skipped)
      this.missedBy(seat, [item], miss);
    return [...parcels.all.values()].map(({ seat, items }) =>
      this.follow(seat, items, frameOf(items), miss, isThere),
    );
  }

  private async leaseSet(
    key: Uint8Array,
    frame: Uint8Array,
    lease: number,
  ): Promise<Reply> {
    const { servers } = this;
    const { zones } = servers.view;
    const [home] = zones;
    const from =
      zones.find((z) => zoneHash(z.name) === lease) ??
      // A token that was not a client's.
      (lease === 0 && home ? this.reads(home, key)[0] : undefined);
    // The zone is gone, and its leases with it; or so is the server, and nobody
    // is to wait for that.
    if (from === undefined) return { status: Status.NotFound, body: EMPTY };
    const seat = servers.sendsTo(from, key);
    if (seat === null) throw noneLeft(from);
    if (from !== home && !seat.member.isUp)
      return { status: Status.NotFound, body: EMPTY };
    const fill: Fill = {
      atHome: from === home,
      since: null,
      undecided: [],
    };
    const name = tag(key);
    const fills = this.filling.get(name) ?? [];
    this.filling.set(name, fills);
    fills.push(fill);
    let isTaken = false;
    let isLast = false;
    let reply: Reply;
    const at = { seat };
    // It may be refused, and then it replaces nothing.
    const since = this.changes.changed(key, false);
    try {
      const sent = this.sendTo(at, key, frame);
      // An EXPIRE that overtook it there would find nothing to expire.
      this.inTurn(seat, [key], sent);
      // It may have been stored there, and only there.
      const change = { key, raw: frame };
      const missed = { isCopy: false, since };
      this.landed(sent, at, [change], missed);
      reply = await sent;
      isTaken = reply.status === Status.Ok;
      // Its own server may be back by now.
      if (isTaken && at.seat.name === seat.name)
        this.leaveBehind(Promise.all(this.passedBy(seat, change, missed)));
      while (isTaken && fill.since !== "overtaken" && fill.undecided.length > 0)
        // biome-ignore lint/performance/noAwaitInLoops: more may come meanwhile
        await Promise.all(fill.undecided.splice(0));
    } finally {
      const i = fills.indexOf(fill);
      isLast = i >= 0 && fill.since !== "overtaken";
      // One that was taken goes before all that were made earlier.
      if (i >= 0) fills.splice(isTaken ? 0 : i, isTaken ? i + 1 : 1);
      if (fills.length === 0 && this.filling.get(name) === fills)
        this.filling.delete(name);
    }
    // What came after it has the zones' answers to itself.
    if (!isTaken || !isLast) return reply;
    const plain = plainSetFrame(frame);
    const item = itemOf(key, plain);
    const number = this.changes.changedAt(at.seat.name, key, true);
    const miss = { isCopy: false, since: number };
    const confirmed = new Set<string>();
    if (servers.owner(from, key)?.member.isUp) confirmed.add(from.name);
    const waits: Promise<unknown>[] = [];
    for (const zone of servers.view.zones) {
      const { seat: to, isOwn, skipped } = servers.place(zone, key, false);
      if (zone.name === from.name) continue;
      for (const s of skipped) this.missedBy(s, [item], miss);
      if (to === null) continue;
      this.changes.goesTo(to.name, key, number);
      const landing = this.follow(to, [item], plain, miss);
      waits.push(
        landing.then(({ reply: stored }) => {
          if (stored !== null && isOwn) confirmed.add(zone.name);
        }),
      );
      if (fill.since instanceof Uint8Array) {
        this.follow(to, [itemOf(key, fill.since)], fill.since, miss);
      }
    }
    if (this.confirm !== null) {
      await Promise.all(waits);
      this.confirmed(servers.view.zones, (z) => confirmed.has(z.name));
    }
    return reply;
  }

  /** The lease sets of `key` under way. */
  private fills(key: Uint8Array): readonly Fill[] {
    // Mostly there are none, and no name has to be made.
    if (this.filling.size === 0) return NO_FILLS;
    return this.filling.get(tag(key)) ?? NO_FILLS;
  }

  /** `op`, which every zone is told, is being sent for `key`; see
   * {@link filling}. */
  private asked(op: number, key: Uint8Array, frame: Uint8Array): void {
    for (const fill of this.fills(key)) {
      if (fill.since === "overtaken") continue;
      fill.since = isTouch(op) ? frame : "overtaken";
    }
  }

  /** `call` was sent to the home zone, which may change `key` or not:
   * {@link changed} is told before it is done. */
  private deciding(key: Uint8Array, call: Promise<unknown>): void {
    // In the zone of the lease it comes after the LEASESET, and is answered
    // after it.
    for (const fill of this.fills(key))
      if (!fill.atHome) fill.undecided.push(settled(call));
  }

  /** `key` was changed in the home zone. */
  private changed(key: Uint8Array): void {
    for (const fill of this.fills(key)) fill.since = "overtaken";
  }

  /** `seat` did not confirm `changes`. If it is up it is told at once: done when
   * that was tried. */
  private missedBy(
    seat: Seat,
    changes: readonly Change[],
    miss: Miss,
  ): Promise<unknown> | null {
    const now = performance.now();
    for (const { key, raw } of changes) {
      // What came after it either got there or is on the list itself.
      if (this.changes.isReplaced(key, miss.since, seat.name)) continue;
      const ttl = ttlOf(raw);
      const until = ttl > 0 ? now + ttl : Number.POSITIVE_INFINITY;
      this.missed.add(seat.name, key, miss, until);
    }
    return this.replay(seat.name);
  }

  /** The same for one that failed with `e`. If it was not sent, the server at the
   * address may be another by now, and then the one that has the key now missed
   * it as well. */
  private async failed(
    e: unknown,
    seat: Seat,
    changes: readonly Change[],
    miss: Miss,
  ): Promise<void> {
    if (this.servers.dead) return;
    if (!unreachable(e)) return this.refused(seat, changes, miss);
    const tried = [this.missedBy(seat, changes, miss)];
    const zone = this.servers.zoneNamed(seat.zone);
    if (zone && (e instanceof MovedError || e instanceof NotSentError))
      for (const change of changes) {
        const now = this.servers.sendsTo(zone, change.key);
        if (now !== null && now.name !== seat.name)
          tried.push(this.missedBy(now, [change], miss));
      }
    await Promise.all(tried);
  }

  /** `seat` answered `changes` but did not take them, as a value is too large for
   * it, say. Another zone may have, and then what it still has is old. */
  private async refused(
    seat: Seat,
    changes: readonly Change[],
    miss: Miss,
  ): Promise<void> {
    const zone = this.servers.zoneNamed(seat.zone);
    if (zone === undefined || this.servers.view.zones.length === 1) return;
    const parcels = new Parcels(this.servers);
    for (const { key, raw } of changes) {
      const op = raw[0] as Op;
      if (kindOf(op) !== "write" || isTouch(op)) continue;
      if (this.changes.isReplaced(key, miss.since, seat.name)) continue;
      parcels.put(zone, seat, delOf(key), false);
    }
    await Promise.all(this.leave(parcels, miss, true));
  }

  /** The same for those that `change` would have gone to before `seat`, which has
   * it by now: they were down or not there when it was its turn. */
  private passedBy(
    seat: Seat,
    change: Change,
    miss: Miss,
  ): (Promise<unknown> | null)[] {
    const { key } = change;
    const zone = this.servers.zoneNamed(seat.zone);
    const passed = this.servers.passed(seat, key);
    // With something newer for one of them, `seat` has what is old by now.
    const isOld = passed.some((s) =>
      this.changes.isReplaced(key, miss.since, s.name),
    );
    const parcels = new Parcels(this.servers);
    if (isOld && zone) parcels.put(zone, seat, delOf(key), false);
    return [
      ...this.leave(parcels, miss, true),
      ...passed.map((s) => this.missedBy(s, [change], miss)),
    ];
  }

  /** What comes of `changes` that were `sent`. What their server did not confirm,
   * or what went to another in its place, is remembered; {@link flush} waits until
   * it was told that. */
  private landed(
    sent: Promise<Reply>,
    to: To,
    changes: readonly Change[],
    miss: Miss,
  ): Promise<Landing> {
    let tried: Promise<unknown> | null = null;
    const { name } = to.seat;
    const landing = sent.then(
      (reply): Landing => {
        if (to.seat.name !== name) {
          const tries = changes.map((c) => this.passedBy(to.seat, c, miss));
          tried = Promise.all(tries.flat());
        }
        // Of several in one request each has an answer of its own, which is empty
        // unless it says why the item was refused.
        if (reply.body.length > U32 + HEADER_LEN * changes.length) {
          const all = decodeReplies(reply.body);
          const no = changes.filter((_, i) => !isTaken(all[i]));
          tried = this.refused(to.seat, no, miss);
        }
        return { reply, failure: null };
      },
      (e): Landing => {
        tried = this.failed(e, to.seat, changes, miss);
        return { reply: null, failure: { e } };
      },
    );
    this.leaveBehind(landing.then(() => tried));
    return landing;
  }

  /** Have {@link flush} wait for `done`, which does not reject. */
  private leaveBehind(done: Promise<unknown>): void {
    this.behind.add(done);
    done.then(() => this.behind.delete(done));
  }

  /**
   * Tell the server called `name` what it has missed, if there is anything and it
   * is up, wherever that is by now, until it is down again or has been told all. It
   * has to answer a ping first: until it does, the other zones are to keep what they
   * have. Resolves once that was tried, and what comes of it is done.
   */
  private replay(name: string): Promise<void> | null {
    if (!this.servers.named(name)?.member.isUp) return null;
    const of = this.missed.of(name);
    if (of === undefined || of.keys.size === 0) return null;
    const tried = new Promise<void>((resolve) => of.waiting.push(resolve));
    this.leaveBehind(tried);
    if (!of.isTold) {
      of.isTold = true;
      this.replaying(name, of);
    }
    return tried;
  }

  private async replaying(
    name: string,
    of: NonNullable<ReturnType<Missed["of"]>>,
  ): Promise<void> {
    let answers = false;
    let waiting: (() => void)[] = [];
    let after: Promise<unknown>[] = [];
    const tried = () => {
      const over = waiting;
      waiting = [];
      Promise.all(after).then(() => {
        for (const resolve of over) resolve();
      });
      after = [];
    };
    while (of.keys.size > 0) {
      waiting.push(...of.waiting.splice(0));
      const seat = this.servers.named(name);
      if (seat === undefined || !seat.member.isUp || this.servers.dead) break;
      // biome-ignore lint/performance/noAwaitInLoops: no more at once than the server takes
      answers ||= await this.servers.isBack(seat);
      if (answers)
        answers = (await this.tell(seat, true, after)?.confirmed) ?? true;
      if (answers) continue;
      tried();
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, REPLAY_GAP_MS);
        unref(timer);
      });
    }
    of.isTold = false;
    this.missed.tidy(name);
    waiting.push(...of.waiting.splice(0));
    tried();
  }

  /**
   * Tell `seat`, which has answered a ping but is not used yet, what it has missed
   * so far; whether that worked. What it misses meanwhile {@link tellAll} tells it
   * last: with a client that writes all the time there is always more.
   */
  private async catchUp(seat: Seat): Promise<boolean> {
    let left = this.missed.of(seat.name)?.keys.size ?? 0;
    while (left > 0) {
      const telling = this.tell(seat, false, []);
      if (telling === null) break;
      left -= telling.taken;
      // biome-ignore lint/performance/noAwaitInLoops: no more at once than the server takes
      if (await telling.confirmed) continue;
      // Used all the same, if it has answered something else meanwhile.
      this.replay(seat.name);
      return false;
    }
    return true;
  }

  /** `seat` has answered and is about to be used: tell it all that it has missed
   * by now, without waiting for it but ahead of what it is asked then. What it does
   * not confirm it is told again. */
  private tellAll(seat: Seat): void {
    const { name } = seat;
    const all: Promise<boolean>[] = [];
    let left = this.missed.of(name)?.keys.size ?? 0;
    while (left > 0) {
      const telling = this.tell(seat, true, []);
      if (telling === null) break;
      left -= telling.taken;
      all.push(telling.confirmed);
    }
    this.leaveBehind(
      Promise.all(all).then((told) => {
        // Not before: until then it may have to be told again.
        this.missed.tidy(name);
        return told.every(Boolean) ? null : this.replay(name);
      }),
    );
  }

  /**
   * Send `seat` the `frame` with `items`, or whichever has them by now if another
   * is there. If it is down, nobody else can do it. It may be back, and would go by
   * old values: what it missed of `items` it is told first.
   */
  private ask<T>(
    seat: Seat,
    items: () => readonly Pick<Item, "op" | "key">[],
    frame: Uint8Array,
    anew: (e: MovedError) => Promise<T>,
  ): Promise<Reply | T> {
    return seat.member.isUp || this.missed.isEmpty
      ? this.servers.call(seat, frame, anew)
      : this.askLate(seat, items(), frame, anew);
  }

  private async askLate<T>(
    seat: Seat,
    items: readonly Pick<Item, "op" | "key">[],
    frame: Uint8Array,
    anew: (e: MovedError) => Promise<T>,
  ): Promise<Reply | T> {
    const { servers, missed } = this;
    const { name, member } = seat;
    const old: MissedKey[] = [];
    const replaced: MissedKey[] = [];
    for (const { op, key } of items) {
      const known = missed.get(name, key);
      if (known === undefined) continue;
      old.push(known);
      // What this puts in its place is not to be deleted after it.
      if (kindOf(op) === "read" || isTouch(op)) continue;
      replaced.push(known);
      missed.drop(name, key);
    }
    if (old.length === 0) return servers.call(seat, frame, anew);
    // It is not told of these any more, but whoever stood in for it is: of what
    // was there before this request.
    if (seat.zone === servers.home?.name)
      for (const known of replaced)
        this.stoodIn(seat, [known], known.miss.since);
    let isTold = false;
    const dels = encodeBatchOf(old.map(({ key }) => encodeDelFrame(key)));
    const told = servers.callUnused(seat, dels).then(
      () => {
        isTold = true;
      },
      (e) => {
        // Then the request does not get there either.
        if (!(e instanceof MovedError)) throw e;
      },
    );
    const tried = settled(told);
    // It may still have what it had.
    const putBack = () => {
      if (isTold) return;
      missed.putBack(name, replaced);
      this.replay(name);
    };
    try {
      if (!member.ordered) await told;
      const reply = await servers.call(seat, frame, (e) => {
        putBack();
        return anew(e);
      });
      const isHome = kindOf(frame[0] as Op) === "home";
      // It has left all as it was.
      if (isHome && (reply as Reply).status !== Status.Ok) {
        await tried;
        putBack();
      }
      return reply;
    } catch (e) {
      await tried;
      putBack();
      throw e;
    }
  }

  /**
   * Delete some of the keys `seat` has missed changes of; `null` if there are
   * none. It may still have the old value, and another zone may have copied that,
   * so they are deleted in every zone, all at once; the next read fills them
   * again. Except where the value that was set has run out by now: the other zones
   * have nothing to delete then. `after` gets what is done in those.
   */
  private tell(
    seat: Seat,
    isUsed: boolean,
    after: Promise<unknown>[],
  ): Telling | null {
    const { servers, changes, missed } = this;
    let keys = missed.take(seat.name);
    const taken = keys.length;
    if (taken === 0) return null;
    if (seat.zone === servers.home?.name) {
      // By now its changes are not copies.
      keys = keys.filter(({ miss }) => !miss.isCopy);
      after.push(...this.stoodIn(seat, keys, changes.now));
    }
    keys = keys.filter(
      ({ key, miss }) => !changes.isReplaced(key, miss.since, seat.name),
    );
    const [one] = keys;
    if (one === undefined) return { taken, confirmed: Promise.resolve(true) };
    const names = keys.map(({ key }) => key);
    const frame = encodeBatchOf(names.map(encodeDelFrame));
    const send = () =>
      isUsed
        ? servers.call<never>(seat, frame, async (e) => {
            await servers.moved(seat, one.key);
            throw e;
          })
        : servers.callUnused(seat, frame);
    const before = this.before(seat, names);
    const sent = before === null ? send() : before.then(send);
    this.inTurn(seat, names, sent);
    const now = performance.now();
    for (const isCopy of [false, true]) {
      const there = keys.filter(
        ({ miss, until }) => miss.isCopy === isCopy && until > now,
      );
      const gone = there.map(({ key }) => ({ key, by: seat.name }));
      after.push(...this.delElsewhere(seat.zone, gone, isCopy));
    }
    // Should this not get there, it is to be done again.
    const since = changes.now;
    const again = keys.map((k) => ({ ...k, miss: { ...k.miss, since } }));
    const confirmed = sent.then(
      () => true,
      () => {
        missed.putBack(seat.name, again);
        return false;
      },
    );
    return { taken, confirmed };
  }

  /** Delete what another server of the home zone had of `keys` while it stood in
   * for `seat`, up to the change `since`. */
  private stoodIn(
    seat: Seat,
    keys: readonly MissedKey[],
    since: number,
  ): Promise<unknown>[] {
    const { servers, changes, missed } = this;
    const zone = this.servers.zoneNamed(seat.zone);
    if (zone === undefined) return [];
    const parcels = new Parcels(servers);
    for (const { key, miss } of keys) {
      // One that missed it as well did not have it, and is told that itself.
      const { seat: other, skipped } = servers.standIn(
        seat.name,
        key,
        (s) => missed.get(s.name, key) === undefined,
      );
      for (const s of skipped) parcels.skipped.push([s, delOf(key)]);
      if (other === null) continue;
      // But if that is the key's own, what it was given since is to stay.
      const isKept =
        other === servers.owner(zone, key) &&
        changes.isReplaced(key, miss.since, other.name);
      if (!isKept) parcels.put(zone, other, delOf(key), false);
    }
    return this.leave(parcels, { isCopy: false, since }, true);
  }

  /** Have a request answered by the server of `zone` that has `key`, up or
   * not. */
  private send(zone: Zone, key: Uint8Array, frame: Uint8Array): Promise<Reply> {
    const seat = this.servers.sendsTo(zone, key);
    return seat === null
      ? Promise.reject(noneLeft(zone))
      : this.sendTo({ seat }, key, frame);
  }

  /** The same by the server at `to`, or whichever of its zone has `key` once it
   * is the request's turn. */
  private sendTo(to: To, key: Uint8Array, frame: Uint8Array): Promise<Reply> {
    const before = this.before(to.seat, [key]);
    if (before === null) return this.call(to, key, frame, MOVES);
    const since = performance.now();
    return before.then(() => {
      // It may be down by now, and another in its place.
      const there = this.servers.zoneNamed(to.seat.zone);
      to.seat = (there && this.servers.sendsTo(there, key)) ?? to.seat;
      const failure = this.servers.givenUp(to.seat, since);
      if (failure !== null) throw failure;
      return this.call(to, key, frame, MOVES);
    });
  }

  /** If another server is at the address, the request goes on to whichever has
   * `key` by now, `moves` times at most. */
  private call(
    to: To,
    key: Uint8Array,
    frame: Uint8Array,
    moves: number,
  ): Promise<Reply> {
    const { seat } = to;
    const items = () => [{ op: frame[0] as Op, key }];
    return this.ask(seat, items, frame, (e) => {
      if (moves === 0) throw e;
      const done = this.servers.moved(seat, key).then((next) => {
        if (next === null) throw e;
        to.seat = next;
        return answerOf(e, next) ?? this.call(to, key, frame, moves - 1);
      });
      this.hold(seat, [key], done);
      return done;
    });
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
    const tags = keys.map((k) => tagIn(seat.zone, k));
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
    const turns = keys.flatMap((k) => this.last.get(tagIn(seat.zone, k)) ?? []);
    const [first] = turns;
    if (first === undefined) return null;
    const all = Promise.all(turns.map((turn) => turn.done));
    // The other keys of a batch wait with the one that has to, and what comes
    // next for them is not to go ahead of it.
    if (turns.some((turn) => !turn.isOver)) this.hold(seat, keys, all);
    // No turn of its own: a key that is asked for all the time would never get
    // out of this.
    else
      for (const t of keys.map((k) => tagIn(seat.zone, k)))
        if (!this.last.has(t)) {
          this.last.set(t, first);
          first.tags.push(t);
        }
    return all;
  }

  /**
   * Send what nobody waits for, unless too much is under way there already; what
   * came of it. If it changes something, what comes of that is remembered as
   * `miss` says. For `isThere`, see {@link leave}.
   */
  private follow(
    seat: Seat,
    items: readonly Item[],
    frame: Uint8Array,
    miss: Miss | null,
    isThere = false,
  ): Promise<Landing> {
    const { member } = seat;
    const keys = keysOf(items);
    const size = frame.length + REQUEST_SIZE;
    // One that is larger than the limit goes when nothing else is there.
    if (member.behind > 0 && member.behind + size > BEHIND_MAX) {
      console.warn(
        `oxicache: a write to ${seat.name} in zone ${seat.zone} was left out: too many are under way`,
      );
      if (miss !== null) this.missedBy(seat, items, miss);
      const e = new NotSentError(seat);
      return Promise.resolve({ reply: null, failure: { e } });
    }
    member.behind += size;
    const to = { seat };
    // The only one there is goes where its server went by itself, unless that
    // has to be looked at first.
    const isOnly = items.length === 1 && !miss?.isCopy && !isThere;
    const only = isOnly ? keys[0] : undefined;
    const sent =
      only === undefined
        ? this.followAll(seat, items, frame, miss)
        : this.sendTo(to, only, frame);
    this.inTurn(seat, keys, sent);
    // What is not a change is not missed.
    const landing =
      miss !== null
        ? this.landed(sent, to, items, miss)
        : sent.then(
            (reply): Landing => ({ reply, failure: null }),
            (e): Landing => ({ reply: null, failure: { e } }),
          );
    if (miss === null) this.leaveBehind(landing);
    landing.then(() => {
      member.behind -= size;
    });
    return landing;
  }

  private async followAll(
    seat: Seat,
    items: readonly Item[],
    frame: Uint8Array,
    miss: Miss | null,
  ): Promise<Reply> {
    // Nobody hears of these.
    const replies = new Replies();
    const before = this.before(seat, keysOf(items));
    if (before !== null) {
      const since = performance.now();
      await before;
      // As in `landParcel`.
      const failure = this.servers.givenUp(seat, since);
      if (failure !== null) throw failure;
      if (seat.member.ordered) {
        const there = await this.split(seat, items, replies, MOVES, miss);
        if (!there) throw new NotSentError(seat);
        return { status: Status.Ok, body: EMPTY };
      }
    }
    const reply = await this.servers.call(seat, frame, (e) =>
      this.anew(e, seat, items, replies, MOVES, miss),
    );
    return reply ?? { status: Status.Ok, body: EMPTY };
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
    this.servers.wake();
    const { zones } = this.servers.view;
    const [only] = zones;
    if (only === undefined) throw nobody();
    const seat = only.seats[0];
    if (
      zones.length === 1 &&
      only.seats.length === 1 &&
      seat !== undefined &&
      this.confirm === null &&
      this.last.size === 0
    ) {
      // The only server there is gets it whole, with no key looked at, unless it
      // missed something or something else is to go first.
      const changes = () => itemsOf(body).filter(({ op }) => isToAll(op));
      if (!this.missed.isEmpty)
        for (const { op, key } of changes())
          this.changes.changedAt(seat.name, key, !isTouch(op));
      const since = this.changes.now;
      let wasMoved = false;
      try {
        const all = () => itemsOf(body);
        return await this.ask(seat, all, frame, (e) => {
          const items = all();
          const sent = this.servers.moved(seat, EMPTY).then((next) => {
            if (next === null) throw e;
            wasMoved = true;
            const { zones } = this.servers.view;
            const isOnly = zones.length === 1 && zones[0]?.seats.length === 1;
            const answer = isOnly ? answerOf(e, next) : null;
            return answer ?? this.stages(items, MOVES - 1);
          });
          this.hold(seat, keysOf(items), sent);
          return sent;
        });
      } catch (e) {
        if (!wasMoved) {
          this.failed(e, seat, changes(), { isCopy: false, since });
        }
        throw e;
      }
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
    const { servers, confirm } = this;
    const { zones } = servers.view;
    const [home] = zones;
    if (home === undefined) throw nobody();
    const own = servers.own() ?? home;
    const parcels = new Parcels(servers);
    /** The zones each item is read from. */
    const reads: (readonly [Zone, Zone | null])[] = [];
    /** The zones that are to answer each delete. */
    const asked = new Map<number, Zone[]>();
    /** The server that decides each item that is decided at home. */
    const decides = new Map<number, string>();
    /** The items that a server got at home which stands in for the key's own. */
    const stoodIn = new Set<number>();
    for (const item of items) {
      const { op, key, at } = item;
      const kind = kindOf(op);
      if (kind === "home") {
        decides.set(at, parcels.ask(home, item).name);
        reads.push([home, null]);
        continue;
      }
      const [first, second] = servers.reads(own, key);
      reads.push([first, second]);
      if (kind === "read") {
        parcels.ask(first, item);
        continue;
      }
      // An item is what a request is.
      this.asked(op, key, item.raw);
      const number = this.changes.changedAt(null, key, !isTouch(op));
      const told: Zone[] = [];
      asked.set(at, told);
      for (const zone of zones) {
        const must = zone === first;
        const isAwaited =
          must ||
          kind === "del" ||
          confirm !== null ||
          // These may need what the other says.
          (isTouch(op) && zone === second);
        const { seat, isOwn } = parcels.change(zone, item, isAwaited, must);
        if (must && seat === null) throw noneLeft(zone);
        if (seat === null) continue;
        told.push(zone);
        this.changes.goesTo(seat.name, key, number);
        if (!isOwn) stoodIn.add(at);
      }
    }
    const replies = new Replies();
    const miss = { isCopy: false, since: this.changes.now };
    await this.deliver(parcels, replies, moves, miss);

    // Reads that found nothing in the first zone ask the second; and to copy
    // what they find, they ask how long it has left, at a place of its own.
    const n = items.length;
    const { now } = this.changes;
    const again = new Parcels(servers);
    for (const item of items) {
      const { op, key, at } = item;
      // biome-ignore lint/style/noNonNullAssertion: one per item
      const [first, second] = reads[at]!;
      if (kindOf(op) !== "read" || second === null) continue;
      const reply = replies.at(first, at);
      if (op === Op.Ttl) {
        if (reply === undefined || isBrief(reply)) again.ask(second, item);
      } else if (isMiss(reply)) {
        if (reply !== undefined && n <= MAX_ITEMS / 2) {
          const raw = encodeTtlFrame(key);
          again.ask(second, { at: n + at, op: Op.Ttl, key, raw });
        }
        again.ask(second, item);
      }
    }
    const more = new Replies();
    const since = performance.now();
    await this.deliver(again, more, moves, null);

    // What changed at home, or may have, is gone from the other zones.
    const stale: Changed[] = [];
    const found: (Found & { zone: Zone; key: Uint8Array })[] = [];
    let unconfirmed: { e: unknown } | null = null;
    const answer = ({ op, key, at }: Item): Reply | undefined => {
      // biome-ignore lint/style/noNonNullAssertion: one per item
      const [first, second] = reads[at]!;
      const kind = kindOf(op);
      const reply = replies.at(first, at);
      if (kind === "read") {
        const other = second === null ? undefined : more.at(second, at);
        if (op === Op.Ttl)
          return reply && other && left(reply) >= left(other)
            ? reply
            : (other ?? reply);
        const ttl = second === null ? undefined : more.at(second, n + at);
        if (other?.status === Status.Ok && ttl?.status === Status.Ok)
          found.push({
            zone: first,
            key,
            value: other.body,
            until: since + left(ttl),
          });
        return pick([reply, other]);
      }
      if (kind === "home") {
        const isChanged = reply
          ? reply.status === Status.Ok
          : replies.lost.has(at);
        const by = (reply && decides.get(at)) ?? null;
        if (isChanged) stale.push({ key, by });
        return reply;
      }
      // If the first refused it that is what the caller hears.
      if (confirm !== null && (reply === undefined || isTaken(reply))) {
        const isOwn = (zone: Zone) => zone !== home || !stoodIn.has(at);
        const has = (zone: Zone) => isTaken(replies.at(zone, at));
        try {
          this.confirmed(zones, (zone) => has(zone) && isOwn(zone));
        } catch (e) {
          unconfirmed ??= { e };
        }
      }
      if (kind === "write")
        // The first zone has to have it, whatever the others say.
        return reply && pick([reply, second && replies.at(second, at)]);
      const told = asked.get(at)?.map((zone) => replies.at(zone, at)) ?? [];
      return reply && (confirm !== null || !told.includes(undefined))
        ? pick([reply, ...told])
        : undefined;
    };
    const out = items.map(answer);
    if (stale.length > 0 && zones.length > 1) {
      for (const { key } of stale) this.changed(key);
      this.delElsewhere(home.name, stale, true);
    }
    this.copy(found, now);
    const whole = out.filter((reply) => reply !== undefined);
    const failure = replies.failure ?? more.failure;
    if (whole.length < out.length)
      throw failure === null ? new ClosedError() : failure.e;
    if (unconfirmed !== null) throw (unconfirmed as { e: unknown }).e;
    return whole;
  }

  /** Send every parcel, and wait for those that are waited for. */
  private async deliver(
    parcels: Parcels,
    replies: Replies,
    moves: number,
    miss: Miss | null,
  ): Promise<void> {
    if (miss !== null)
      for (const [seat, item] of parcels.skipped)
        this.missedBy(seat, [item], miss);
    const waits: Promise<void>[] = [];
    for (const parcel of parcels.all.values()) {
      const { seat, items } = parcel;
      if (parcel.awaited) {
        const landed = this.landParcel(parcel, replies, moves, miss);
        waits.push(landed);
        // With one zone there is no order to keep, but for what this client does
        // itself about a server that missed something.
        if (this.servers.view.zones.length > 1 || !this.missed.isEmpty) {
          const writes = items.filter(({ op }) => isToAll(op));
          this.inTurn(seat, keysOf(writes), landed);
        }
      } else {
        this.follow(seat, items, frameOf(items), miss);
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
    miss: Miss | null,
  ): Promise<void> {
    const since = performance.now();
    const wasUp = isZoneUp(zone);
    try {
      // One that is sent anew has had its turn.
      const before = moves < MOVES ? null : this.before(seat, keysOf(items));
      if (before !== null) {
        await before;
        const failure = this.servers.givenUp(seat, since);
        if (failure !== null) throw failure;
        // It waited for one that was sent again: its server may be another too.
        if (seat.member.ordered) {
          const there = await this.split(seat, items, replies, moves, miss);
          if (!there) throw noneLeft(zone);
          return;
        }
      }
      const frame = encodeBatchOf(items.map((i) => i.raw));
      const all = () => items;
      const reply = await this.ask<null>(seat, all, frame, (e) => {
        if (moves === 0) throw e;
        return this.anew(e, seat, items, replies, moves, miss);
      });
      if (reply === null) return;
      const got = decodeReplies(reply.body);
      if (got.length !== items.length) {
        throw new DecodeError(
          `server answered ${got.length} replies for ${items.length} ops`,
        );
      }
      const no: Item[] = [];
      for (const [i, item] of items.entries()) {
        // biome-ignore lint/style/noNonNullAssertion: as many replies as items
        const answer = got[i]!;
        replies.set(zone, item.at, answer);
        if (!isAnswer(answer.status)) no.push(item);
      }
      if (miss !== null && no.length > 0)
        this.leaveBehind(this.refused(seat, no, miss));
    } catch (e) {
      if (!(e instanceof MovedError) && isLost(e, seat, wasUp))
        for (const { at } of items) replies.lost.add(at);
      const changes = items.filter(({ op }) => isToAll(op));
      if (miss !== null && changes.length > 0)
        this.failed(e, seat, changes, miss);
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
    miss: Miss | null,
  ): Promise<null> {
    const keys = keysOf(items);
    // biome-ignore lint/style/noNonNullAssertion: a parcel has an item at least
    const sent = this.servers.moved(seat, keys[0]!).then((next) => {
      if (next === null) throw e;
      const there = this.split(seat, items, replies, moves, miss, e);
      return there.then((there) => {
        if (!there) throw e;
        return null;
      });
    });
    this.hold(seat, keys, sent);
    return sent;
  }

  /** Send `items`, which were for the server `meant`, to those that its zone has
   * for them by now, ahead of what waits for them; `false` if it has none. What
   * one of those has answered in `e` is not sent. */
  private async split(
    meant: Seat,
    items: readonly Item[],
    replies: Replies,
    moves: number,
    miss: Miss | null,
    e: MovedError | null = null,
  ): Promise<boolean> {
    const { zone, name } = meant;
    // What is the home zone by now has no copies.
    if (miss?.isCopy && zone === this.servers.home?.name) return false;
    const there = this.servers.zoneNamed(zone);
    if (there === undefined || there.seats.length === 0) return false;
    const parcels = new Parcels(this.servers);
    const got = e?.answer ? decodeReplies(e.answer.body) : [];
    for (const [i, item] of items.entries()) {
      const answer = got[i];
      const now = answer && this.servers.sendsTo(there, item.key);
      const isDone = now && e && answerOf(e, now) && isAnswer(answer.status);
      if (isDone) replies.set(there, item.at, answer);
      const seat = isDone ? now : parcels.ask(there, item);
      if (miss !== null && isToAll(item.op) && seat.name !== name)
        this.passedBy(seat, item, miss);
    }
    await Promise.all(
      [...parcels.all.values()].map((p) =>
        this.landParcel(p, replies, moves - 1, miss),
      ),
    );
    return true;
  }
}

/** The TTL in milliseconds of the value that a change sets its key to: 0 for one
 * that has none, and for what sets no value. */
function ttlOf(raw: Uint8Array): number {
  const [op] = raw;
  const isLease = op === Op.LeaseSet;
  if (!isLease && op !== Op.SetEx && op !== Op.SetXf) return 0;
  const view = new DataView(raw.buffer, raw.byteOffset);
  return Number(view.getBigUint64(HEADER_LEN + (isLease ? U64 : 0), true));
}

/** The request `raw` for `key`, as an item. */
function itemOf(key: Uint8Array, raw: Uint8Array): Item {
  return { at: 0, op: raw[0] as Op, key, raw };
}

/** A DEL of `key`, as an item. */
function delOf(key: Uint8Array): Item {
  return itemOf(key, encodeDelFrame(key));
}

function keysOf(items: readonly Item[]): Uint8Array[] {
  return items.map((i) => i.key);
}

/** The request that is `items`. */
function frameOf(items: readonly Item[]): Uint8Array {
  const [only] = items;
  // An item is what a request is.
  return items.length === 1 && only !== undefined
    ? only.raw
    : encodeBatchOf(items.map((i) => i.raw));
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
