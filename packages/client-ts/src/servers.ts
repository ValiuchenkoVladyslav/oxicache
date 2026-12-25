/**
 * Who the servers of a cluster are: a connection to each and what the failure
 * policy knows about it ({@link Member}), and the ring of each zone, made of
 * what the servers say they are called ({@link Servers.settle}). Where a request
 * goes among them is in `./route.ts`.
 *
 * The Rust client's `src/cluster.rs` follows the same rules, so that clients of
 * one cluster agree on where a key lives.
 */
import type { Server } from "./addr.js";
import {
  type Change,
  MAX_TIMEOUT_MS,
  unref,
  type Watcher,
} from "./discovery.js";
import { Ring } from "./ring.js";
import {
  ClosedError,
  type Compression,
  IdentityError,
  isSame,
  isTimeout,
  MovedError,
  StatusError,
  type Transport,
} from "./transport.js";
import {
  DecodeError,
  type Identity,
  type Reply,
  type ServerId,
  Status,
} from "./wire.js";

/**
 * What a cluster does with a server it cannot reach: after `failures`
 * connection failures in a row, or one that was refused, the server is dropped,
 * and no request goes to it any more. It is sent a ping every `retryMs`, and
 * used again once it answers, and what it missed was deleted there. A failure
 * is a lost connection or a failed connect attempt, however many calls it fails,
 * for a transport that counts them (`Transport.setbacks`, as `tcp` does); for
 * one that does not, each failed call is one.
 *
 * Meanwhile its keys are read from another zone, by that zone's own ring. In the
 * home zone, or if there is only one, the other servers of the zone take its
 * keys over, as memcached clients that eject hosts have them do.
 *
 * A server that calls wait on and that says nothing for the transport's
 * `silenceMs` (5 s) has failed too: a machine that lost its power or its
 * network does not hang up. Racing a call against a timer of your own abandons
 * it, but its request is still out and may still be applied, and the server
 * stays in the ring.
 *
 * Pass `failover: null` to never drop a server, and see the error instead.
 */
export interface Failover {
  /** Connection failures in a row before the server is dropped; a refused
   * connection is enough by itself. */
  readonly failures: number;
  /** How long after a dropped server was last tried it is sent a ping, in
   * milliseconds. */
  readonly retryMs: number;
}

/** Two failures in a row, and a ping every 30 s. */
export const DEFAULT_FAILOVER: Failover = { failures: 2, retryMs: 30_000 };

/**
 * A transport that is being opened. One with a `close`, as that of `tcp`, is
 * given up by it if the cluster is closed meanwhile; any other is closed once
 * it is open, and may keep the process alive until then.
 */
export interface Opening extends Promise<Transport> {
  close?(): void;
}

/** Opens the connection to one server of a cluster. */
export type OpenServer = (host: string, port: number) => Transport | Opening;

/** Whether an error says the server is not answering, rather than answering
 * something unwanted. A refused token counts: its transport is dead, until
 * the next call replaces it. */
export function unreachable(e: unknown): boolean {
  return e instanceof StatusError ? e.status === Status.Unauthorized : true;
}

/** Whether nothing listens where the server is said to be. A server that stops
 * takes the file of its Unix socket with it. */
function isRefused(e: unknown): boolean {
  const { code, cause } = (e ?? {}) as { code?: unknown; cause?: unknown };
  return (
    code === "ECONNREFUSED" ||
    code === "ENOENT" ||
    // Bun's `fetch`.
    code === "ConnectionRefused" ||
    // Node's has it one level down.
    (cause as { code?: unknown } | undefined)?.code === "ECONNREFUSED"
  );
}

/** A request waited for another to the same server, which stopped answering
 * meanwhile: every one in line would wait as long again to find out the same. */
export class NotSentError extends Error {
  constructor({ name, zone }: Seat, cause?: unknown) {
    super(
      `not sent to ${name} in zone ${zone}: it stopped answering`,
      cause === undefined ? undefined : { cause },
    );
  }
}

/** Whether a transport has failed for good, by its own word or, for one that
 * does not say, by being closed. */
function isDead(t: Transport): boolean {
  return t.isDead ?? !t.isOpen;
}

/** One server's connection and what the failure policy knows about it. */
export class Member {
  private transport: Transport | null = null;
  private opening: Promise<Transport> | null = null;
  /** Rejects the callers waiting on `opening`. */
  private giveUp: ((e: ClosedError) => void) | null = null;
  /** What `openServer` returned, while it is waited for. */
  private pending: { close?(): void } | null = null;
  // Explicit rather than inferred: `false` on its own narrows the field to
  // the literal type and reads as a condition that can never be true.
  private closed: boolean = false;
  /** Connection failures since the last answer. */
  private failures = 0;
  /** Setbacks the current transport does not count: failed `open`
   * attempts, and those of the dead transports it replaced. */
  private retired = 0;
  /** The setbacks count as of the last failure counted, so that the other
   * calls that failed with it are not counted again. */
  private counted = 0;
  /** Whether the server is used: it was not dropped, or has answered since. */
  isUp: boolean = true;
  /** While it is not used: when it is to be sent a ping, by `performance.now()`,
   * as the wall clock may be set back. */
  askAt = 0;
  /** The last call that it left without an answer in time, and when; `null`
   * once it answered one. */
  silent: { readonly e: unknown; readonly at: number } | null = null;
  /** Requests under way. */
  private active = 0;
  /** Off the ring: closed once nothing is under way. */
  private leaving: (() => void) | null = null;

  /** Who the server said it is, the last time it did. */
  private said: Identity | null = null;
  /** The shortest a ping took, in milliseconds, or any request where there is
   * no connection for one to wait in line on. */
  fastest = Number.POSITIVE_INFINITY;
  /** Bytes of the requests to it that nobody waits for. */
  behind = 0;

  constructor(
    readonly server: Server,
    private readonly openServer: OpenServer,
    private readonly onOpen: (transport: Transport) => void,
  ) {}

  /** Who the server is; `null` if it was not given and it never said. */
  get who(): ServerId | null {
    return this.server.given ?? this.identity;
  }

  /** Who the server last said it is. */
  get identity(): Identity | null {
    return this.transport?.identity ?? this.said;
  }

  /** Whether its transport keeps requests in order. One that is not open yet
   * may not. */
  get ordered(): boolean {
    return this.transport?.ordered ?? false;
  }

  /** The connection, if there is one that has not failed for good. */
  live(): Transport | null {
    const t = this.transport;
    return t !== null && !isDead(t) ? t : null;
  }

  /**
   * The connection to this server, opened if needed; concurrent callers share
   * one attempt. It is cleared in a `finally` on the promise, not in `start`:
   * a factory that throws synchronously would run that clear before
   * `opening` is assigned. `close` rejects the callers waiting on it, since
   * an attempt lasts as long as the server takes to answer, if it ever does.
   * A transport that is dead for good would fail every call: it is replaced.
   */
  connect(): Promise<Transport> {
    if (this.closed) return Promise.reject(new ClosedError());
    const t = this.transport;
    if (t !== null) {
      if (!isDead(t)) return Promise.resolve(t);
      this.retire(t);
    }
    this.opening ??= new Promise<Transport>((resolve, reject) => {
      this.giveUp = reject;
      this.start().then(resolve, reject);
    }).finally(() => {
      this.opening = null;
      this.giveUp = null;
    });
    return this.opening;
  }

  private async start(): Promise<Transport> {
    const { host, port } = this.server;
    let transport: Transport;
    try {
      const opening = this.openServer(host, port);
      this.pending = opening;
      transport = await opening;
    } catch (e) {
      // One attempt, however many callers wait on it.
      this.retired++;
      throw e;
    } finally {
      this.pending = null;
    }
    this.onOpen(transport);
    // Opened after the cluster was closed: nobody wants it.
    if (this.closed) transport.close();
    else this.transport = transport;
    return transport;
  }

  /** Have the server answer, and be the one it was given as. That alone does not
   * have it used: see {@link answered}. It may be given up after `ms`. */
  async ping(ms?: number): Promise<void> {
    const t = await this.connect();
    const start = performance.now();
    await t.ping(ms);
    this.took(performance.now() - start);
    const { given, addr } = this.server;
    const is = t.identity;
    if (is === null)
      throw new IdentityError(`the server at ${addr} does not say who it is`);
    if (given !== null && !isSame(is, given)) throw new MovedError(is, given);
  }

  /**
   * Have it ready for requests. One that is given with its name and zone has its
   * place already, and where there is no connection to make (`http`) nothing is
   * left to ask: a client that lives for one request would wait for servers it
   * has no use for. Each answer says who it is from.
   */
  async ready(): Promise<void> {
    const t = await this.connect();
    if (this.server.given === null || t.ordered) await this.ping();
  }

  /** Whether it answers in {@link JOIN_TIMEOUT_MS}. */
  async isThere(): Promise<boolean> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const late = new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), JOIN_TIMEOUT_MS);
    });
    const answered = this.ping(JOIN_TIMEOUT_MS).then(
      () => true,
      () => false,
    );
    try {
      return await Promise.race([answered, late]);
    } finally {
      clearTimeout(timer);
    }
  }

  /** It took `ms` to answer. */
  took(ms: number): void {
    if (ms < this.fastest) this.fastest = ms;
  }

  /** The server answered something: it is up and past failures are forgiven. */
  answered(): void {
    this.silent = null;
    this.failures = 0;
    this.isUp = true;
  }

  /** Drop a dead transport, keeping its setbacks counted, so that the next
   * `connect` opens a fresh one. */
  private retire(t: Transport): void {
    this.retired += t.setbacks ?? 0;
    this.said = t.identity ?? this.said;
    this.transport = null;
    t.close();
  }

  /** Connections lost plus connect attempts failed, or `null` for a
   * transport that does not count them. */
  private setbacks(): number | null {
    const t = this.transport;
    if (t === null) return this.retired;
    if (t.setbacks === undefined) return null;
    return this.retired + t.setbacks;
  }

  /**
   * Whether a call that failed for want of a connection failed with a lost
   * connection or connect attempt not counted yet, and if so count it: one
   * lost connection fails every call queued on it, and it is one failure.
   * Without a count from the transport every failed call is one, and so is
   * every call to a transport that is dead (`used`, the one the call went
   * to), which counts nothing more.
   */
  newSetback(used: Transport | null): boolean {
    if (used !== null && isDead(used)) return true;
    const seen = this.setbacks();
    if (seen === null) return true;
    if (seen <= this.counted) return false;
    this.counted = seen;
    return true;
  }

  /** The server was down when it was first tried: it starts dropped rather than
   * costing the first keys that hash to it a failure. */
  startDown(policy: Failover | null): void {
    // What failed so far is behind the drop: a later call that shares that
    // attempt's outcome is not news.
    this.counted = this.setbacks() ?? this.counted;
    if (policy !== null) this.dropOut(policy);
  }

  /** One connection failure; drops the server once they add up, or if the
   * connection was `refused`. Whether the server is one to look for elsewhere:
   * it was dropped, or there is no policy that ever would. */
  failed(policy: Failover | null, refused: boolean): boolean {
    this.failures++;
    if (policy === null) return true;
    if (this.failures < policy.failures && !refused) return false;
    this.dropOut(policy);
    return true;
  }

  /** Not used until it answers. */
  dropOut(policy: Failover): void {
    this.isUp = false;
    this.askAt = performance.now() + policy.retryMs;
  }

  /** A request starts; every one is matched by an {@link end}. */
  begin(): void {
    this.active++;
  }

  end(): void {
    this.active--;
    if (this.active === 0) this.leaving?.();
  }

  /** Off the ring: call `idle` once the requests under way are answered. */
  leave(idle: () => void): void {
    this.leaving = idle;
    if (this.active === 0) idle();
  }

  close(reason: ClosedError): void {
    this.closed = true;
    this.giveUp?.(reason);
    this.pending?.close?.();
    this.transport?.close();
  }
}

/** A server with a place on its zone's ring. */
export interface Seat extends ServerId {
  readonly member: Member;
}

/** The servers that split the keys of one copy, and the ring over them. */
export interface Zone {
  readonly name: string;
  /** Empty if every server that says it is in this zone was refused. */
  readonly seats: readonly Seat[];
  readonly ring: Ring;
}

/** The servers and their rings; replaced as a whole, never changed. */
interface View {
  /** Every address there is, in the order given. */
  readonly members: readonly Member[];
  /** Those of them that have a place on a ring, in the same order. */
  readonly seats: readonly Seat[];
  /** Every zone a server is in, by name: the first is the home zone. */
  readonly zones: readonly Zone[];
}

function byName(a: string, b: string): -1 | 1 {
  return a < b ? -1 : 1;
}

function viewOf(members: readonly Member[], seats: readonly Seat[]): View {
  // With those of servers that were refused: what the home zone is does not
  // depend on who is in it.
  const names = new Set<string>();
  for (const { who } of members) if (who !== null) names.add(who.zone);
  const zones = [...names].sort(byName).map((name) => {
    const own = seats.filter((s) => s.zone === name);
    return { name, seats: own, ring: new Ring(own.map((s) => s.name)) };
  });
  return { members, seats, zones };
}

export function isZoneUp(zone: Zone): boolean {
  return zone.seats.some((s) => s.member.isUp);
}

/** Where a change of a key goes in a zone. */
export interface Place {
  /** `null` if the server is down, and in the home zone all of them. */
  readonly seat: Seat | null;
  /** Whether that is the key's own server, and not one that stands in for it. */
  readonly isOwn: boolean;
  /** Those that will miss it. */
  readonly skipped: readonly Seat[];
}

function fastest(zone: Zone): number {
  return Math.min(...zone.seats.map((s) => s.member.fastest));
}

/** How often a request looks for its server anew when another one is at the
 * address, before it is a failure. */
export const MOVES = 3;

/** How long a server may take to answer a ping before the others go on without
 * it: when a cluster connects, and when discovery adds one. */
const JOIN_TIMEOUT_MS = 2_000;
/** How long a cluster of which no server answers takes to say so, unless they
 * all fail before. */
const OPEN_TIMEOUT_MS = 10_000;
/** The least time between two pings of a server that is not used. */
const RETRY_MIN_MS = 100;

export class Servers {
  view: View;
  /** Members with a connection to close that are not in the view: joining it,
   * or gone from it with requests still under way. */
  private readonly outside = new Set<Member>();
  /** What {@link settle} and {@link change} do, one at a time. */
  private queue: Promise<void> = Promise.resolve();
  /** The last {@link settle}, until it begins: it does for all that ask before. */
  private settling: Promise<void> | null = null;
  /** The names that more than one server goes by, and who they are. */
  private refused = new Map<string, string>();
  /** Runs while a server is not used, until {@link nextPing}: it may be up by
   * now, or have a name of its own. */
  private timer: ReturnType<typeof setTimeout> | undefined;
  private nextPing = Number.POSITIVE_INFINITY;
  /** Set once closed. */
  dead: ClosedError | null = null;
  /** That of the first transport to open with one: it is the same codec in
   * all that have it. */
  compression: Compression | undefined;
  /** Asked when a server is dropped: it may be elsewhere now. */
  private watcher: Watcher | null = null;
  /** Have a server that answers a ping, but is not used yet, told what it has
   * missed so far; whether that worked. */
  onReturn: ((seat: Seat) => Promise<boolean>) | null = null;
  /** A server has answered and is about to be used: what it is told at once goes
   * ahead of what it is asked then. */
  onAnswer: ((seat: Seat) => void) | null = null;
  /** The servers called `names` are used, some of them perhaps at another
   * address. */
  onUse: ((names: readonly string[]) => void) | null = null;
  /** Whether a server missed a change of a key. */
  hasMissed: ((seat: Seat, key: Uint8Array) => boolean) | null = null;

  constructor(
    servers: readonly Server[],
    private readonly openServer: OpenServer,
    private readonly failover: Failover | null,
    /** The zone to read from; the fastest if it is empty or there is none. */
    private readonly zone: string,
  ) {
    this.view = viewOf(this.membersFor(servers), []);
  }

  private membersFor(servers: readonly Server[]): Member[] {
    return servers.map(
      (s) =>
        new Member(s, this.openServer, (transport) => {
          this.compression ??= transport.compression;
        }),
    );
  }

  /**
   * Connect to every server at once, and find out who they are, unless that is
   * known and there is no connection ({@link Member.ready}). One that is not
   * up by then starts out of the ring rather than costing its first keys a
   * timeout, and has its place when it answers.
   */
  async open(): Promise<void> {
    const { members } = this.view;
    const waiting = new Set(members);
    const start = performance.now();
    let failure: { e: unknown } | null = null;
    let up = 0;
    let done = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const settled = new Promise<void>((resolve, reject) => {
      const wait = (ms: number) => {
        clearTimeout(timer);
        timer = setTimeout(resolve, start + ms - performance.now());
      };
      wait(OPEN_TIMEOUT_MS);
      for (const m of members) {
        m.ready().then(
          () => {
            waiting.delete(m);
            if (done) {
              this.answered(m);
              this.settle();
              return;
            }
            up++;
            if (waiting.size === 0) resolve();
            else if (up === 1) wait(JOIN_TIMEOUT_MS);
          },
          (e) => {
            if (done) return;
            // A token one server refuses is not weather, nor is an answer that
            // is not the protocol's (another port, say), nor what `open`
            // refuses to try: the cluster is misconfigured.
            if (
              e instanceof StatusError ||
              e instanceof DecodeError ||
              e instanceof RangeError
            )
              reject(e);
            m.startDown(this.failover);
            waiting.delete(m);
            failure ??= { e };
            if (waiting.size === 0) resolve();
          },
        );
      }
    });
    try {
      await settled;
      // No server up: fail now rather than return a cluster that fails every
      // call.
      if (up === 0) {
        throw (
          (failure as { e: unknown } | null)?.e ??
          new Error(`no server answered in ${OPEN_TIMEOUT_MS} ms`)
        );
      }
      for (const m of waiting) m.startDown(this.failover);
      done = true;
      await this.settle();
      if (this.view.seats.length === 0)
        throw new IdentityError([...this.refused.values()].join("; "));
    } catch (e) {
      this.close();
      throw e;
    } finally {
      done = true;
      clearTimeout(timer);
    }
  }

  /** The server that `key` belongs to in `zone`, up or not; `null` if every
   * server of the zone was refused. */
  owner(zone: Zone, key: Uint8Array): Seat | null {
    return locate(zone, key, () => true);
  }

  /**
   * The server a request for `key` goes to in `zone`: its {@link owner}, up or
   * not. But in the home zone, or if it is the only one, the others take over
   * the keys of one that is down; if all are, it is the owner again.
   */
  sendsTo(zone: Zone, key: Uint8Array): Seat | null {
    return zone.name === this.home?.name
      ? locate(zone, key, ({ member }) => member.isUp)
      : this.owner(zone, key);
  }

  /** Where a change of `key` goes in `zone`: as {@link sendsTo}, but if that is
   * down only when it `must` go there. */
  place(zone: Zone, key: Uint8Array, must: boolean): Place {
    const own = this.owner(zone, key);
    if (own === null || own.member.isUp)
      return { seat: own, isOwn: true, skipped: [] };
    const isHome = zone.name === this.home?.name;
    const isTakenOver = isHome && isZoneUp(zone);
    if (must && !isTakenOver) return { seat: own, isOwn: true, skipped: [] };
    const skipped = new Set([own]);
    if (!isTakenOver) {
      // If it missed the key before, another at home may have stood in for it
      // before that went down too, and misses this as well.
      let missed = isHome && this.hasMissed?.(own, key);
      locate(zone, key, (s) => {
        if (missed && !skipped.has(s)) {
          skipped.add(s);
          missed = this.hasMissed?.(s, key);
        }
        return !missed || skipped.size === zone.seats.length;
      });
      return { seat: null, isOwn: false, skipped: [...skipped] };
    }
    // Every one on the ring before the one that is up misses it.
    const seat = locate(zone, key, (s) => {
      if (!s.member.isUp) skipped.add(s);
      return s.member.isUp;
    });
    return { seat, isOwn: false, skipped: [...skipped] };
  }

  /** The server that stood in for the one called `name` at home while `key` could
   * not go there, if any did: the first that `has` it, as far as is known. And
   * those that are down by now, but may have. */
  standIn(
    name: string,
    key: Uint8Array,
    has: (seat: Seat) => boolean,
  ): Omit<Place, "isOwn"> {
    const { home } = this;
    const skipped = new Set<Seat>();
    const isOther = (s: Seat) => {
      if (s.name !== name && !s.member.isUp) skipped.add(s);
      return s.name !== name && s.member.isUp && has(s);
    };
    const seat = home && locate(home, key, isOther);
    const isThere = seat !== null && isOther(seat);
    return { seat: isThere ? seat : null, skipped: [...skipped] };
  }

  /** The servers of the zone of `seat` that `key` would go to before it. */
  passed(seat: Seat, key: Uint8Array): Seat[] {
    const zone = this.zoneNamed(seat.zone);
    const passed = new Set<Seat>();
    const isIt = (s: Seat) => {
      if (s.name !== seat.name) passed.add(s);
      return s.name === seat.name;
    };
    if (zone !== undefined) locate(zone, key, isIt);
    return [...passed];
  }

  /** The zone to read from, up or not: the one given, or the fastest that is
   * up. `null` if there is none. */
  own(): Zone | null {
    const { zones } = this.view;
    const given = this.zoneNamed(this.zone);
    if (given !== undefined || zones.length < 2) return given ?? this.home;
    let best: Zone | null = null;
    // The first of the fastest: the home zone, before any was timed.
    for (const z of zones)
      if (isZoneUp(z) && (best === null || fastest(z) < fastest(best)))
        best = z;
    return best ?? this.home;
  }

  /**
   * The zones `key` is read from by a client whose own one is `own`: the first,
   * which a write waits for as well, and the one to turn to if that does not
   * have it.
   *
   * The first is the own zone, or if the key's server there is down, the first
   * by name where it is up. The second is the home zone, as what is counted or
   * locked there is nowhere else; if that is the first or down, the next by name
   * where the key's server is up. No neighbour of a server that is down is asked
   * but in the home zone, as it would have nothing.
   */
  reads(own: Zone, key: Uint8Array): readonly [Zone, Zone | null] {
    const { zones } = this.view;
    const home = this.home ?? own;
    if (zones.length < 2) return [own, null];
    const has = (z: Zone) => this.owner(z, key)?.member.isUp === true;
    const next = (not: Zone) => zones.find((z) => z !== not && has(z)) ?? null;
    const first = has(own) ? own : (next(own) ?? (isZoneUp(home) ? home : own));
    const second = first !== home && isZoneUp(home) ? home : next(first);
    return [first, second];
  }

  /** The zone whose name sorts first, up or not. */
  get home(): Zone | null {
    return this.view.zones[0] ?? null;
  }

  /** The zone called `name`, as it is by now. */
  zoneNamed(name: string): Zone | undefined {
    return this.view.zones.find((z) => z.name === name);
  }

  /** The server called `name`, if it has a place. */
  named(name: string): Seat | undefined {
    return this.view.seats.find((s) => s.name === name);
  }

  /** The addresses of the servers that never said who they are. */
  unknown(): string[] {
    const { members } = this.view;
    return members.filter((m) => m.who === null).map((m) => m.server.addr);
  }

  /** What a request to `seat` that has been in line since `since` fails with
   * instead of being sent, if it is not to be. */
  givenUp(seat: Seat, since: number): NotSentError | null {
    const { silent } = seat.member;
    if (!seat.member.isUp) return new NotSentError(seat);
    // A policy drops it soon enough, and until then it may answer again.
    if (this.failover !== null) return null;
    return silent !== null && silent.at >= since
      ? new NotSentError(seat, silent.e)
      : null;
  }

  /**
   * One request to one server, with its outcome fed to the failure policy. A
   * `MovedError` is not one of it: `anew` is to send the request anew. Requests
   * that come back together go on in their order, if that looks where to with
   * {@link moved} and sends as soon as it knows.
   */
  async call<T>(
    seat: Seat,
    frame: Uint8Array,
    anew: (e: MovedError) => Promise<T>,
  ): Promise<Reply | T> {
    const { member } = seat;
    if (this.dead) throw this.dead;
    let transport: Transport | null = null;
    member.begin();
    try {
      transport = member.live() ?? (await member.connect());
      const start = transport.ordered ? 0 : performance.now();
      const once = this.view.zones.length > 1;
      const reply = await transport.request(frame, seat, once);
      if (!transport.ordered) member.took(performance.now() - start);
      this.answered(member);
      return reply;
    } catch (e) {
      if (e instanceof MovedError) return await anew(e);
      if (isTimeout(e)) member.silent = { e, at: performance.now() };
      this.failed(member, e, transport);
      throw e;
    } finally {
      member.end();
    }
  }

  /** A request to a server that is not used yet, which its answer does not
   * change. */
  async callUnused(seat: Seat, frame: Uint8Array): Promise<Reply> {
    const { member } = seat;
    member.begin();
    try {
      const transport = member.live() ?? (await member.connect());
      return await transport.request(frame, seat);
    } finally {
      member.end();
    }
  }

  /** `member` answered. If it was down, it is told what it has missed, unless it
   * is another server by now. */
  private answered(member: Member): void {
    const seat = member.isUp ? undefined : this.seatOf(member);
    if (seat !== undefined) this.onAnswer?.(seat);
    member.answered();
  }

  /** What was asked of `member`, over `used`, failed with `e`. */
  private failed(member: Member, e: unknown, used: Transport | null): void {
    if (!unreachable(e)) this.answered(member);
    else if (
      member.newSetback(used) &&
      member.failed(this.failover, isRefused(e))
    )
      this.dropped();
  }

  /** The place of `member`, if it is still the server that has it; or the one it
   * is about to take, as that server is down at the address that has it. */
  private seatOf(member: Member): Seat | undefined {
    const { who } = member;
    const seat = this.view.seats.find((s) => who !== null && isSame(who, s));
    if (seat === undefined || seat.member === member) return seat;
    return seat.member.isUp ? undefined : { ...seat, member };
  }

  /**
   * The server at the address of `seat` is another one: the seat that has `key`
   * in the same zone now; `null` if that is no other.
   */
  async moved(seat: Seat, key: Uint8Array): Promise<Seat | null> {
    const { member, zone } = seat;
    if (member.server.given !== null) {
      // It has to be that one: this one is refused until it is.
      if (this.failover === null) return null;
      member.dropOut(this.failover);
      this.dropped();
    } else {
      await this.settle();
    }
    const now = this.zoneNamed(zone);
    const next = now && this.sendsTo(now, key);
    if (!next || (next.member === member && isSame(next, seat))) return null;
    return next;
  }

  private dropped(): void {
    this.watcher?.hurry();
    this.keep();
    // Another address of the same server may do.
    if (this.view.seats.length < this.view.members.length) this.settle();
  }

  /** Ping every server, dropped ones included. */
  async ping(): Promise<void> {
    if (this.dead) throw this.dead;
    const settled = await Promise.allSettled(
      this.view.members.map((m) => this.pingOne(m)),
    );
    // One of them may be another than it was, or have answered at last.
    await this.settle();
    for (const result of settled) {
      if (result.status === "rejected") throw result.reason;
    }
  }

  private async pingOne(m: Member): Promise<void> {
    try {
      await m.ping();
      this.answered(m);
    } catch (e) {
      if (e instanceof MovedError && this.failover !== null)
        m.dropOut(this.failover);
      else this.failed(m, e, m.live());
      throw e;
    }
  }

  /** Whether `seat`, which is used, answers a ping as the server it is. */
  async isBack(seat: Seat): Promise<boolean> {
    const { member } = seat;
    try {
      await this.pingOne(member);
      if (member.who !== null && isSame(member.who, seat)) return true;
    } catch (e) {
      if (!(e instanceof MovedError)) return false;
    }
    await this.settle();
    return false;
  }

  /** Have the servers follow what `watcher` finds. */
  watch(watcher: Watcher): void {
    this.watcher = watcher;
  }

  /** Give every server that says who it is its place, by what they say now. */
  settle(): Promise<void> {
    this.settling ??= this.queue = this.queue.then(() => {
      this.settling = null;
      return this.replace({ joined: [], left: new Set() });
    });
    return this.settling;
  }

  /**
   * Add the servers `joined` and take those at the addresses in `left` out; the
   * others keep their connection and their health. Then {@link settle}.
   *
   * One name is one server. A name that comes from several addresses is one
   * server with as many addresses if the instance is the same, and one of them
   * is used. If it is not, all of them are asked anew: a server that moved no
   * longer answers at its old address. If more than one does, two servers were
   * given one name, and since no client could say which has the keys, none of
   * them is used until that changes.
   */
  change(change: Change): Promise<void> {
    this.queue = this.queue.then(() => this.replace(change));
    return this.queue;
  }

  private async replace({ joined, left }: Change): Promise<void> {
    if (this.dead) return;
    const fresh = this.membersFor(joined);
    for (const m of fresh) this.outside.add(m);
    await Promise.all(
      fresh.map(async (m) => {
        if (!(await m.isThere())) m.startDown(this.failover);
      }),
    );
    const before = this.view.members;
    const members = [
      ...before.filter((m) => !left.has(m.server.addr)),
      ...fresh,
    ];
    const named = new Map<string, Member[]>();
    for (const m of members) {
      if (m.who === null) continue;
      const others = named.get(m.who.name);
      if (others === undefined) named.set(m.who.name, [m]);
      else others.push(m);
    }
    const seated = new Set<Member>();
    const refused = new Map<string, string>();
    const chosen = await Promise.all(
      [...named].map(
        async ([name, all]) => [name, await this.choose(name, all)] as const,
      ),
    );
    for (const [name, choice] of chosen) {
      if (typeof choice !== "string") {
        seated.add(choice);
        continue;
      }
      if (this.refused.get(name) !== choice)
        console.error(`oxicache: ${choice}`);
      refused.set(name, choice);
    }
    // Closed meanwhile, and the new ones with it.
    if (this.dead) return;
    this.refused = refused;
    for (const m of fresh) this.outside.delete(m);
    // Read together: one may have become another meanwhile.
    const seats: Seat[] = [];
    for (const member of members) {
      const { who } = member;
      if (who === null || !seated.has(member)) continue;
      if (seats.some((s) => s.name === who.name)) continue;
      seats.push({ name: who.name, zone: who.zone, member });
    }
    this.view = viewOf(members, seats);
    for (const m of before.filter((b) => left.has(b.server.addr))) {
      this.outside.add(m);
      m.leave(() => {
        this.outside.delete(m);
        m.close(new ClosedError());
      });
    }
    this.keep();
    const used = seats.filter((s) => s.member.isUp);
    // One that has joined has answered, and may have been here before.
    for (const s of used) if (fresh.includes(s.member)) this.onAnswer?.(s);
    // One that missed something may be at another address, or in the place it had
    // before.
    this.onUse?.(used.map((s) => s.name));
  }

  /** Which of the members `all` is the server called `name`, or why none is. */
  private async choose(name: string, all: Member[]): Promise<Member | string> {
    let left = all;
    if (all.length > 1) {
      if (instances(all) > 1) {
        const there = await Promise.all(all.map((m) => m.isThere()));
        const up = all.filter((m, i) => there[i] && m.who?.name === name);
        if (instances(up) > 1) {
          const addrs = up.map((m) => m.server.addr).join(" and ");
          return `servers refused: those at ${addrs} are all named ${JSON.stringify(name)}`;
        }
        if (up.length > 0) left = up;
      } else {
        const up = all.filter((m) => m.isUp);
        if (up.length > 0) left = up;
      }
    }
    // The one that has the place keeps it if nothing speaks against it.
    const has = this.named(name)?.member;
    // biome-ignore lint/style/noNonNullAssertion: a name has a member at least
    return left.find((m) => m === has) ?? left[0]!;
  }

  /** Those that are not used: down, or without a place on a ring. */
  private unused(): Member[] {
    const { members, seats } = this.view;
    const seated = new Set(seats.map((s) => s.member));
    return members.filter((m) => !m.isUp || !seated.has(m));
  }

  private get retryMs(): number {
    return Math.max((this.failover ?? DEFAULT_FAILOVER).retryMs, RETRY_MIN_MS);
  }

  /** Set the timer for the next ping of one that is not used, if there are
   * any. */
  private keep(): void {
    clearTimeout(this.timer);
    this.nextPing = Number.POSITIVE_INFINITY;
    if (this.dead) return;
    const now = performance.now();
    for (const m of this.unused()) {
      // It is up, and was not waited for until now.
      if (m.isUp && m.askAt <= now) m.askAt = now + this.retryMs;
      this.nextPing = Math.min(this.nextPing, m.askAt);
    }
    if (this.nextPing === Number.POSITIVE_INFINITY) return;
    const ms = Math.min(Math.max(this.nextPing - now, 0), MAX_TIMEOUT_MS);
    this.timer = setTimeout(() => this.ask(), ms);
    unref(this.timer);
  }

  /** A request is made: send the pings that are due by now, as some runtimes
   * have no timers between requests. */
  wake(): void {
    if (
      this.nextPing < Number.POSITIVE_INFINITY &&
      this.nextPing <= performance.now()
    )
      this.ask();
  }

  /** Send a ping to those that are not used and due one. */
  private ask(): void {
    const now = performance.now();
    const due = this.unused().filter((m) => m.askAt <= now);
    for (const m of due) {
      // Not again before this one is over, nor never if it is cut short with
      // the request that sent it.
      m.askAt = now + Math.max(this.retryMs, 2 * JOIN_TIMEOUT_MS);
      this.returned(m).then(async (isBack) => {
        if (isBack) return this.settle();
        // With a moment between two: nothing under way then keeps a process that
        // is done from ending.
        const soon = performance.now() + RETRY_MIN_MS;
        m.askAt = Math.max(now + this.retryMs, soon);
        this.keep();
      });
    }
    this.keep();
  }

  /** Whether `m`, which is not used, answers a ping. What it has missed is
   * deleted there before it is used again, for nobody to read it. */
  private async returned(m: Member): Promise<boolean> {
    if (!(await m.isThere())) return false;
    // If it is another server by now, that one missed something else.
    const seat = this.seatOf(m);
    if (seat !== undefined && (await this.onReturn?.(seat)) === false)
      return false;
    this.answered(m);
    return true;
  }

  close(): void {
    this.dead ??= new ClosedError();
    this.watcher?.stop();
    clearTimeout(this.timer);
    for (const m of [...this.view.members, ...this.outside]) m.close(this.dead);
  }
}

/** The first server on the ring of `zone` from `key` on that `takes` it, or the
 * key's own if none does. */
function locate(
  { seats, ring }: Zone,
  key: Uint8Array,
  takes: (seat: Seat) => boolean,
): Seat | null {
  if (seats.length < 2) return seats[0] ?? null;
  // biome-ignore lint/style/noNonNullAssertion: the ring holds one point set per seat
  return seats[ring.locate(key, (i) => takes(seats[i]!))]!;
}

/** How many servers the members are, by what they said last. */
function instances(members: readonly Member[]): number {
  return new Set(members.map((m) => m.identity?.instance)).size;
}
