/**
 * One zone of a cluster: its servers, who they say they are, and the ring that
 * spreads the keys over them.
 *
 * A zone is given as addresses and is connected to only once it is needed
 * ({@link Zone.callUp}). From then on who its servers are ({@link View}) is kept
 * up to date ({@link Zone.settle}) until it is left ({@link Zone.leave}).
 *
 * The Rust client's `src/zone.rs` is the same.
 */
import type { Server } from "./addr.js";
import { type Change, type Discovery, lookup, Watcher } from "./discovery.js";
import {
  type Failover,
  isStranger,
  Member,
  type OpenServer,
} from "./member.js";
import { Ring } from "./ring.js";
import {
  ClosedError,
  type Compression,
  IdentityError,
  NoZoneError,
} from "./transport.js";
import type { ServerId } from "./wire.js";

/** A server with a place on its zone's ring. */
export interface Seat extends ServerId {
  readonly member: Member;
}

/** The servers of a zone and their ring. Never changed, only replaced as a
 * whole. */
export interface View {
  /** One for every address, in the order given; none if the zone is not in
   * use. */
  readonly members: readonly Member[];
  /** Those of them that have a place on the ring, in the same order. */
  readonly seats: readonly Seat[];
  readonly ring: Ring;
}

const NOBODY: View = { members: [], seats: [], ring: new Ring([]) };

/** What all zones of a cluster have in common. */
export interface Common {
  readonly open: OpenServer;
  readonly failover: Failover | null;
  /** Whether there are several zones, which takes an invalidation log. */
  readonly several: boolean;
  /** Told when servers of a zone are up by now, or are others than before. */
  readonly onNews: () => void;
}

/** Where a zone's servers are. */
export type Source = readonly Server[] | Discovery;

/** How long to wait for the servers of a zone. */
export interface Patience {
  /** For any to answer, in milliseconds. */
  readonly ms: number;
  /** For the rest once enough have, from the start: whoever is later joins when
   * it answers. */
  readonly graceMs: number;
}

export class Zone {
  view: View = NOBODY;
  /** Members with a connection to close that are not in the view: joining it,
   * or gone from it with requests still under way. */
  private readonly outside = new Set<Member>();
  /** What {@link settle} and {@link change} do, one at a time. */
  private queue: Promise<void> = Promise.resolve();
  /** The last {@link settle}, until it begins: it does for all that ask before. */
  private settling: Promise<void> | null = null;
  /** Why servers are not used that say who they are. */
  private refused = new Set<string>();
  /** The same, and {@link Member.refusal} of the others: what was logged. */
  private logged = new Set<string>();
  /** Asked when a server is dropped: it may be elsewhere now. */
  private watcher: Watcher | null = null;
  /** The {@link find} under way. */
  private finding: Promise<void> | null = null;
  /** Cancels its lookup. */
  private abort: AbortController | null = null;
  /** What was found last, for when nothing is. */
  private known: readonly Server[] = [];
  /** How many times it was left: what was begun before is of no use. */
  private left = 0;
  /** Whether it was given a name. */
  private readonly isNamed: boolean;
  /** That of the first transport to open with one: it is the same codec in
   * all that have it. */
  compression: Compression | undefined;

  constructor(
    /** What it was given as, or if it was given no name, what the first of its
     * servers to say so calls it. */
    public name: string | null,
    private readonly source: Source,
    private readonly common: Common,
  ) {
    this.isNamed = name !== null;
  }

  /** How many servers it has, those that are down included; of one that is not
   * in use, how many are listed. */
  get size(): number {
    const { seats } = this.view;
    return seats.length === 0 && isListed(this.source)
      ? this.source.length
      : seats.length;
  }

  /** How many servers have to be up for it to be. */
  private get minUp(): number {
    const servers = this.view.members.filter((m) => !this.isTwin(m));
    return Math.min(this.common.failover?.minUp ?? 1, servers.length);
  }

  /** Whether enough of its servers are up; without a policy it never counts as
   * down. */
  get isUp(): boolean {
    const { seats } = this.view;
    const { failover } = this.common;
    if (failover === null) return seats.length > 0;
    const up = seats.filter((s) => s.member.isUp).length;
    return up > 0 && (up >= failover.minUp || up >= this.minUp);
  }

  /**
   * Whether half of the servers are up and were for `ms`. An address where nobody
   * has answered counts as one, but not another address of the same server.
   */
  isSteadyFor(ms: number): boolean {
    const { members, seats } = this.view;
    const spare = members.filter(
      (m) => this.isTwin(m) || (m.isUp && !this.hasSeat(m)),
    );
    const steady = seats.filter((s) => s.member.isUpFor(ms));
    return steady.length * 2 >= members.length - spare.length;
  }

  private hasSeat(member: Member): boolean {
    return this.view.seats.some((s) => s.member === member);
  }

  /** Whether it is another address of a server that has a place, or was until that
   * moved. */
  private isTwin(member: Member): boolean {
    const name = member.who?.name;
    const seat = this.view.seats.find((s) => s.name === name);
    return seat !== undefined && seat.member !== member;
  }

  /** Those that are not used: down, or without a place on the ring. */
  unused(): Member[] {
    return this.view.members.filter((m) => !(m.isUp && this.hasSeat(m)));
  }

  /**
   * The server that `key` goes to: its own one, or if that is down the next on
   * the ring that is not. If all are it is its own, as trying that is what finds
   * out that it is back. `null` if nobody has said who they are.
   */
  sendsTo(key: Uint8Array): Seat | null {
    return this.locate(key, (s) => s.member.isUp);
  }

  /** The first server on the ring from `key` on that `takes` it, or the key's own
   * if none does. */
  locate(key: Uint8Array, takes: (seat: Seat) => boolean): Seat | null {
    const { seats, ring } = this.view;
    if (seats.length < 2) return seats[0] ?? null;
    // biome-ignore lint/style/noNonNullAssertion: the ring holds one point set per seat
    return seats[ring.locate(key, (i) => takes(seats[i]!))]!;
  }

  /** Why no server of it is used. */
  whyNot(): Error {
    return this.refused.size > 0
      ? new IdentityError([...this.refused].join("; "))
      : new NoZoneError();
  }

  /** DNS may know where a server is that was dropped, and another address of the
   * same server may do. */
  lookAgain(): void {
    this.watcher?.hurry();
  }

  /** Whether nothing is left to log of why `m` cannot be used. */
  isToldOf(m: Member): boolean {
    return m.refusal === null || this.logged.has(m.refusal);
  }

  /**
   * Whether a client may start without those of the servers that refuse it, or that
   * it refuses.
   *
   * Others may go on using them, as they have another token or a list of their own.
   * The two then change a key at different servers, and with a log each server hears
   * of what was changed at the other. Without one it could go on answering with an
   * old value. Of one that is used without being asked ({@link Member.ready}) it is
   * not known whether it has one; those still `waiting` are not used yet.
   */
  private canDoWithout(waiting: ReadonlySet<Member>): boolean {
    const isUnused = (m: Member) => !m.isUp || waiting.has(m);
    return (
      this.common.failover !== null &&
      this.view.members.every((m) => m.identity?.hasLog ?? isUnused(m))
    );
  }

  /**
   * Connect to the servers, if the zone is not in use, and find out whether each
   * is there; an error if too few are for the zone to be up. One that is not up
   * by then is not used until it answers.
   *
   * Nor is a server that refuses the token, or does not speak the protocol, or is
   * not of this zone. But at the `start` of a client that is the error, unless it
   * {@link canDoWithout}. And then a server whose name is known is not asked where
   * it takes no connection ({@link Member.ready}).
   */
  async callUp({ ms, graceMs }: Patience, start = false): Promise<void> {
    const begun = performance.now();
    if (this.view === NOBODY) {
      this.finding ??= this.find(ms).finally(() => {
        this.finding = null;
      });
      await this.finding;
    }
    const { left } = this;
    const { members } = this.view;
    const { minUp } = this;
    const waiting = new Set(members);
    // The first of a server that is down, and of one that is there but cannot be
    // used.
    let failure: { e: unknown } | null = null;
    let wrong: { e: unknown } | null = null;
    let up = 0;
    let done = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const settled = new Promise<void>((resolve, reject) => {
      const wait = (ms: number) => {
        clearTimeout(timer);
        const left = begun + ms - performance.now();
        timer = setTimeout(resolve, Math.max(0, left));
      };
      wait(ms);
      const next = () => {
        // Else what the others answer changes nothing.
        const goesOn = !start || wrong === null || this.canDoWithout(waiting);
        if (waiting.size === 0 || !goesOn) resolve();
      };
      for (const m of members) {
        const asked = start ? m.ready() : m.ping();
        asked.then(
          () => {
            waiting.delete(m);
            // Also when nobody waits for it any more.
            if (m.answered() || done) this.common.onNews();
            up++;
            if (done) return;
            if (up === minUp) wait(graceMs);
            next();
          },
          (e) => {
            if (done) return;
            // What `open` refuses to try is for the caller to put right.
            if (start && e instanceof RangeError) reject(e);
            m.startDown(this.common.failover);
            waiting.delete(m);
            if (isStranger(e)) wrong ??= { e };
            else failure ??= { e };
            next();
          },
        );
      }
    });
    try {
      await settled;
    } finally {
      done = true;
      clearTimeout(timer);
    }
    if (left !== this.left) throw new ClosedError();
    for (const m of waiting) m.startDown(this.common.failover);
    await this.settle();
    let isGood = up > 0 && this.isUp;
    if (start) {
      const misfit = members.flatMap((m) => this.misfit(m) ?? [])[0];
      if (misfit !== undefined) wrong ??= { e: new IdentityError(misfit) };
      // Without a name the zone is that of the first server to be up, and which one
      // that is differs from client to client.
      const isSure = this.isNamed || misfit === undefined;
      isGood &&= wrong === null || (isSure && this.canDoWithout(waiting));
    }
    if (isGood) return;
    if (wrong !== null) throw (wrong as { e: unknown }).e;
    if (this.refused.size > 0) throw this.whyNot();
    if (failure !== null) throw (failure as { e: unknown }).e;
    if (up > 0) throw new NoZoneError();
    const late = new Error(`no server answered in ${ms} ms`);
    throw Object.assign(late, { code: "ETIMEDOUT" });
  }

  /** Have a member for each of the servers there are. */
  private async find(ms: number): Promise<void> {
    const { source, left } = this;
    if (isListed(source)) this.known = source;
    else {
      let failure: { e: unknown } | null = null;
      try {
        this.abort = new AbortController();
        this.known = await lookup(source, this.abort, ms);
      } catch (e) {
        if (this.known.length === 0) throw e;
        failure = { e };
      }
      if (left !== this.left) throw new ClosedError();
      this.watcher = new Watcher(source, this.known, (servers, change) => {
        this.known = servers;
        return this.change(change);
      });
      // They may be elsewhere by now.
      if (failure !== null) this.watcher.failed(failure.e);
    }
    this.view = { ...NOBODY, members: this.membersFor(this.known) };
  }

  private membersFor(servers: readonly Server[]): Member[] {
    return servers.map(
      (s) =>
        new Member(s, this.common.open, (transport) => {
          this.compression ??= transport.compression;
        }),
    );
  }

  /** Not in use any more: calls under way finish where they are. */
  leave(): void {
    const { members } = this.view;
    this.stop();
    for (const m of members) this.letGo(m);
  }

  private stop(): void {
    this.left++;
    this.abort?.abort();
    this.watcher?.stop();
    this.watcher = null;
    this.view = NOBODY;
    this.refused.clear();
    this.logged.clear();
  }

  private letGo(m: Member): void {
    this.outside.add(m);
    m.leave(() => {
      this.outside.delete(m);
      m.close(new ClosedError());
    });
  }

  /** Not in use any more, and calls under way fail with `reason`. */
  close(reason: ClosedError): void {
    const { members } = this.view;
    this.stop();
    for (const m of [...members, ...this.outside]) m.close(reason);
  }

  /** Why the server that `m` says it is cannot be one of this zone, if so. */
  private misfit(m: Member): string | null {
    const { identity, who, server } = m;
    if (who === null) return null;
    this.name ??= who.zone;
    if (this.name !== who.zone)
      return `server refused: the one at ${server.addr} is in zone ${JSON.stringify(who.zone)} and not in ${JSON.stringify(this.name)}`;
    if (this.common.several && identity?.hasLog === false)
      return `server refused: the one at ${server.addr} has no invalidation log, which it takes to have several zones`;
    return null;
  }

  /** Give every server that says who it is its place, by what they say now. */
  settle(): Promise<void> {
    this.settling ??= this.queue = this.queue.then(() => {
      this.settling = null;
      return this.replace([], new Set(), this.left);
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
  private async change({ joined, left }: Change): Promise<void> {
    if (joined.length === 0 && left.size === 0) return;
    const since = this.left;
    const { failover } = this.common;
    const fresh = this.membersFor(joined);
    for (const m of fresh) this.outside.add(m);
    // Before its turn: others are not to wait for one that says nothing.
    await Promise.all(
      fresh.map(async (m) => {
        if (!(await m.isThere())) m.startDown(failover);
      }),
    );
    this.queue = this.queue.then(() => this.replace(fresh, left, since));
    await this.queue;
    // The zone may be up by that, or down.
    this.common.onNews();
  }

  /** Add the members `fresh` and take out those at the addresses in `left`. Not
   * done if the zone was left since it was left `since` times. */
  private async replace(
    fresh: readonly Member[],
    left: ReadonlySet<string>,
    since: number,
  ): Promise<void> {
    if (since !== this.left) {
      for (const m of fresh) this.letGo(m);
      return;
    }
    const before = this.view.members;
    const members = [
      ...before.filter((m) => !left.has(m.server.addr)),
      ...fresh,
    ];
    const named = new Map<string, Member[]>();
    const refused = new Set<string>();
    const strangers = new Set<string>();
    for (const m of members) {
      if (m.refusal !== null) strangers.add(m.refusal);
      if (m.who === null) continue;
      const why = this.misfit(m);
      if (why !== null) {
        refused.add(why);
        continue;
      }
      const others = named.get(m.who.name);
      if (others === undefined) named.set(m.who.name, [m]);
      else others.push(m);
    }
    const seated = new Set<Member>();
    const chosen = await Promise.all(
      [...named].map(([name, all]) => this.choose(name, all)),
    );
    for (const choice of chosen) {
      if (typeof choice === "string") refused.add(choice);
      else seated.add(choice);
    }
    if (since !== this.left) {
      for (const m of fresh) this.letGo(m);
      return;
    }
    const toLog = refused.union(strangers);
    for (const why of toLog.difference(this.logged))
      console.error(`oxicache: ${why}`);
    this.logged = toLog;
    this.refused = refused;
    for (const m of fresh) this.outside.delete(m);
    // Read together: one may have become another meanwhile, which has this done
    // over.
    const seats: Seat[] = [];
    for (const member of members) {
      const { who } = member;
      if (who === null || !seated.has(member)) continue;
      if (this.misfit(member) !== null) continue;
      if (seats.some((s) => s.name === who.name)) continue;
      seats.push({ name: who.name, zone: who.zone, member });
    }
    if (members.length > 0)
      this.view = { members, seats, ring: new Ring(seats.map((s) => s.name)) };
    for (const m of before) if (left.has(m.server.addr)) this.letGo(m);
  }

  /** Which of the members `all` is the server called `name`, or why none is. */
  private async choose(name: string, all: Member[]): Promise<Member | string> {
    let left = all;
    if (all.length > 1) {
      let up = all.filter((m) => m.isUp);
      if (instances(all) > 1) {
        const there = await Promise.all(all.map((m) => m.isThere()));
        up = all.filter((m, i) => there[i] && m.who?.name === name);
        if (instances(up) > 1) {
          const addrs = up.map((m) => m.server.addr).join(" and ");
          return `servers refused: those at ${addrs} are all named ${JSON.stringify(name)}`;
        }
      }
      if (up.length > 0) left = up;
    }
    // The one that has the place keeps it if nothing speaks against it.
    const has = this.view.seats.find((s) => s.name === name)?.member;
    // biome-ignore lint/style/noNonNullAssertion: a name has a member at least
    return left.find((m) => m === has) ?? left[0]!;
  }
}

function isListed(source: Source): source is readonly Server[] {
  return Array.isArray(source);
}

/** How many servers the members are, by what they said last. */
function instances(members: readonly Member[]): number {
  return new Set(members.map((m) => m.identity?.instance)).size;
}
