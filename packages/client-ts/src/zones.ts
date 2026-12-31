/**
 * Which zone of a cluster its client uses: its own, its *home*, while that is up,
 * and another while it is not ({@link Zones.steer}). Who the servers of a zone are
 * is in `./zone.ts`, which of them are up in `./member.ts`, and what becomes of a
 * request in `./route.ts`.
 *
 * The Rust client's `src/cluster.rs` does the same.
 */
import { unref } from "./discovery.js";
import {
  DEFAULT_FAILOVER,
  type Failover,
  isRefused,
  isStranger,
  JOIN_TIMEOUT_MS,
  type Member,
  type OpenServer,
  unreachable,
} from "./member.js";
import {
  ClosedError,
  type Compression,
  IdentityError,
  MAX_TIMEOUT_MS,
  MovedError,
} from "./transport.js";
import type { Reply } from "./wire.js";
import { type Patience, type Seat, type Source, Zone } from "./zone.js";

/** How long a cluster of which no server answers takes to say so, unless they
 * all fail before. */
const OPEN_TIMEOUT_MS = 10_000;
/** The least time between two pings of a server that is not used. */
const RETRY_MIN_MS = 100;
/** To find out whether the servers of a zone are up. */
const ASKED: Patience = { ms: JOIN_TIMEOUT_MS, graceMs: JOIN_TIMEOUT_MS };
/** The same for a zone that calls wait to turn to. */
const TURNED: Patience = { ms: JOIN_TIMEOUT_MS, graceMs: 250 };

/** A zone as it is given. */
export interface ZoneSource {
  /** What its servers call it; `null` for whatever they say. */
  readonly name: string | null;
  readonly source: Source;
}

/** Calls that wait for the client to have changed zones. */
interface Turn {
  readonly done: Promise<void>;
  readonly end: () => void;
}

export class Zones {
  /** In the order they are turned to. */
  private readonly zones: readonly Zone[];
  /** The one to be in while it is up. */
  private readonly home: Zone;
  /** The zone in use. */
  zone: Zone;
  /** No zone is up. */
  private isOut: boolean = false;
  /** Set while the zone in use has gone down and the client looks for another. */
  private turn: Turn | null = null;
  /** The {@link look} under way, and when it last began one. There is none before
   * the cluster is open. */
  private looking: { since: number } | null = {
    since: Number.POSITIVE_INFINITY,
  };
  /** Whether something is new since it began, */
  private isNews: boolean = false;
  /** and whether it is time to try every zone again. */
  private isDue: boolean = false;
  /** Runs while a server is not used, or the client not at home, until
   * {@link nextPing}. */
  private timer: ReturnType<typeof setTimeout> | undefined;
  private nextPing = Number.POSITIVE_INFINITY;
  /** When home, or while no zone is up all of them, are to be asked again. */
  private askAt = 0;
  /** Set once closed. */
  dead: ClosedError | null = null;

  constructor(
    zones: readonly ZoneSource[],
    /** The place of the client's home. */
    home: number,
    open: OpenServer,
    private readonly failover: Failover | null,
  ) {
    const common = {
      open,
      failover,
      several: zones.length > 1,
      onNews: () => this.look(),
    };
    this.zones = zones.map((z) => new Zone(z.name, z.source, common));
    // biome-ignore lint/style/noNonNullAssertion: the place of one of them
    this.home = this.zones[home]!;
    this.zone = this.home;
  }

  /** Go to the first zone that is up. */
  async open(): Promise<void> {
    const ms = this.zones.length > 1 ? JOIN_TIMEOUT_MS : OPEN_TIMEOUT_MS;
    let failure: { e: unknown } | null = null;
    for (const zone of this.order()) {
      try {
        // biome-ignore lint/performance/noAwaitInLoops: one only if the one before is down
        await zone.callUp({ ms, graceMs: JOIN_TIMEOUT_MS }, true);
        this.go(zone);
        this.looking = null;
        if (this.isNews) this.look();
        this.keep();
        return;
      } catch (e) {
        // It would not be better in the next one. Nor is a mistake passed over
        // without a policy.
        const isLast =
          e instanceof RangeError || (this.failover === null && isWrong(e));
        // What waiting does not put right is what to tell.
        if (isLast || failure === null || (isWrong(e) && !isWrong(failure.e)))
          failure = { e };
        if (isLast) break;
        if (zone !== this.home) zone.leave();
      }
    }
    // Fail now rather than return a cluster that fails every call.
    this.close();
    throw (failure as unknown as { e: unknown }).e;
  }

  /** The zones as they are turned to: home, and then the others. */
  private order(): Zone[] {
    return [this.home, ...this.zones.filter((z) => z !== this.home)];
  }

  /** The most servers any zone has, those that are down included, as far as is
   * known: what works at home is to work in every zone. */
  get mostServers(): number {
    return Math.max(...this.zones.map((z) => z.size));
  }

  get compression(): Compression | undefined {
    return this.zones.map((z) => z.compression).find((c) => c !== undefined);
  }

  /** Whether calls are to fail, as too few servers are up in every zone. If it
   * takes only one for a zone to be up they are tried all the same: one that is
   * answered is what finds out soonest that a server is back. */
  private get isShut(): boolean {
    return this.isOut && this.failover !== null && this.failover.minUp > 1;
  }

  /** The server that `key` goes to right now; `null` if the client is about to
   * change zones, if no zone is up, or if nobody has said who they are. */
  seat(key: Uint8Array): Seat | null {
    return this.turn === null && !this.isShut ? this.zone.sendsTo(key) : null;
  }

  /** {@link seat}, once the client is in a zone that is up. */
  async find(key: Uint8Array): Promise<Seat> {
    await this.turned();
    const seat = this.seat(key);
    if (seat === null) throw this.noSeat();
    return seat;
  }

  /** Why there is no server for a key. */
  noSeat(): Error {
    return this.dead ?? this.zone.whyNot();
  }

  /** Whether the client is not in `zone`, or is about to leave it. */
  isLeaving(zone: Zone): boolean {
    // That may have gone down without a call that failed: DNS says that its
    // servers are gone, or they are refused.
    if (this.turn === null && this.leave()) this.look();
    return this.turn !== null || zone !== this.zone;
  }

  /** Wait until the client is not about to change zones. */
  async turned(): Promise<void> {
    if (!this.isLeaving(this.zone)) return;
    const { turn } = this;
    if (turn === null) return;
    // What it waits for may have been cut short, see `wake`.
    const timer = setInterval(() => this.wake(), this.longest);
    await turn.done;
    clearInterval(timer);
    // The next one may be down just then.
    return this.turned();
  }

  /**
   * One request to one server, with its outcome fed to the failure policy. When a
   * `MovedError` says that another server is at the address, the zone's servers
   * have their places by what they say now.
   */
  async call(seat: Seat, frame: Uint8Array): Promise<Reply> {
    const { member } = seat;
    if (this.dead) throw this.dead;
    member.begin();
    try {
      const transport = member.live() ?? (await member.connect());
      const reply = await transport.request(frame, seat);
      this.answered(member);
      // Whatever it did, the other zones do not hear of it: it is for another.
      if (this.isUnfit(member)) throw new MovedError(seat, seat);
      return reply;
    } catch (e) {
      if (e instanceof MovedError) await this.moved(member);
      else this.failed(member, e);
      throw e;
    } finally {
      member.end();
    }
  }

  private answered(member: Member): void {
    if (member.answered() || this.isUnfit(member)) this.look();
  }

  /** Whether it has no log by now, and cannot be used as there are several
   * zones. */
  private isUnfit(member: Member): boolean {
    return this.zones.length > 1 && member.identity?.hasLog === false;
  }

  /** What was asked of `member` failed with `e`. */
  private failed(member: Member, e: unknown): void {
    if (!unreachable(e)) this.answered(member);
    else if (member.newSetback() && member.failed(this.failover, isRefused(e)))
      this.dropped(member);
  }

  private zoneOf(member: Member): Zone | undefined {
    return this.zones.find((z) => z.view.members.includes(member));
  }

  /** The server at the address of `member` is another one than was asked. */
  private async moved(member: Member): Promise<void> {
    if (member.server.given === null || this.isUnfit(member))
      await this.zoneOf(member)?.settle();
    // It has to be that one: this one is refused until it is.
    else if (this.failover !== null) member.dropOut(this.failover);
    this.dropped(member);
  }

  /** A server is not used any more: DNS may know where it is now, another address
   * of the same server may do, and if the zone in use is down by it, so may
   * another zone. */
  private dropped(member: Member): void {
    this.zoneOf(member)?.lookAgain();
    this.leave();
    this.look();
  }

  /** Have calls wait for the client to find a zone that is up, if the one in use
   * is not and there may be one. Whether they do. */
  private leave(): boolean {
    // Not if another round is due only later.
    if (this.isOut || this.zone.isUp) return false;
    this.begin();
    return this.turn !== null;
  }

  /** Whether there is another zone to go to when the one in use is down. */
  get canLeave(): boolean {
    return this.failover !== null && this.zones.length > 1;
  }

  private begin(): void {
    if (this.turn !== null || this.dead || !this.canLeave) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    this.turn = { done: promise, end: resolve };
  }

  /** Use `zone`, and leave the one in use. Home stays connected to, to be asked
   * whether it is back. */
  private go(zone: Zone): void {
    const from = this.zone;
    this.zone = zone;
    this.stay();
    if (from === zone) return;
    this.askAt = performance.now() + this.retryMs;
    if (from !== this.home) from.leave();
  }

  /** The zone in use is up. */
  private stay(): void {
    this.isOut = false;
    this.end();
  }

  private end(): void {
    this.turn?.end();
    this.turn = null;
  }

  /**
   * See that the client is in the zone it is to be in, and the rings are at what
   * the servers say of themselves, once more after what is under way. With `isDue`
   * every zone is tried again if none is up.
   */
  private look(isDue = false): void {
    this.isNews = true;
    this.isDue ||= isDue;
    if (this.looking !== null || this.dead) return;
    const looking = { since: 0 };
    this.looking = looking;
    // Closed, or cut short for so long that another has gone on: see `wake`.
    const isOver = () => this.dead !== null || this.looking !== looking;
    const all = async () => {
      while (this.isNews && !isOver()) {
        looking.since = performance.now();
        this.isNews = false;
        const { isDue } = this;
        this.isDue = false;
        // biome-ignore lint/performance/noAwaitInLoops: one after the other
        await this.zone.settle();
        if (this.zone !== this.home) await this.home.settle();
        if (!isOver()) await this.steer(isDue, isOver);
      }
      if (this.looking === looking) this.looking = null;
      this.keep();
    };
    all();
  }

  /**
   * See that the client is in the zone it is to be in:
   *
   * 1. While the one in use is up it stays there, unless it can go home: once
   *    half of the servers there were up for a while.
   * 2. When it goes down, the client goes to the first that is up: home, or
   *    else the others in their order, wherever it was before.
   * 3. If none is, it stays, and tries them all again when that `isDue`.
   *
   * It changes nothing any more once it `isOver`: the zone that it asked in vain
   * may be the one in use by then.
   */
  private async steer(isDue: boolean, isOver: () => boolean): Promise<void> {
    const at = this.zone;
    if (at.isUp) {
      this.stay();
      if (at !== this.home && (await this.canGoHome()) && !isOver())
        this.go(this.home);
      return;
    }
    const wasOut = this.isOut;
    if (this.failover === null || (wasOut && !isDue)) return;
    if (!wasOut) this.begin();
    for (const zone of this.order()) {
      // Not what has gone down just now.
      if (zone === at && !wasOut) continue;
      // biome-ignore lint/performance/noAwaitInLoops: one only if the one before is down
      const isUp = await isThere(zone, TURNED);
      if (isOver()) return;
      if (isUp) {
        this.go(zone);
        return;
      }
      if (zone !== this.home && zone !== at) zone.leave();
    }
    if (!wasOut) console.error("oxicache: no zone of the cluster is up");
    // It may have come back just before, unnoticed by a call.
    this.isOut = !at.isUp;
    this.askAt = performance.now() + this.retryMs;
    this.end();
  }

  /** Whether half of the servers at home were up for long enough, and are. */
  private async canGoHome(): Promise<boolean> {
    const { home, failover } = this;
    const ms = (failover ?? DEFAULT_FAILOVER).homeAfterMs;
    const isSteady = () => home.isUp && home.isSteadyFor(ms);
    // Asked again: the last answers may be a while ago. No call waits for it, and
    // a server that takes a while is not one that was down.
    return isSteady() && (await isThere(home, ASKED)) && isSteady();
  }

  /** Ping every server of the zone in use, those that are down included. */
  async ping(): Promise<void> {
    if (this.dead) throw this.dead;
    const { zone } = this;
    const settled = await Promise.allSettled(
      zone.view.members.map(async (m) => {
        try {
          await m.ping();
          this.answered(m);
        } catch (e) {
          if (e instanceof MovedError) await this.moved(m);
          else this.failed(m, e);
          throw e;
        }
      }),
    );
    // One of them may be another than it was, or have answered at last.
    await zone.settle();
    this.look();
    for (const result of settled) {
      if (result.status === "rejected") throw result.reason;
    }
  }

  private get retryMs(): number {
    return Math.max((this.failover ?? DEFAULT_FAILOVER).retryMs, RETRY_MIN_MS);
  }

  /** Set the timer for the next ping of a server that is not used, if there are
   * any, or of home. */
  private keep(): void {
    clearTimeout(this.timer);
    this.nextPing = Number.POSITIVE_INFINITY;
    if (this.dead) return;
    const now = performance.now();
    if (this.isOut || this.zone !== this.home) this.nextPing = this.askAt;
    for (const m of this.isOut ? [] : this.zone.unused()) {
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
    if (this.looking === null && this.nextPing === Number.POSITIVE_INFINITY)
      return;
    const now = performance.now();
    if (this.nextPing <= now) this.ask();
    // Those may have ended what was under way with the request that led to it. A
    // round of all zones it may have been, so this is one.
    if (this.looking !== null && now - this.looking.since >= this.longest) {
      this.looking = null;
      this.look(true);
    }
  }

  /** The longest that a {@link look} takes, in milliseconds. */
  private get longest(): number {
    return 2 * JOIN_TIMEOUT_MS * (this.zones.length + 1);
  }

  /** Send a ping to those that are not used and due one. */
  private ask(): void {
    const now = performance.now();
    // Not again before this one is over, nor never if it is cut short with the
    // request that sent it.
    const later = now + Math.max(this.retryMs, 2 * JOIN_TIMEOUT_MS);
    // With a moment between two: nothing under way then keeps a process that is
    // done from ending.
    const next = () =>
      Math.max(now + this.retryMs, performance.now() + RETRY_MIN_MS);
    if (this.askAt <= now) {
      this.askAt = later;
      if (this.isOut) this.look(true);
      else if (this.zone !== this.home)
        isThere(this.home, ASKED).then(() => {
          this.askAt = next();
          this.look();
        });
    }
    const unused = this.isOut ? [] : this.zone.unused();
    for (const m of unused.filter((m) => m.askAt <= now)) {
      m.askAt = later;
      m.isThere().then((isBack) => {
        // Nor is it another address to turn to.
        if (!isBack) m.startDown(this.failover);
        m.askAfter(next());
        if (!isBack && this.zone.isToldOf(m)) return this.keep();
        if (isBack) m.answered();
        this.look();
      });
    }
    this.keep();
  }

  close(): void {
    this.dead ??= new ClosedError();
    clearTimeout(this.timer);
    for (const zone of this.zones) zone.close(this.dead);
    this.end();
  }
}

/** Whether an error is about how the cluster is set up, and not about servers
 * that are down. */
function isWrong(e: unknown): boolean {
  return isStranger(e) || e instanceof IdentityError || e instanceof RangeError;
}

/** Whether enough of the servers of `zone` are up. */
function isThere(zone: Zone, patience: Patience): Promise<boolean> {
  return zone.callUp(patience).then(
    () => true,
    () => false,
  );
}
