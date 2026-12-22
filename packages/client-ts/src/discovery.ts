/**
 * Servers of a cluster that are looked up rather than listed: when to look
 * ({@link Watcher}), and which servers an answer adds to the ring or takes off
 * it ({@link Members}). Where to look is a {@link Discovery}; `dns` of
 * `@oxicache/client/dns` is the built-in one.
 *
 * The Rust client's `src/dns.rs` and `watch` follow the same rules, so that
 * clients of one cluster end up with one ring.
 */
import { parseServer, type Server } from "./ring.js";

/** Where a cluster's servers are looked up, and how its answers are taken. */
export interface Discovery {
  /**
   * The servers there are now, as `host:port`, in any order. Rejecting, or
   * naming none, fails `cluster` the first time and changes nothing later.
   * `signal` is aborted if the cluster is closed meanwhile.
   */
  lookup(signal?: AbortSignal): Promise<readonly string[]>;
  /** Milliseconds between lookups. */
  readonly refreshMs: number;
  /** Scheduled answers in a row that a server has to be missing from before
   * it is taken off the ring. */
  readonly removeAfter: number;
  /** Told of each lookup that failed after the first. */
  readonly onError: (error: unknown) => void;
}

/** The least time between two lookups when failing servers ask for them; a
 * second failure within it waits for its end. */
export const LOOKUP_GAP_MS = 5_000;

/** The longest `setTimeout` waits; past it, it does not wait at all. */
const MAX_TIMEOUT_MS = 2 ** 31 - 1;

/** What an answer changes about the ring. */
export interface Change {
  readonly joined: Server[];
  /** By name. */
  readonly left: Set<string>;
}

/** The servers on the ring, each with the scheduled answers in a row it has
 * been missing from. */
export class Members {
  private readonly missing: Map<string, number>;

  constructor(
    servers: readonly Server[],
    private readonly removeAfter: number,
  ) {
    this.missing = new Map(servers.map((s) => [s.name, 0]));
  }

  /**
   * Take in an answer. Only a `scheduled` one counts against the servers
   * missing from it: failures bring lookups close together, and several in a
   * row would then say no more than one.
   */
  answer(servers: readonly Server[], scheduled: boolean): Change {
    const joined = servers.filter((s) => !this.missing.has(s.name));
    const left = new Set<string>();
    const now = new Set(servers.map((s) => s.name));
    for (const [name, times] of this.missing) {
      if (now.has(name)) this.missing.set(name, 0);
      else if (scheduled) {
        if (times + 1 >= this.removeAfter) {
          this.missing.delete(name);
          left.add(name);
        } else this.missing.set(name, times + 1);
      }
    }
    for (const s of joined) this.missing.set(s.name, 0);
    return { joined, left };
  }
}

/** Look the servers up once: canonical, each once, sorted by name. */
export async function lookup(
  discovery: Discovery,
  signal?: AbortSignal,
): Promise<Server[]> {
  const found = new Map<string, Server>();
  for (const hostPort of await discovery.lookup(signal)) {
    const server = parseServer(hostPort);
    found.set(server.name, server);
  }
  if (found.size === 0) throw new Error("discovery found no servers");
  return [...found.values()].sort((a, b) => (a.name < b.name ? -1 : 1));
}

/** Throws a `RangeError` for numbers that would look up non-stop, or never
 * take a server off the ring. */
export function checkDiscovery(d: Discovery): void {
  if (!(d.refreshMs > 0 && d.refreshMs <= MAX_TIMEOUT_MS)) {
    throw new RangeError(
      `refreshMs must be above 0 and at most ${MAX_TIMEOUT_MS}, got ${d.refreshMs}`,
    );
  }
  if (!Number.isInteger(d.removeAfter) || d.removeAfter < 1) {
    throw new RangeError(
      `removeAfter must be a whole number of at least 1, got ${d.removeAfter}`,
    );
  }
}

/**
 * Looks the servers up again `refreshMs` after the last scheduled lookup, and
 * sooner when {@link hurry} asks, and hands on what changed. One lookup at a
 * time, until {@link stop}.
 */
export class Watcher {
  private readonly members: Members;
  private timer: ReturnType<typeof setTimeout> | undefined;
  /** Cancels the lookup under way. */
  private abort: AbortController | null = null;
  /** When the last lookup ended, and when the next scheduled one is, by
   * `performance.now()`: the wall clock may be set back. */
  private last = performance.now();
  private due: number;
  private busy: boolean = false;
  private hurried: boolean = false;
  private stopped: boolean = false;

  constructor(
    private readonly discovery: Discovery,
    servers: readonly Server[],
    private readonly apply: (change: Change) => Promise<void>,
  ) {
    this.members = new Members(servers, discovery.removeAfter);
    this.due = this.last + discovery.refreshMs;
    this.plan();
  }

  /** A server failed: look now, or once {@link LOOKUP_GAP_MS} is over. */
  hurry(): void {
    if (this.hurried) return;
    this.hurried = true;
    if (!this.busy) this.plan();
  }

  stop(): void {
    this.stopped = true;
    clearTimeout(this.timer);
    this.abort?.abort();
  }

  /** An `onError` that throws must not end the process over a lookup. */
  private report(e: unknown): void {
    try {
      this.discovery.onError(e);
    } catch (thrown) {
      console.warn("oxicache: onError of a discovery threw:", thrown);
    }
  }

  private plan(): void {
    clearTimeout(this.timer);
    if (this.stopped) return;
    const soon = this.hurried ? this.last + LOOKUP_GAP_MS : this.due;
    const scheduled = this.due <= soon;
    this.timer = setTimeout(
      () => this.look(scheduled),
      Math.max(0, Math.min(soon, this.due) - performance.now()),
    );
    // Watching is no reason for the process to stay. Where timers are numbers
    // there is no process to keep.
    (this.timer as { unref?: () => void }).unref?.();
  }

  private async look(scheduled: boolean): Promise<void> {
    this.busy = true;
    this.hurried = false;
    this.abort = new AbortController();
    try {
      const servers = await lookup(this.discovery, this.abort.signal);
      if (this.stopped) return;
      const change = this.members.answer(servers, scheduled);
      if (change.joined.length > 0 || change.left.size > 0)
        await this.apply(change);
    } catch (e) {
      if (!this.stopped) this.report(e);
    } finally {
      this.busy = false;
      this.last = performance.now();
      if (scheduled) this.due = this.last + this.discovery.refreshMs;
      this.plan();
    }
  }
}
