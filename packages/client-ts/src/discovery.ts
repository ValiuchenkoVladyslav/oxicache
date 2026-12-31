/**
 * Servers of a zone that are looked up rather than listed: when to look
 * ({@link Watcher}), and which addresses an answer adds to the zone or takes
 * out of it ({@link Members}). Where to look is a {@link Discovery}; `dns` of
 * `@oxicache/client/dns` is the built-in one.
 *
 * The Rust client's `src/dns.rs` and `watch` follow the same rules, so that
 * clients of one cluster end up with the same servers.
 */
import { type Server, toServer } from "./addr.js";
import { timedOut } from "./transport.js";

/** Where a zone's servers are looked up, and how its answers are taken. */
export interface Discovery {
  /**
   * The addresses of the servers there are now, in any order, each
   * `host:port`. Who they are, they say themselves. Rejecting, or finding none,
   * is for the first time as if they were all down, and changes nothing later.
   * `signal` is aborted if the cluster is closed meanwhile, or if it takes too
   * long.
   */
  lookup(signal?: AbortSignal): Promise<readonly string[]>;
  /** Milliseconds between lookups. */
  readonly refreshMs: number;
  /** Scheduled answers in a row that a server has to be missing from before
   * it is taken for gone. */
  readonly removeAfter: number;
  /** Told of each lookup that failed after the first. */
  readonly onError: (error: unknown) => void;
}

/** The least time between two lookups when failing servers ask for them; a
 * second failure within it waits for its end. */
const LOOKUP_GAP_MS = 5_000;

/** How long a lookup may take while the servers known before are used. */
const LOOKUP_MS = 30_000;

/** The longest `setTimeout` waits; past it, it does not wait at all. */
export const MAX_TIMEOUT_MS = 2 ** 31 - 1;

/** Have `timer` be no reason for the process to stay. Where timers are numbers
 * there is no process to keep. */
export function unref(timer: ReturnType<typeof setTimeout>): void {
  (timer as { unref?: () => void }).unref?.();
}

/** What an answer changes. */
export interface Change {
  readonly joined: Server[];
  /** By address. */
  readonly left: Set<string>;
}

/** The addresses in the zone, each with the scheduled answers in a row it
 * has been missing from. */
class Members {
  private readonly known: Map<string, number>;

  constructor(
    servers: readonly Server[],
    private readonly removeAfter: number,
  ) {
    this.known = new Map(servers.map((s) => [s.addr, 0]));
  }

  /**
   * Take in an answer. Only a `scheduled` one counts against the servers
   * missing from it: failures bring lookups close together, and several in a
   * row would then say no more than one.
   */
  answer(servers: readonly Server[], scheduled: boolean): Change {
    const joined = servers.filter((s) => !this.known.has(s.addr));
    const left = new Set<string>();
    const now = new Set(servers.map((s) => s.addr));
    for (const [addr, missed] of this.known) {
      if (!scheduled || now.has(addr)) continue;
      this.known.set(addr, missed + 1);
      if (missed + 1 >= this.removeAfter) {
        this.known.delete(addr);
        left.add(addr);
      }
    }
    for (const addr of now) this.known.set(addr, 0);
    return { joined, left };
  }
}

/** Look the servers up once: checked, each once, sorted by address. Not waited
 * for once it is aborted, as it is after `ms`, whatever the discovery makes of
 * that. */
export async function lookup(
  discovery: Discovery,
  abort: AbortController,
  ms: number,
): Promise<Server[]> {
  const { signal } = abort;
  const found = new Map<string, Server>();
  // First: if it throws, nobody is left to hear that it was aborted.
  const looking = discovery.lookup(signal);
  const aborted = new Promise<never>((_, reject) => {
    signal.addEventListener("abort", () => reject(signal.reason));
  });
  const late = () => abort.abort(timedOut("discovery", ms));
  const timer = setTimeout(late, ms);
  unref(timer);
  const addrs = await Promise.race([looking, aborted]).finally(() =>
    clearTimeout(timer),
  );
  for (const addr of addrs) {
    const server = toServer(addr, null);
    found.set(server.addr, server);
  }
  if (found.size === 0) throw new Error("discovery found no servers");
  return [...found.values()].sort((a, b) => (a.addr < b.addr ? -1 : 1));
}

/** Throws a `RangeError` for numbers that would look up non-stop, or never
 * take a server for gone. */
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
  /** Cancels the lookup under way, if there is one. */
  private abort: AbortController | null = null;
  /** When the last lookup ended, and when the next scheduled one is, by
   * `performance.now()`: the wall clock may be set back. */
  private last = performance.now();
  private due: number;
  private hurried: boolean = false;
  private stopped: boolean = false;

  constructor(
    private readonly discovery: Discovery,
    servers: readonly Server[],
    /** Handed every answer, and what it changes. */
    private readonly apply: (
      servers: readonly Server[],
      change: Change,
    ) => Promise<void>,
  ) {
    this.members = new Members(servers, discovery.removeAfter);
    this.due = this.last + discovery.refreshMs;
    this.plan();
  }

  /** A server failed: look now, or once {@link LOOKUP_GAP_MS} is over. */
  hurry(): void {
    if (this.hurried) return;
    this.hurried = true;
    if (this.abort === null) this.plan();
  }

  /** The lookup before this one failed with `e`: look again soon. */
  failed(e: unknown): void {
    this.report(e);
    this.hurry();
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
    unref(this.timer);
  }

  private async look(scheduled: boolean): Promise<void> {
    this.hurried = false;
    const abort = new AbortController();
    this.abort = abort;
    try {
      const servers = await lookup(this.discovery, abort, LOOKUP_MS);
      if (this.stopped) return;
      await this.apply(servers, this.members.answer(servers, scheduled));
    } catch (e) {
      if (!this.stopped) this.report(e);
    } finally {
      this.abort = null;
      this.last = performance.now();
      if (scheduled) this.due = this.last + this.discovery.refreshMs;
      this.plan();
    }
  }
}
