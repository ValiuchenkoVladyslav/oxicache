/**
 * The server at one address: its connection, and what the {@link Failover}
 * policy makes of how that goes.
 *
 * The Rust client's `src/node.rs` is the same.
 */
import type { Server } from "./addr.js";
import {
  ClosedError,
  IdentityError,
  isSame,
  MovedError,
  StatusError,
  type Transport,
} from "./transport.js";
import { type Identity, type ServerId, Status } from "./wire.js";

/**
 * What a cluster does with a server it cannot reach, and with a zone that has
 * lost too many of them.
 *
 * A server is dropped after `failures` connection failures in a row, or one that
 * was refused, as nothing listens there then. No request goes to it from then on:
 * its keys are taken over by the other servers of its zone, as memcached clients
 * that eject hosts have them do. It is sent a ping every `retryMs`, and used again
 * once it answers.
 *
 * A zone is up while `minUp` of its servers are. When the one the client uses goes
 * down, the client tries the others at once; see `ClusterOptions.zones`.
 *
 * A failure is a lost connection or a failed connect attempt, however many calls
 * it fails, for a transport that counts them (`Transport.setbacks`, as `tcp`
 * does); for one that does not, each failed call is one.
 *
 * A server that calls wait on and that says nothing for the transport's
 * `silenceMs` (5 s) has failed too: a machine that lost its power or its
 * network does not hang up. Racing a call against a timer of your own abandons
 * it, but its request is still out and may still be applied, and the server
 * stays in the ring.
 *
 * Pass `failover: null` to never drop a server, nor leave the home zone, and see
 * the error instead.
 */
export interface Failover {
  /** Connection failures in a row before the server is dropped; a refused
   * connection is enough by itself. */
  readonly failures: number;
  /** How long after a dropped server was last tried it is sent a ping, in
   * milliseconds. While no zone is up all of them are tried this often. */
  readonly retryMs: number;
  /**
   * How many servers of a zone have to be up for the zone to be; all of them if
   * it has fewer. The last servers of a failing zone get all its load, so a zone
   * whose servers cannot carry that needs more than one. With as many as a zone
   * has, it is down whenever one of its servers restarts.
   */
  readonly minUp: number;
  /**
   * How long half of the home zone's servers have to have been up before a client
   * that went to another zone returns, in milliseconds, for the first one back not
   * to be flooded. They are pinged every `retryMs`, and it is one of those answers
   * that brings the client home.
   */
  readonly homeAfterMs: number;
}

/** Two failures in a row, a ping every 15 s, a zone that is up while any of its
 * servers is, and home again once half of it was up for 30 s. */
export const DEFAULT_FAILOVER: Failover = {
  failures: 2,
  retryMs: 15_000,
  minUp: 1,
  homeAfterMs: 30_000,
};

/** How long a server may take to answer a ping before the others go on without
 * it. */
export const JOIN_TIMEOUT_MS = 2_000;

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
export function isRefused(e: unknown): boolean {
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
  /** When it was last put back, by `performance.now()`; `null` if it never was
   * dropped. */
  private since: number | null = null;
  /** Requests under way. */
  private active = 0;
  /** Off the ring: closed once nothing is under way. */
  private leaving: (() => void) | null = null;

  /** Who the server said it is, the last time it did. */
  private said: Identity | null = null;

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
    await t.ping(ms);
    this.check(t.identity);
  }

  /** Whether a server that answered can be used: it `is` who it says. */
  private check(is: Identity | null): void {
    const { given, addr } = this.server;
    if (is === null)
      throw new IdentityError(`the server at ${addr} does not say who it is`);
    if (given !== null && !isSame(is, given)) throw new MovedError(is, given);
  }

  /**
   * Have it ready for requests. One that is given with its name has its place
   * already, and where there is no connection to make (`http`) nothing is left to
   * ask: a client that lives for one request would wait for servers it has no use
   * for. Each answer says who it is from.
   */
  async ready(): Promise<void> {
    const t = await this.connect();
    if (t.identity !== null) this.check(t.identity);
    else if (this.server.given === null) await this.ping();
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

  /** The server answered something: it is up and past failures are forgiven.
   * Whether it was down. */
  answered(): boolean {
    this.failures = 0;
    if (this.isUp) return false;
    this.isUp = true;
    this.since = performance.now();
    return true;
  }

  /** Whether it is up and was not down in the last `ms`. */
  isUpFor(ms: number): boolean {
    return (
      this.isUp && (this.since === null || performance.now() - this.since >= ms)
    );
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

  /** The server was down when it was tried: it starts dropped rather than costing
   * the first keys that hash to it a failure. */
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
