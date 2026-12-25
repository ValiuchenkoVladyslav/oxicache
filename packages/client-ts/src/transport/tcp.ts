/**
 * TCP transport on `node:net` (`node:tls` with `tls`), for Node and Bun: one
 * socket, or a Unix socket to a server on the same machine, requests pipelined
 * onto it. Calls issued in the same tick, or in the
 * microtasks after it, go out in one write; responses are matched to callers
 * in order. After `keepaliveMs` without a write the transport pings, so the
 * server's idle timeout never closes it. A connection that calls wait on and that brings
 * nothing for `silenceMs` is taken for lost: a machine that lost its power or
 * its network does not hang up.
 *
 * A lost connection is reconnected lazily by the next call, which
 * re-authenticates and re-issues the in-flight calls once: every call not yet
 * written, and the reads (get, ttl, ping) that were. A set, add, del, getdel,
 * expire, persist, incr, decr or batch that may
 * have reached the server rejects with `ClosedError` instead, since repeating
 * it could change its answer (a del would report the key absent) or undo a
 * newer write. Failed attempts back off from `BACKOFF_MIN_MS` to
 * `BACKOFF_MAX_MS`; a connect that takes longer than `connectTimeoutMs` is a
 * failed attempt. A refused token or a server that does not speak the
 * protocol is permanent: every later call rejects with that error, as after
 * `close()`. A server that does not say who it is, or is another than the one
 * a call is for, is refused without being sent the call. Status and encoding errors fail only their call.
 */
import { isIP, connect as netConnect, type Socket } from "node:net";
import { checkServerIdentity, connect as tlsConnect } from "node:tls";
import { isPath, pathOrAddr } from "../addr.js";
import { lz4 } from "../lz4.js";
import {
  ClosedError,
  type Compression,
  deadline,
  IdentityError,
  isAnswer,
  isSame,
  isTimeout,
  MovedError,
  SILENCE_MS,
  StatusError,
  type TlsOptions,
  type Transport,
  timedOut,
  timeToSend,
} from "../transport.js";
import {
  type Bin,
  DecodeError,
  decodeIdentity,
  encodePingFrame,
  encodeRawFrame,
  FrameReader,
  type Identity,
  KEEPALIVE_MS,
  Op,
  type Reply,
  type ServerId,
  Status,
  toBytes,
} from "../wire.js";

export interface TcpOptions {
  /**
   * The server's host: a name, an IPv4 address, or an IPv6 address without
   * brackets. Or the absolute path of the server's Unix socket
   * (`--unix-socket`), which is served without TLS. A `RangeError` for what
   * cannot be one.
   */
  host: string;
  /** The server's port, 0 to 65535; not looked at for a Unix socket. */
  port: number;
  /** Shared secret; AUTH is sent before `tcp` resolves and a refusal rejects it. */
  token: Bin;
  /**
   * Milliseconds without a write before a PING, so the server's idle timeout
   * (300 s by default) never closes a quiet connection. Must be positive;
   * defaults to `KEEPALIVE_MS` (100 s).
   */
  keepaliveMs?: number;
  /**
   * Milliseconds the TCP connect (and TLS handshake) may take before the
   * attempt fails with `ETIMEDOUT`, so a host that drops packets fails the
   * call rather than holding it forever. A timed-out reconnect backs off like
   * any other failed attempt. AUTH is not under it, but under `silenceMs`,
   * like any call. Must be positive; defaults to `CONNECT_TIMEOUT_MS` (5 s).
   */
  connectTimeoutMs?: number;
  /**
   * Take the connection for lost when calls wait on it and it brings nothing
   * for this many milliseconds, so that the calls to a server that is gone
   * without a word fail and go elsewhere. A large request is given a second
   * more for each 128 KiB, to get there on a slow link. Not a timeout for
   * calls: one answered late because others are answered before it is not cut
   * short. Must be positive; defaults to `SILENCE_MS` (5 s).
   */
  silenceMs?: number;
  /**
   * Speak TLS, for a server started with `OXICACHE_TLS_CERT`. `true` trusts
   * the system roots and checks the certificate against `host`; an object
   * sets a private CA (`ca`) or another name (`serverName`). Every reconnect
   * repeats the handshake.
   */
  tls?: boolean | TlsOptions;
}

/** How long a connect (and TLS handshake) may take by default. */
export const CONNECT_TIMEOUT_MS = 5_000;

/** How often in `silenceMs` a link looks whether it heard anything. */
const LOOKS = 4;

/** Wait before the second reconnect attempt in a row; the first is immediate. */
export const BACKOFF_MIN_MS = 100;
/** Every failed attempt doubles the wait, up to this. */
export const BACKOFF_MAX_MS = 5_000;

/** How long a server may take to hang up too once this side has. */
const HANG_UP_MS = 1_000;

interface Pending {
  /** Kept until the reply arrives, so a lost connection can re-issue it. */
  frame: Uint8Array;
  resolve: (reply: Reply) => void;
  reject: (err: Error) => void;
  /**
   * Whether a lost connection re-issues this call; at most once, and never
   * for a heartbeat (nobody waits on it) or AUTH (it belongs to its link).
   */
  retry: boolean;
  /** The server it is meant for, if not whichever is there. */
  to?: ServerId | undefined;
  /** Whether it is not to wait a second time for a server that says nothing. */
  once?: boolean;
}

const utf8 = new TextDecoder();

/** For heartbeats: a dead connection is reported by the next call. */
const ignore = () => {
  // nothing to do
};

/** A connected socket, and the one that TCP is spoken on: itself without TLS,
 * none for a Unix socket. */
interface Line {
  socket: Socket;
  raw: Socket | null;
}

/**
 * A connected socket: plain, or with the TLS handshake done and the
 * certificate checked. Rejects with the socket's error (`ECONNREFUSED`, a
 * refused certificate) if it never gets there, or with `ETIMEDOUT` if it
 * takes longer than `timeoutMs`. `track` is handed the socket as soon as it
 * exists, so that it can be destroyed before then.
 */
function open(
  host: string,
  port: number,
  tls: TlsOptions | null,
  timeoutMs: number,
  track: (socket: Socket) => void,
): Promise<Line> {
  return new Promise((resolve, reject) => {
    const isUnix = isPath(host);
    const raw = netConnect(isUnix ? { path: host } : { host, port }, () => {
      if (tls === null) return connected();
      try {
        secure(tls);
      } catch (e) {
        // A CA that cannot be read.
        failed(e);
        raw.destroy();
      }
    });
    let socket = raw;
    const callOff = deadline(timeoutMs, () => {
      const err = new Error(
        `connect to ${pathOrAddr(host, port)} timed out after ${timeoutMs} ms`,
      );
      socket.destroy(Object.assign(err, { code: "ETIMEDOUT" }));
    });
    function connected() {
      callOff();
      resolve({ socket, raw: isUnix ? null : raw });
    }
    // Until it is open the socket has no link to report to.
    const failed = (err?: unknown) => {
      callOff();
      reject(err instanceof Error ? err : new ClosedError(err));
    };
    const watch = () => {
      track(socket);
      socket.once("error", failed);
      socket.once("close", failed);
    };
    // On a socket of its own: Node resets no TLS socket (see `Link.look`).
    function secure(tls: TlsOptions) {
      // SNI cannot carry an IP, so an IP name is only checked, not sent.
      const name = tls.serverName ?? host;
      // node:tls takes PEM as text or a Buffer, not a bare Uint8Array.
      const pem = (c: string | Uint8Array) =>
        typeof c === "string" ? c : Buffer.from(c);
      socket = tlsConnect(
        {
          socket: raw,
          ...(tls.ca !== undefined && {
            ca: Array.isArray(tls.ca) ? tls.ca.map(pem) : pem(tls.ca),
          }),
          ...(!isIP(name) && { servername: name }),
          checkServerIdentity: (_host, cert) => checkServerIdentity(name, cert),
        },
        connected,
      );
      watch();
    }
    if (!isUnix) raw.setNoDelay(true);
    watch();
  });
}

/** Who the server at `addr` says it is in its answer to AUTH. */
function known(body: Uint8Array, addr: string): Identity {
  try {
    return decodeIdentity(body);
  } catch (e) {
    throw new IdentityError(
      `the server at ${addr} was refused, as it does not say who it is`,
      { cause: e },
    );
  }
}

/** What {@link TcpOptions} come to: every default filled in. */
interface Settings {
  host: string;
  port: number;
  tls: TlsOptions | null;
  token: Uint8Array;
  keepaliveMs: number;
  connectTimeoutMs: number;
  silenceMs: number;
}

/**
 * One live socket with its in-order pending queue, write coalescing and
 * heartbeat. When lost, it hands its waiting calls back to its owner.
 */
class Link {
  private readonly pending: Pending[] = [];
  private head = 0;
  private outbox: Uint8Array[] = [];
  private outboxBytes = 0;
  private flushScheduled: boolean = false;
  private lost: ClosedError | null = null;
  private readonly reader: FrameReader;
  private readonly keepaliveMs: number;
  private keepalive: ReturnType<typeof setTimeout> | undefined;
  private lastWrite = 0;
  private readonly silenceMs: number;
  /** Runs while a call waits. */
  private clock: ReturnType<typeof setTimeout> | undefined;
  /** Whether anything was read since the clock was last looked at. */
  private heard: boolean = false;
  /** Looks in a row that found a call waiting and nothing read. */
  private quiet = 0;
  private socket!: Socket;
  private raw!: Socket | null;
  /** Who answered AUTH. */
  identity!: Identity;

  // Explicit rather than a field initialiser: Bun's coverage counts a
  // synthesised constructor as a function it never sees run.
  private constructor(
    private readonly owner: TcpTransport,
    s: Settings,
  ) {
    this.reader = new FrameReader();
    this.keepaliveMs = s.keepaliveMs;
    this.silenceMs = s.silenceMs;
  }

  /** Connect and authenticate; the link is usable when this resolves. */
  static async open(
    owner: TcpTransport,
    s: Settings,
    track: (socket: Socket) => void,
  ): Promise<Link> {
    const link = new Link(owner, s);
    const { host, port, tls, connectTimeoutMs } = s;
    const line = await open(host, port, tls, connectTimeoutMs, track);
    const { socket } = line;
    link.socket = socket;
    link.raw = line.raw;
    socket.removeAllListeners("error").removeAllListeners("close");
    socket.on("data", (chunk: Uint8Array) => link.onData(chunk));
    // Any way the socket goes away ends with the same bookkeeping.
    const gone = (err?: unknown) => link.lose(err);
    socket.on("error", gone);
    socket.on("close", gone);
    socket.on("end", gone);
    try {
      const { body } = await link.call(encodeRawFrame(Op.Auth, s.token), false);
      link.identity = known(body, pathOrAddr(host, port));
    } catch (e) {
      link.discard();
      throw e;
    }
    return link;
  }

  /** Queue one frame; `retry` says whether a lost connection re-issues it. */
  call(frame: Uint8Array, retry: boolean): Promise<Reply> {
    return new Promise((resolve, reject) => {
      this.send({ frame, resolve, reject, retry });
    });
  }

  /**
   * `nextTick` runs once no microtask is left, so one write carries every
   * call the last read led to, however many awaits its caller goes through
   * first. A microtask of its own would run between them.
   */
  send(p: Pending): void {
    this.pending.push(p);
    this.outbox.push(p.frame);
    this.outboxBytes += p.frame.length;
    if (!this.flushScheduled) {
      this.flushScheduled = true;
      process.nextTick(() => {
        this.flushScheduled = false;
        this.flush();
      });
    }
  }

  /**
   * Hang up on purpose: the transport is closing, or this link is surplus.
   * A server that is stuck never hangs up in turn: its socket is destroyed
   * after `HANG_UP_MS`, and does not keep the process alive until then.
   */
  discard(): void {
    const { socket } = this;
    const timer = setTimeout(() => socket.destroy(), HANG_UP_MS);
    timer.unref();
    socket.once("close", () => clearTimeout(timer));
    socket.end();
    socket.unref();
    this.lose();
  }

  /** Write what is queued as one write; the socket buffers what the kernel defers. */
  private flush(): void {
    if (this.lost || this.outbox.length === 0) return;
    let data: Uint8Array;
    if (this.outbox.length === 1) {
      // biome-ignore lint/style/noNonNullAssertion: length === 1 was just checked
      data = this.outbox[0]!;
    } else {
      data = new Uint8Array(this.outboxBytes);
      let pos = 0;
      for (const f of this.outbox) {
        data.set(f, pos);
        pos += f.length;
      }
    }
    this.outbox = [];
    this.outboxBytes = 0;
    this.socket.write(data);
    this.armKeepalive();
    this.clock ??= this.look();
  }

  /**
   * Look in a while whether the oldest call was left without a sign of life.
   * One timer that runs on while calls wait, instead of one for each. What
   * was sent right before the first look is given one look more.
   */
  private look(): ReturnType<typeof setTimeout> {
    const ms = Math.max(1, Math.ceil(this.silenceMs / LOOKS));
    return setTimeout(() => {
      // Not after every large answer, as the next one may be large too.
      this.reader.trim();
      const oldest = this.pending[this.head];
      if (oldest === undefined) {
        this.clock = undefined;
        this.heard = false;
        this.quiet = 0;
        return;
      }
      this.quiet = this.heard ? 0 : this.quiet + 1;
      this.heard = false;
      // In whole seconds: a fraction would cost one look more.
      const more = Math.floor(timeToSend(oldest.frame.length) / 1_000) * 1_000;
      const limit = this.silenceMs + more;
      if ((this.quiet - 1) * ms < limit) {
        this.clock = this.look();
        return;
      }
      // Reset, not closed: the kernel would go on sending what it still has
      // for minutes, and a write that failed here would undo a later one once
      // the network is back. Node throws for a Unix socket, which has neither.
      this.raw?.resetAndDestroy();
      this.socket.destroy();
      this.lose(timedOut("the server", limit));
    }, ms);
  }

  /**
   * Restart the idle clock. One timer checks `lastWrite` when it fires,
   * instead of clearTimeout/setTimeout on every flush; it is unref'd so a
   * forgotten client does not keep the process alive. The PING is queued like
   * any call and never retried: a heartbeat must not be what reconnects.
   */
  private armKeepalive(): void {
    this.lastWrite = performance.now();
    this.keepalive ??= this.keepaliveTimer(this.keepaliveMs);
  }

  private keepaliveTimer(ms: number): ReturnType<typeof setTimeout> {
    const t = setTimeout(() => {
      const left = this.lastWrite + this.keepaliveMs - performance.now();
      if (left > 0) {
        this.keepalive = this.keepaliveTimer(left);
      } else {
        this.keepalive = undefined;
        this.call(encodePingFrame(), false).catch(ignore);
      }
    }, ms);
    t.unref();
    return t;
  }

  private onData(chunk: Uint8Array): void {
    if (this.lost) return;
    this.heard = true;
    this.reader.push(chunk);
    try {
      for (let f = this.reader.next(); f !== null; f = this.reader.next()) {
        const status = f.tag;
        // Statuses are dense from Ok: anything past the last is unknown.
        if (status > Status.Exists)
          throw new DecodeError(`invalid status byte ${status}`);
        const p = this.takePending();
        if (p === undefined)
          throw new DecodeError("unsolicited response from server");
        if (isAnswer(status)) {
          p.resolve({ status, body: f.body });
        } else {
          p.reject(new StatusError(status as Status, utf8.decode(f.body)));
        }
      }
    } catch (e) {
      // The stream is desynchronised and this server cannot be trusted again:
      // the transport dies. The oldest caller learns why, the rest get
      // ClosedError.
      const err = e instanceof Error ? e : new Error(String(e));
      this.takePending()?.reject(err);
      this.owner.condemn(new ClosedError(err));
      this.socket.destroy();
      this.lose(err);
    }
  }

  private takePending(): Pending | undefined {
    if (this.head === this.pending.length) return undefined;
    const p = this.pending[this.head++];
    if (this.head === this.pending.length) {
      this.pending.length = 0;
      this.head = 0;
    } else if (this.head > 1024 && this.head * 2 > this.pending.length) {
      this.pending.splice(0, this.head);
      this.head = 0;
    }
    return p;
  }

  /** The connection is gone: stop the heartbeat and hand the waiting calls back. */
  private lose(err?: unknown): void {
    if (this.lost) return;
    this.lost = new ClosedError(err);
    clearTimeout(this.keepalive);
    this.keepalive = undefined;
    clearTimeout(this.clock);
    this.clock = undefined;
    const waiting = this.pending.slice(this.head);
    // The outbox holds the newest calls' frames, never written.
    const written = waiting.length - this.outbox.length;
    this.outbox = [];
    this.outboxBytes = 0;
    this.pending.length = 0;
    this.head = 0;
    this.owner.onLost(this, this.lost, waiting, written);
  }
}

/**
 * The connection supervisor: the current link or the reason there will
 * never be one again, plus the reconnect attempt that calls wait on.
 */
export class TcpTransport implements Transport {
  private link: Link | null = null;
  /** Set once, by `close()` or a fatal error; reported by every later call. */
  private dead: Error | null = null;
  /** The calls that wait for a connection. */
  private readonly line: Pending[] = [];
  /** Ends the backoff wait early; set only while an attempt is in it. */
  private wake: (() => void) | null = null;
  /**
   * The socket being opened, until it is authenticated or has failed;
   * `close()` destroys it, which fails the attempt at once rather than after a
   * connect or AUTH that may take as long as the server likes.
   */
  private connecting: Socket | null = null;
  private backoffMs = BACKOFF_MIN_MS;
  /** By `performance.now()`: the wall clock may be set back. */
  private notBefore = 0;
  private reconnected = 0;
  private setbackCount = 0;
  private who: Identity | null = null;
  /** One connection at a time, and what waits for the next is in line. */
  readonly ordered = true;
  readonly compression: Compression = lz4;

  private constructor(private readonly settings: Settings) {}

  /** See {@link tcp}; `made` is handed the transport before it connects. */
  static async connect(
    opts: TcpOptions,
    made: (t: TcpTransport) => void = ignore,
  ): Promise<TcpTransport> {
    const keepaliveMs = opts.keepaliveMs ?? KEEPALIVE_MS;
    const connectTimeoutMs = opts.connectTimeoutMs ?? CONNECT_TIMEOUT_MS;
    const silenceMs = opts.silenceMs ?? SILENCE_MS;
    // setTimeout clamps anything above 2^31-1 to 1 ms: a ping storm, or no
    // time to connect at all.
    for (const [name, ms] of [
      ["keepaliveMs", keepaliveMs],
      ["connectTimeoutMs", connectTimeoutMs],
      ["silenceMs", silenceMs],
    ] as const) {
      if (!(ms > 0 && ms <= 2147483647)) {
        throw new RangeError(`${name} must be in 1..2147483647, got ${ms}`);
      }
    }
    const { host, port } = opts;
    pathOrAddr(host, port); // refuses a bad one before connecting
    const tls =
      opts.tls === true ? {} : opts.tls === false ? null : (opts.tls ?? null);
    // Not without the TLS that was asked for, though it would work.
    if (tls !== null && isPath(host)) {
      throw new RangeError(`${host}: a unix socket is served without TLS`);
    }
    const t = new TcpTransport({
      host,
      port,
      tls,
      token: toBytes(opts.token),
      keepaliveMs,
      connectTimeoutMs,
      silenceMs,
    });
    made(t);
    await t.open();
    return t;
  }

  /** Whether a connection is up right now; false while one is being re-established. */
  get isOpen(): boolean {
    return this.link !== null;
  }

  get identity(): Identity | null {
    return this.who;
  }

  /** Whether the transport is closed or has failed for good: it will never
   * reconnect, and every call rejects with the same error. */
  get isDead(): boolean {
    return this.dead !== null;
  }

  /** How many times the connection has been re-established. */
  get reconnects(): number {
    return this.reconnected;
  }

  /**
   * Connections lost plus reconnect attempts failed. Bumped before the calls
   * that failed with it are rejected, so each of them reads the count with
   * its own setback in: every call one lost connection (or one failed
   * attempt) fails reads the same number, which is how a cluster tells one
   * failure from many.
   */
  get setbacks(): number {
    return this.setbackCount;
  }

  /** Close for good; every in-flight and later call rejects with ClosedError. */
  close(): void {
    if (this.dead) return;
    this.dead = new ClosedError();
    this.link?.discard();
    this.wake?.();
    this.connecting?.destroy();
  }

  async ping(): Promise<void> {
    await this.request(encodePingFrame());
  }

  request(frame: Uint8Array, to?: ServerId, once = false): Promise<Reply> {
    if (this.dead) return Promise.reject(this.dead);
    return new Promise((resolve, reject) => {
      this.enqueue({ frame, resolve, reject, retry: true, to, once });
    });
  }

  /** Remember a fatal error; the first one stands. */
  condemn(err: Error): void {
    this.dead ??= err;
  }

  /**
   * A link is gone: re-issue its calls on the next link where allowed, reject
   * the rest. The first `written` may have reached the server, so of those
   * only reads are repeated.
   */
  onLost(
    link: Link,
    err: ClosedError,
    waiting: Pending[],
    written: number,
  ): void {
    // A link that never became current (AUTH failed on it) is counted as
    // the failed attempt it belongs to.
    if (link === this.link) {
      this.link = null;
      this.setbackCount++;
    }
    const isSilent = isTimeout(err.cause);
    for (const [i, p] of waiting.entries()) {
      const op = p.frame[0];
      const isRead = op === Op.Get || op === Op.Ttl || op === Op.Ping;
      const isAgain = isRead && !(isSilent && p.once);
      if (p.retry && (i >= written || isAgain)) {
        p.retry = false;
        this.enqueue(p);
      } else {
        p.reject(err);
      }
    }
  }

  /**
   * The hot path is the `send`; everything else is a connection down. While
   * anyone is in line, whoever comes joins the end of it, so that requests go
   * out in the order they were made.
   */
  private enqueue(p: Pending): void {
    if (this.dead) p.reject(this.dead);
    else if (this.link !== null && this.line.length === 0) {
      const { identity } = this.link;
      if (p.to === undefined || isSame(identity, p.to)) this.link.send(p);
      else p.reject(new MovedError(identity, p.to));
    } else {
      this.line.push(p);
      if (this.line.length === 1) this.recover();
    }
  }

  /** Reconnect for those in line, and let them go, or fail them all. */
  private async recover(): Promise<void> {
    try {
      await this.reconnect();
      // The line is empty now, so they go on, or whatever became of the
      // transport by now is what becomes of them.
      for (const p of this.line.splice(0)) this.enqueue(p);
    } catch (e) {
      for (const p of this.line.splice(0)) p.reject(e as Error);
    }
  }

  private async reconnect(): Promise<void> {
    const wait = this.notBefore - performance.now();
    if (wait > 0) await this.backOff(wait);
    if (this.dead) throw this.dead;
    try {
      await this.open();
    } catch (e) {
      this.setbackCount++;
      // A refused token will be refused again; anything else is retried.
      if (e instanceof StatusError && e.status === Status.Unauthorized) {
        this.dead = e;
      } else {
        this.notBefore = performance.now() + this.backoffMs;
        this.backoffMs = Math.min(this.backoffMs * 2, BACKOFF_MAX_MS);
      }
      throw e;
    }
    this.backoffMs = BACKOFF_MIN_MS;
    this.reconnected++;
  }

  /**
   * Sleep `ms`, or less if `close()` comes first: nobody waits on a closed
   * transport. Not unref'd: only a call starts an attempt, so there is always
   * one waiting, and the process must not end under it.
   */
  private backOff(ms: number): Promise<void> {
    return new Promise((resolve) => {
      // Timers drop a fraction, and would end the wait before its time.
      const timer = setTimeout(() => this.wake?.(), Math.ceil(ms));
      this.wake = () => {
        clearTimeout(timer);
        this.wake = null;
        resolve();
      };
    });
  }

  /** Connect, and have the new link for the current one. */
  private async open(): Promise<void> {
    let link: Link;
    try {
      link = await Link.open(this, this.settings, (s) => {
        this.connecting = s;
      });
    } catch (e) {
      // The socket destroyed by `close()`: the callers learn it is closed.
      throw this.dead && e instanceof ClosedError ? this.dead : e;
    } finally {
      this.connecting = null;
    }
    if (this.dead) {
      // Closed while connecting: nobody wants this link.
      link.discard();
      throw this.dead;
    }
    this.link = link;
    this.who = link.identity;
  }
}

/**
 * Open a connection to the server's TCP listener or Unix socket; resolves once it is
 * authenticated. `close()` on what this returns gives that up, and it rejects
 * with `ClosedError`: a cluster that is closed meanwhile does so.
 */
export function tcp(
  opts: TcpOptions,
): Promise<TcpTransport> & { close(): void } {
  let transport: TcpTransport | undefined;
  const opening = TcpTransport.connect(opts, (t) => {
    transport = t;
  });
  return Object.assign(opening, { close: () => transport?.close() });
}
