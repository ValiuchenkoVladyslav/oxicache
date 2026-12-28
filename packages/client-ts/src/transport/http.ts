/**
 * HTTP transport: one `fetch` per request, the frame body as the request
 * body, the op as the path. Runs anywhere `fetch` does (Bun, Node 22+, edge
 * runtimes, lambdas); nothing here touches a socket API.
 */
import { joinAddr } from "../addr.js";
import {
  ClosedError,
  deadline,
  IdentityError,
  isAnswer,
  isSame,
  MovedError,
  SILENCE_MS,
  StatusError,
  type TlsOptions,
  type Transport,
  timedOut,
  timeToSend,
} from "../transport.js";
import {
  encodePingFrame,
  HEADER_LEN,
  type Identity,
  isLabel,
  Op,
  type Reply,
  type ServerId,
  Status,
} from "../wire.js";

export interface HttpOptions {
  /**
   * The host of the server's HTTP listener: a name, an IPv4 address, or an
   * IPv6 address without brackets. A `RangeError` for what cannot be one.
   */
  host: string;
  /** The HTTP listener's port (its `--http-addr`), 0 to 65535. */
  port: number;
  /**
   * Shared secret, sent as `Authorization: Bearer <token>` on every request,
   * the token as UTF-8 bytes as over TCP. One with a NUL, CR or LF, with
   * leading or trailing whitespace, or with a lone surrogate throws a
   * RangeError.
   */
  token: string;
  /**
   * Milliseconds the server may take to answer, or to go on with its answer,
   * before the call fails with `ETIMEDOUT`: `fetch` waits minutes for a machine
   * that is gone without a word. A large value is given a second more for each
   * 128 KiB, both ways. The request may still have been applied. Must be
   * positive; defaults to `SILENCE_MS` (5 s).
   */
  silenceMs?: number;
  /** `fetch` to use instead of the global one (custom agents, tests). */
  fetch?: Fetch;
  /**
   * Speak HTTPS, for a server started with `OXICACHE_TLS_CERT`. `true` trusts
   * what the runtime trusts; an object is passed as `fetch`'s `tls` option (a
   * private CA, another name), which only Bun honours: elsewhere trust a
   * private CA via the runtime (`NODE_EXTRA_CA_CERTS`) or a custom `fetch`.
   */
  tls?: boolean | TlsOptions;
}

/**
 * The part of `fetch` the transport uses. The transport reuses one `init`
 * object across calls (only `body` changes), so a custom `fetch` must read
 * `init` before its first `await`, as real `fetch` does.
 */
export type Fetch = (
  url: string,
  init: RequestInit & { tls?: TlsOptions },
) => Promise<Response>;

const PATH: Readonly<Record<Op, string>> = {
  [Op.Get]: "/get",
  [Op.Set]: "/set",
  [Op.Del]: "/del",
  [Op.Auth]: "",
  [Op.Ping]: "/ping",
  [Op.Batch]: "/batch",
  [Op.SetEx]: "/setex",
  [Op.SetXf]: "/setxf",
  [Op.GetDel]: "/getdel",
  [Op.LeaseGet]: "/leaseget",
  [Op.LeaseSet]: "/leaseset",
  [Op.Add]: "/add",
  [Op.Expire]: "/expire",
  [Op.Persist]: "/persist",
  [Op.Ttl]: "/ttl",
  [Op.Take]: "/take",
  [Op.Incr]: "/incr",
  [Op.Decr]: "/decr",
};

/** The frame status of each HTTP status code the server uses, but for 200 and
 * the 404 of a missing key. */
const STATUS: Readonly<Record<number, Status>> = {
  // A LEASEGET's two other answers: the lease won, or a wait.
  202: Status.Lease,
  409: Status.Retry,
  // An ADD's other answer: the key is cached.
  412: Status.Exists,
  400: Status.BadRequest,
  401: Status.Unauthorized,
  404: Status.UnknownOp,
  405: Status.UnknownOp,
  413: Status.TooLarge,
};

const utf8 = new TextDecoder();
const utf8e = new TextEncoder();
/** What a header value cannot carry, or `fetch` would trim off. */
const UNSENDABLE = /[\0\r\n]|^[ \t]|[ \t]$/;

/**
 * `Bearer <token>` with the token as its UTF-8 bytes, the bytes TCP's AUTH
 * carries and the server compares. A header value is a byte string: `fetch`
 * sends each character below 256 as that one byte (and refuses any above),
 * so the UTF-8 bytes go in one character each. Throws a RangeError for a
 * token no header can carry intact.
 */
function bearer(token: string): string {
  if (UNSENDABLE.test(token) || !token.isWellFormed()) {
    throw new RangeError(
      "token cannot travel in an HTTP header: it has a NUL, CR or LF, leading or trailing whitespace, or a lone surrogate",
    );
  }
  let latin1 = "";
  for (const b of utf8e.encode(token)) latin1 += String.fromCharCode(b);
  return `Bearer ${latin1}`;
}

/** The header every response of a server has. */
const SERVER = "oxicache-server";
const IDENTITY =
  /^name=([^;]*); zone=([^;]*); instance=([0-9a-f]{16}); log=([01])$/;

/** Who a response says the server is; `null` if it does not. */
function identityOf(res: Response): Identity | null {
  const [, name, zone, instance, log] =
    IDENTITY.exec(res.headers.get(SERVER) ?? "") ?? [];
  return name !== undefined &&
    zone !== undefined &&
    instance !== undefined &&
    isLabel(name) &&
    isLabel(zone)
    ? { name, zone, instance, hasLog: log === "1" }
    : null;
}

/** What a response says; an error of its own for one that no server gives. */
function replyOf(res: Response, body: Uint8Array): Reply | StatusError {
  // An empty 404 is the key's absence; an unknown path's 404 has a message.
  if (res.status === 404 && body.length === 0)
    return { status: Status.NotFound, body };
  const status = STATUS[res.status] ?? (res.ok ? Status.Ok : undefined);
  if (status !== undefined && isAnswer(status)) return { status, body };
  const message = utf8.decode(body);
  if (status === undefined)
    throw new Error(`server returned HTTP ${res.status}: ${message}`);
  return new StatusError(status, message);
}

class HttpTransport implements Transport {
  private who: Identity | null = null;
  private readonly base: string;
  private readonly fetch: Fetch;
  private readonly silenceMs: number;
  /** Built once and reused; `request` only swaps the body in. */
  private readonly init: RequestInit & { tls?: TlsOptions };
  private closed: ClosedError | null = null;
  /**
   * One per fetch in flight, aborted by `close`. Not one shared signal:
   * Node's fetch leaves a listener on it per request until garbage
   * collection, thousands at once, which halves throughput and warns.
   */
  private readonly inFlight = new Set<AbortController>();

  constructor(opts: HttpOptions) {
    const addr = joinAddr(opts.host, opts.port);
    this.silenceMs = opts.silenceMs ?? SILENCE_MS;
    if (!(this.silenceMs > 0 && this.silenceMs <= 2147483647)) {
      throw new RangeError(
        `silenceMs must be in 1..2147483647, got ${this.silenceMs}`,
      );
    }
    this.base = `${opts.tls ? "https" : "http"}://${addr}`;
    // Called as a plain function: Workers and browsers refuse the global
    // `fetch` with another `this`, which a call through the field would be.
    this.fetch = opts.fetch ?? ((url, init) => globalThis.fetch(url, init));
    // No content type: neither side looks at one.
    this.init = {
      method: "POST",
      headers: { authorization: bearer(opts.token) },
      ...(typeof opts.tls === "object" && { tls: opts.tls }),
    };
  }

  request(frame: Uint8Array, to?: ServerId): Promise<Reply> {
    return this.send(frame, to, this.silenceMs);
  }

  private async send(
    frame: Uint8Array,
    to: ServerId | undefined,
    silenceMs: number,
  ): Promise<Reply> {
    if (this.closed) throw this.closed;
    // The token travels as a header, so an AUTH frame is a caller bug.
    const op = frame[0] as Op;
    if (op === Op.Auth) {
      throw new Error(
        "AUTH is not a request over HTTP: the token rides as the Authorization header",
      );
    }
    // `fetch` builds the Request synchronously, so reusing `init` is safe
    // across concurrent calls. The cast narrows the generic: the view is over
    // a plain ArrayBuffer.
    this.init.body = frame.subarray(HEADER_LEN) as Uint8Array<ArrayBuffer>;
    const abort = new AbortController();
    this.init.signal = abort.signal;
    this.inFlight.add(abort);
    let res: Response;
    let body: Uint8Array;
    // `fetch` rejects with the reason it is aborted for.
    const within = (bytes: number) => {
      // Past 2^31-1 `setTimeout` does not wait at all.
      const ms = Math.min(silenceMs + timeToSend(bytes), 2147483647);
      return deadline(ms, () => abort.abort(timedOut(this.base, ms)));
    };
    let callOff = within(frame.length);
    try {
      res = await this.fetch(this.base + PATH[op], this.init);
      callOff();
      callOff = within(Number(res.headers.get("content-length")));
      body = new Uint8Array(await res.arrayBuffer());
    } catch (e) {
      if (this.closed) throw new ClosedError(e);
      throw e;
    } finally {
      callOff();
      this.inFlight.delete(abort);
    }
    // Closed meanwhile, by a `fetch` that does not honour the signal.
    if (this.closed) throw this.closed;
    const reply = replyOf(res, body);
    // An answer, or a refusal, of a server that may not be the one asked.
    const who = identityOf(res);
    if (who === null) {
      throw new IdentityError(
        `the server at ${this.base} was refused, as it does not say who it is`,
      );
    }
    this.who = who;
    if (to !== undefined && !isSame(who, to))
      throw new MovedError(
        who,
        to,
        reply instanceof StatusError ? null : reply,
      );
    if (reply instanceof StatusError) throw reply;
    return reply;
  }

  async ping(ms = this.silenceMs): Promise<void> {
    const silenceMs = Math.min(ms, this.silenceMs);
    await this.send(encodePingFrame(), undefined, silenceMs);
  }

  get identity(): Identity | null {
    return this.who;
  }

  get isOpen(): boolean {
    return this.closed === null;
  }

  close(): void {
    if (this.closed) return;
    this.closed = new ClosedError();
    for (const abort of this.inFlight) abort.abort(this.closed);
    this.inFlight.clear();
  }
}

/** A transport that talks to the server's HTTP listener. */
export function http(opts: HttpOptions): Transport {
  return new HttpTransport(opts);
}
