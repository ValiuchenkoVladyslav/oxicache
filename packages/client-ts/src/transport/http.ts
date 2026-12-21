/**
 * HTTP transport: one `fetch` per request, the frame body as the request
 * body, the op as the path. Runs anywhere `fetch` does (Bun, Node 22+, edge
 * runtimes, lambdas); nothing here touches a socket API.
 */
import {
  ClosedError,
  StatusError,
  type TlsOptions,
  type Transport,
} from "../transport.js";
import {
  encodePingFrame,
  HEADER_LEN,
  Op,
  type Reply,
  Status,
} from "../wire.js";

export interface HttpOptions {
  /** Base URL of the server's HTTP listener, e.g. `http://127.0.0.1:4434`. */
  url: string | URL;
  /**
   * Shared secret, sent as `Authorization: Bearer <token>` on every request,
   * the token as UTF-8 bytes as over TCP. One with a NUL, CR or LF, with
   * leading or trailing whitespace, or with a lone surrogate throws a
   * RangeError.
   */
  token: string;
  /** `fetch` to use instead of the global one (custom agents, tests). */
  fetch?: Fetch;
  /**
   * TLS settings for an `https://` URL, passed as `fetch`'s `tls` option.
   * Only Bun honours it; elsewhere trust a private CA via the runtime
   * (`NODE_EXTRA_CA_CERTS`) or a custom `fetch`. A publicly trusted
   * certificate needs nothing here.
   */
  tls?: TlsOptions;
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
};

/** HTTP status codes the server uses for each frame status. */
const STATUS: Readonly<Record<number, Status>> = {
  400: Status.BadRequest,
  401: Status.Unauthorized,
  404: Status.UnknownOp,
  405: Status.UnknownOp,
  413: Status.TooLarge,
};

const utf8 = new TextDecoder();
const utf8e = new TextEncoder();
const TRAILING_SLASHES = /\/+$/;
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

class HttpTransport implements Transport {
  private readonly base: string;
  private readonly fetch: Fetch;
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
    this.base = String(opts.url).replace(TRAILING_SLASHES, "");
    this.fetch = opts.fetch ?? globalThis.fetch;
    // No content type: neither side looks at one.
    this.init = {
      method: "POST",
      headers: { authorization: bearer(opts.token) },
      ...(opts.tls && { tls: opts.tls }),
    };
  }

  async request(frame: Uint8Array): Promise<Reply> {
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
    try {
      res = await this.fetch(this.base + PATH[op], this.init);
      body = new Uint8Array(await res.arrayBuffer());
    } catch (e) {
      if (this.closed) throw new ClosedError(e);
      throw e;
    } finally {
      this.inFlight.delete(abort);
    }
    // Closed meanwhile, by a `fetch` that does not honour the signal.
    if (this.closed) throw this.closed;
    // A LEASEGET's two other answers: the lease won, or a wait.
    if (res.status === 202) return { status: Status.Lease, body };
    if (res.status === 409) return { status: Status.Retry, body };
    if (res.ok) return { status: Status.Ok, body };
    // An empty 404 is the key's absence; an unknown path's 404 has a message.
    if (res.status === 404 && body.length === 0)
      return { status: Status.NotFound, body };
    const status = STATUS[res.status];
    const message = utf8.decode(body);
    if (status === undefined)
      throw new Error(`server returned HTTP ${res.status}: ${message}`);
    throw new StatusError(status, message);
  }

  async ping(): Promise<void> {
    await this.request(encodePingFrame());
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
