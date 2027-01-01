import type { Identity, Reply, ServerId } from "./wire.js";
import { Status } from "./wire.js";

/**
 * How to trust a TLS server, for a server started with `OXICACHE_TLS_CERT`.
 * Nothing set means the runtime's trust store and the connection's host.
 */
export interface TlsOptions {
  /** PEM certificate(s) to trust instead of the system roots: a private CA. */
  ca?: string | Uint8Array | Array<string | Uint8Array>;
  /** Name (DNS or IP) to verify the certificate against, if not the host connected to. */
  serverName?: string;
}

/** The server answered with a non-OK status. */
export class StatusError extends Error {
  override name = "StatusError";
  constructor(
    readonly status: Status,
    message: string,
  ) {
    super(`server returned ${Status[status] ?? status}: ${message}`);
  }
}

/** Whether a status is an answer rather than a refusal. */
export function isAnswer(
  status: number,
): status is
  | Status.Ok
  | Status.NotFound
  | Status.Lease
  | Status.Retry
  | Status.Exists {
  return (
    status === Status.Ok ||
    status === Status.NotFound ||
    status === Status.Lease ||
    status === Status.Retry ||
    status === Status.Exists
  );
}

/** The transport is closed (or was closed before a reply arrived). */
export class ClosedError extends Error {
  override name = "ClosedError";
  constructor(cause?: unknown) {
    super("connection closed", cause === undefined ? undefined : { cause });
  }
}

/**
 * A server was refused for who it is: it does not say; another one goes by
 * the same name; or it is not the one it was listed as.
 */
export class IdentityError extends Error {
  override name = "IdentityError";
}

/** The server at an address is `is`, and not the one a request was meant
 * for. If it has done the request all the same, `answer` is what it said. */
export class MovedError extends IdentityError {
  override name = "MovedError";
  constructor(
    readonly is: ServerId,
    meant: ServerId,
    readonly answer: Reply | null = null,
  ) {
    super(
      `the server refused is ${is.name} in zone ${is.zone}, not ${meant.name} in zone ${meant.zone}`,
    );
  }
}

/** Several buckets were to be taken from at once in a cluster that has zones of
 * several servers, and no `route` said which server is to have them. */
export class NoRouteError extends Error {
  override name = "NoRouteError";
  constructor(buckets: number) {
    super(
      `taking from ${buckets} buckets at once in a zone of several servers needs a route`,
    );
  }
}

/** Too few servers are up in every zone; see `Failover.minUp`. */
export class NoZoneError extends Error {
  override name = "NoZoneError";
  constructor() {
    super("no zone of the cluster is up");
  }
}

/** Whether two are one server, as far as its keys go. */
export function isSame(a: ServerId, b: ServerId): boolean {
  return a.name === b.name && a.zone === b.zone;
}

/** LZ4 for values, as {@link Transport.compression} brings it. */
export interface Compression {
  /** An encoded value compressed, or as it is if that is no smaller. */
  compress(value: Uint8Array): Uint8Array;
  /** The encoded value of a stored one that was compressed. */
  decompress(stored: Uint8Array): Uint8Array;
}

/**
 * Carries request frames to a server and brings response bodies back.
 * `@oxicache/client/transport/tcp` (`node:net` sockets, pipelined) and
 * `@oxicache/client/transport/http` (`fetch`) are the built-in ones; anything
 * with this shape can be what a cluster's `open` returns.
 */
export interface Transport {
  /**
   * Send one complete request frame (`u8 op, u32 len, body`) and resolve
   * with the response: its status (`Ok` or `NotFound`, for a LEASEGET
   * also `Lease` or `Retry`, for an ADD `Exists`: the answers) and body. A
   * refusal rejects with `StatusError`, and a closed transport with
   * `ClosedError`. One that lost its connection makes a new one for the next
   * request: a cluster keeps what `open` returned for as long as it uses the
   * server.
   *
   * With `to`, only that server may answer: if another one is at the address,
   * it rejects with `MovedError`, before the request is sent if the transport
   * knows by then, and else with the answer in it. A server that does not say who it is rejects with
   * `IdentityError`.
   */
  request(frame: Uint8Array, to?: ServerId): Promise<Reply>;
  /** Who the server said it is, the last time it did; `null` if it has not
   * answered yet. */
  readonly identity: Identity | null;
  /**
   * Round-trip an empty request; resolves once the server has answered. Nobody
   * waits longer than `ms` for it, if given: a transport where each request is
   * its own (`http`) should give it up then.
   */
  ping(ms?: number): Promise<void>;
  /**
   * Optional: connections lost plus connect attempts failed so far, bumped
   * before the calls that failed with it are rejected. A cluster counts a
   * server's failures by it, so that the calls one lost connection fails are
   * one failure, not one each. Left out, every failed request is a failure
   * of its own, which is right for a transport where each request is its own
   * attempt (`http`).
   */
  readonly setbacks?: number;
  /**
   * Optional: LZ4 for values, where the runtime has it (`tcp`). When to
   * compress is the cluster's `compressAbove`. Left out, as by `http`, a
   * value another client compressed is logged as an error and read as a miss,
   * but for a `getdel`, which fails.
   */
  readonly compression?: Compression | undefined;
  /** Release the transport; in-flight and later requests reject with `ClosedError`. */
  close(): void;
}

/**
 * How long a transport waits by default for a server that says nothing, before
 * it takes it for gone.
 */
export const SILENCE_MS = 5_000;

/** The longest `setTimeout` waits; past it, it does not wait at all. */
export const MAX_TIMEOUT_MS = 2 ** 31 - 1;

/** Throws a `RangeError` if `ms`, the option `name`, is no time to set a timer
 * for. */
export function checkTimeout(name: string, ms: number): void {
  if (!(ms > 0 && ms <= MAX_TIMEOUT_MS)) {
    throw new RangeError(`${name} must be in 1..${MAX_TIMEOUT_MS}, got ${ms}`);
  }
}

/** The slowest link a request is given the time for, in bytes a second. */
const SLOWEST = 128 * 1024;

/** How long `bytes` may take on their way, in milliseconds. */
export function timeToSend(bytes: number): number {
  return (bytes / SLOWEST) * 1_000;
}

/**
 * Call `late` in `ms`, unless what this returns is called before. In two steps:
 * once a process that was busy for that long goes on, its timers come before
 * the answers that are there by now.
 */
export function deadline(ms: number, late: () => void): () => void {
  const last = ms / 4;
  let timer = setTimeout(() => {
    timer = setTimeout(late, last);
  }, ms - last);
  return () => clearTimeout(timer);
}

/** What `who` fails with that took more than `ms`. */
export function timedOut(who: string, ms: number): Error {
  const err = new Error(`${who} said nothing for ${Math.round(ms)} ms`);
  return Object.assign(err, { code: "ETIMEDOUT" });
}
