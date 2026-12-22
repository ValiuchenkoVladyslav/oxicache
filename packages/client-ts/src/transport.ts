import type { Reply } from "./wire.js";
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

/** How a transport's client stores large values, and reads compressed ones. */
export interface Compression {
  /** The longest encoded value, in bytes, stored as it is; `Infinity` for any. */
  readonly threshold: number;
  /** An encoded value compressed, or as it is if that is no smaller. */
  compress(value: Uint8Array): Uint8Array;
  /** The encoded value of a stored one that was compressed. */
  decompress(stored: Uint8Array): Uint8Array;
}

/**
 * Carries request frames to a server and brings response bodies back.
 * `@oxicache/client/transport/tcp` (`node:net` sockets, pipelined) and
 * `@oxicache/client/transport/http` (`fetch`) are the built-in ones; anything
 * with this shape can be handed to `Client.connect`.
 */
export interface Transport {
  /**
   * Send one complete request frame (`u8 op, u32 len, body`) and resolve
   * with the response: its status (`Ok` or `NotFound`, for a LEASEGET
   * also `Lease` or `Retry`, for an ADD `Exists`: the answers) and body. A refusal rejects with `StatusError`, a dead transport with
   * `ClosedError`.
   */
  request(frame: Uint8Array): Promise<Reply>;
  /** Round-trip an empty request; resolves once the server has answered. */
  ping(): Promise<void>;
  /** Whether requests can still be made. */
  readonly isOpen: boolean;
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
   * Optional: whether the transport has failed for good, so that every later
   * request rejects with the same error and no setback is ever counted again
   * (`tcp` after a refused token or a server that does not speak the
   * protocol, or after `close()`). Left out, `!isOpen` is taken for it.
   */
  readonly isDead?: boolean;
  /**
   * Optional: LZ4 for values, where the runtime has it (`tcp`). Left out, as
   * by `http`, values are stored uncompressed, and one another client
   * compressed is logged as an error and read as a miss.
   */
  readonly compression?: Compression | undefined;
  /** Release the transport; in-flight and later requests reject with `ClosedError`. */
  close(): void;
}
