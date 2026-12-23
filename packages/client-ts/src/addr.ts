/** Servers' addresses, `host:port`: read, written and checked. */
import { isLabel, type ServerId } from "./wire.js";

/**
 * A server of a cluster whose name and zone are given with its address. They
 * have to be what the server itself says they are.
 */
export interface NodeAddr extends ServerId {
  /** `host:port`: `10.0.0.1:4433`, `[::1]:4433`, `cache-a:4433`. */
  readonly addr: string;
}

/** An address that was checked, with the host (IPv6 without brackets) and port
 * to connect to. */
export interface Server {
  readonly addr: string;
  readonly host: string;
  readonly port: number;
  /** Who it has to be, if that was given. */
  readonly given: ServerId | null;
}

/** An IPv6 address in brackets or a host without colons, and a port. */
const HOST_PORT = /^(?:\[([^[\]]*:[^[\]]*)\]|([^:[\]]+)):([0-9]{1,5})$/;

/** What would end the host early in a URL. */
const NOT_IN_HOST = /[\s/?#@\\[\]]/;

/** Whether `host` can be one. */
export function isHost(host: string): boolean {
  return host !== "" && !NOT_IN_HOST.test(host);
}

/**
 * `host:port`, with an IPv6 address (given without brackets) in them. Throws a
 * `RangeError` for what cannot be a host or a port, before anything connects.
 */
export function joinAddr(host: string, port: number): string {
  if (!isHost(host)) {
    throw new RangeError(`not a host: ${JSON.stringify(host)}`);
  }
  if (!Number.isInteger(port) || port < 0 || port > 65535) {
    throw new RangeError(`not a port: ${port}`);
  }
  return host.includes(":") ? `[${host}]:${port}` : `${host}:${port}`;
}

/** Check a server; a `RangeError` for an address, a name or a zone that cannot
 * be one. */
export function toServer(node: string | NodeAddr): Server {
  const addr = typeof node === "string" ? node : node.addr;
  const [, v6, other, digits] = HOST_PORT.exec(addr) ?? [];
  const host = v6 ?? other;
  if (host === undefined) {
    throw new RangeError(
      `cluster server ${JSON.stringify(addr)}: not host:port`,
    );
  }
  const port = Number(digits);
  let given: ServerId | null = null;
  if (typeof node !== "string") {
    const { name, zone } = node;
    for (const label of [name, zone]) {
      if (!isLabel(label)) {
        throw new RangeError(
          `cluster server ${JSON.stringify(addr)}: ${JSON.stringify(label)} is not a name or a zone, which are 1 to 255 letters, digits and . _ - : /`,
        );
      }
    }
    given = { name, zone };
  }
  return { addr: joinAddr(host, port), host, port, given };
}
