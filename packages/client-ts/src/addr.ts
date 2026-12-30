/** Servers' addresses, `host:port` or the path of a Unix socket: read, written
 * and checked. */
import { isLabel, type ServerId } from "./wire.js";

/**
 * A server of a zone whose name is given with its address. It has to be what the
 * server itself says it is called.
 */
export interface NodeAddr {
  readonly name: string;
  /** `host:port`: `10.0.0.1:4433`, `[::1]:4433`, `cache-a:4433`; or the absolute
   * path of a Unix socket: `/run/oxicache/sock`. */
  readonly addr: string;
}

/** An address that was checked, with the host (IPv6 without brackets) and port
 * to connect to; of a Unix socket its path and 0. */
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

/** Whether a host is the absolute path of a Unix socket. */
export function isPath(host: string): boolean {
  return host.startsWith("/");
}

/** {@link joinAddr}, or the path of a Unix socket as it is. */
export function pathOrAddr(host: string, port: number): string {
  return isPath(host) ? host : joinAddr(host, port);
}

/** Read `host:port` or the absolute path of a Unix socket. */
function split(addr: string): { host: string; port: number } {
  if (isPath(addr)) return { host: addr, port: 0 };
  const [, v6, other, digits] = HOST_PORT.exec(addr) ?? [];
  const host = v6 ?? other;
  if (host === undefined) {
    throw new RangeError(
      `cluster server ${JSON.stringify(addr)}: not host:port or an absolute path`,
    );
  }
  return { host, port: Number(digits) };
}

/** Check that `label` can be the name of a server or a zone; a `RangeError` if
 * not. */
export function checkLabel(label: string): void {
  if (!isLabel(label)) {
    throw new RangeError(
      `${JSON.stringify(label)} is not a name, which is 1 to 255 letters, digits and . _ - : /`,
    );
  }
}

/** Check a server of `zone`; a `RangeError` for an address or a name that cannot
 * be one, or a name where the zone has none. */
export function toServer(node: string | NodeAddr, zone: string | null): Server {
  if (typeof node === "string") {
    const { host, port } = split(node);
    return { addr: pathOrAddr(host, port), host, port, given: null };
  }
  const { name } = node;
  checkLabel(name);
  if (zone === null) {
    throw new RangeError(
      `cluster server ${name}: one that is given by name has to be listed in a zone`,
    );
  }
  return { ...toServer(node.addr, zone), given: { name, zone } };
}
