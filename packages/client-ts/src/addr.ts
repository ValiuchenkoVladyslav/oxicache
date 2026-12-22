/** Servers' addresses, `host:port`: read, written and checked. */

/**
 * A server of a cluster. The name alone places its keys, so every client of the
 * cluster has to use the same one; the address is where this client connects,
 * and may differ between them (the TCP and the HTTP port, an internal and a
 * public host name).
 */
export interface NodeAddr {
  /** Hashed as it is, case included; any text but the empty one. */
  readonly name: string;
  /** `host:port`: `10.0.0.1:4433`, `[::1]:4433`, `cache-a:4433`. */
  readonly addr: string;
}

/** A {@link NodeAddr} that was checked, with the host (IPv6 without brackets)
 * and port to connect to. */
export interface Server extends NodeAddr {
  readonly host: string;
  readonly port: number;
}

/** An IPv6 address in brackets or a host without colons, and a port. */
const HOST_PORT = /^(?:\[([^[\]]*:[^[\]]*)\]|([^:[\]]+)):([0-9]{1,5})$/;

/** What would end the host early in a URL. */
const NOT_IN_HOST = /[\s/?#@\\[\]]/;

/**
 * `host:port`, with an IPv6 address (given without brackets) in them. Throws a
 * `RangeError` for what cannot be a host or a port, before anything connects.
 */
export function joinAddr(host: string, port: number): string {
  if (host === "" || NOT_IN_HOST.test(host)) {
    throw new RangeError(`not a host: ${JSON.stringify(host)}`);
  }
  if (!Number.isInteger(port) || port < 0 || port > 65535) {
    throw new RangeError(`not a port: ${port}`);
  }
  return host.includes(":") ? `[${host}]:${port}` : `${host}:${port}`;
}

/** Check a server; a `RangeError` for an address or a name that is refused. */
export function toServer({ name, addr }: NodeAddr): Server {
  // Encoding would turn a lone surrogate into U+FFFD, and so two names into one.
  if (name === "" || !name.isWellFormed()) {
    throw new RangeError(
      `cluster server ${JSON.stringify(addr)}: its name is empty or not well-formed`,
    );
  }
  const [, v6, other, digits] = HOST_PORT.exec(addr) ?? [];
  const host = v6 ?? other;
  if (host === undefined) {
    throw new RangeError(
      `cluster server ${JSON.stringify(addr)}: not host:port`,
    );
  }
  const port = Number(digits);
  return { name, addr: joinAddr(host, port), host, port };
}
