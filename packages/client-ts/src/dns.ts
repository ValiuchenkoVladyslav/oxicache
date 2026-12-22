/**
 * DNS as the source of a cluster's servers, over `node:dns`, for Node and Bun:
 * `cluster({ discover: dns({ srv: "_oxicache._tcp.cache.internal" }), open })`.
 * Edge runtimes have no DNS to ask, so this is an entry point of its own.
 */
import { Resolver } from "node:dns/promises";
import type { Discovery } from "./discovery.js";
import { parseServer } from "./ring.js";

/**
 * Which records the servers are. Names are looked up as they are, without the
 * hosts file or the search list, so they have to be full ones.
 */
export type DnsName =
  | {
      /**
       * The name of SRV records, such as
       * `_oxicache._tcp.cache.prod.svc.cluster.local`: the one to use for a
       * cluster. Each record names a host and a port, and `host:port` is the
       * server's name on the ring, so a server that comes back on another
       * address keeps its keys (on Kubernetes, a StatefulSet's pods behind a
       * headless Service). Priorities and weights are ignored: every client
       * has to put the same servers on its ring, each for an equal share.
       */
      readonly srv: string;
      readonly host?: never;
      readonly port?: never;
    }
  | {
      /**
       * A name whose addresses are the servers: its A records, or its AAAA
       * records if it has none, since a server with both would otherwise be
       * two. A server is its address, so one that comes back on another is
       * another server, with other keys: for a single server or a quick setup.
       */
      readonly host: string;
      /** The port of every server. */
      readonly port: number;
      readonly srv?: never;
    };

export type DnsOptions = DnsName & {
  /**
   * The name on the ring of the server at `host` (in canonical form, IPv6
   * without brackets) and `port`, instead of `host:port`: for clients that find
   * the same servers at different ports or host names. `(host) => host` leaves
   * the port out, `(host) => host.split(".")[0]` the domain too. Two servers
   * given one name are a failed lookup. The Rust client's `Dns::name_by`.
   */
  readonly nameBy?: (host: string, port: number) => string;
  /** Milliseconds between lookups; 30 s by default. */
  readonly refreshMs?: number;
  /**
   * Scheduled answers in a row that a server has to be missing from before it
   * is taken off the ring; 3 by default. A lookup that failed is not an
   * answer, and one made because a server failed does not count.
   */
  readonly removeAfter?: number;
  /** Told of each lookup that failed after the first, which changes nothing;
   * by default it is logged with `console.warn`. */
  readonly onError?: (error: unknown) => void;
  /** Name servers to ask instead of the system's, as `Resolver.setServers` of
   * `node:dns` takes them: `10.0.0.53`, `127.0.0.1:8600`. */
  readonly nameservers?: readonly string[];
};

/** Whether an error says that the name has no such records, rather than that
 * nobody could tell. */
function noRecords(e: unknown): boolean {
  const code = (e as { code?: unknown } | null)?.code;
  return code === "ENODATA" || code === "ENOTFOUND";
}

async function addresses(r: Resolver, host: string): Promise<string[]> {
  try {
    return await r.resolve4(host);
  } catch (e) {
    if (!noRecords(e)) throw e;
    return (await r.resolve6(host)).map((a) => `[${a}]`);
  }
}

/** The servers the records of a name list, for `cluster`'s `discover`. */
export function dns(opts: DnsOptions): Discovery {
  const { nameBy } = opts;
  const named = (addr: string) => {
    if (nameBy === undefined) return addr;
    const { host, port } = parseServer(addr);
    return { name: nameBy(host, port), addr };
  };
  return {
    refreshMs: opts.refreshMs ?? 30_000,
    removeAfter: opts.removeAfter ?? 3,
    onError:
      opts.onError ??
      ((e) => console.warn("oxicache: discovery failed, keeping servers:", e)),
    lookup: async (signal) => {
      // A new one for every lookup: Bun's answers from a cache for as long as
      // the records' TTL, which would hide a change after a failure, and count
      // one bad answer several times.
      const resolver = new Resolver();
      if (opts.nameservers) resolver.setServers(opts.nameservers);
      // A query under way would keep the process up until it timed out.
      signal?.addEventListener("abort", () => resolver.cancel());
      if (opts.srv === undefined) {
        const found = await addresses(resolver, opts.host);
        return found.map((a) => named(`${a}:${opts.port}`));
      }
      const records = await resolver.resolveSrv(opts.srv);
      return (
        records
          // A target of "." says that the service is not there (RFC 2782).
          .filter((r) => r.name !== "" && r.name !== ".")
          .map((r) => named(`${r.name}:${r.port}`))
      );
    },
  };
}
