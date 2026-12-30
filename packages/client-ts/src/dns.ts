/**
 * DNS as the source of a cluster's servers, over `node:dns`, for Node and Bun:
 * `cluster({ discover: dns({ srv: "_oxicache._tcp.cache.internal" }), open })`,
 * or one for each of the `zones`.
 * Edge runtimes have no DNS to ask, so this is an entry point of its own.
 */
import { lookup, Resolver } from "node:dns/promises";
import { isHost, joinAddr } from "./addr.js";
import type { Discovery } from "./discovery.js";

/**
 * Which records the servers are. An `srv` name is looked up as it is, without the
 * hosts file or the search list, so it has to be a full one. A `host` name is
 * looked up as the system does it, unless `nameservers` are given.
 */
export type DnsName =
  | {
      /**
       * The name of SRV records, such as
       * `_oxicache._tcp.cache-eu-1a.prod.svc.cluster.local`: the one to use for a
       * cluster. Each record names a host and a port; what the server there is
       * called it says itself. Every zone has a name of its own (on Kubernetes, a
       * headless Service over its pods).
       * Priorities and weights are ignored: every client has to put the same
       * servers on its rings, each for an equal share.
       */
      readonly srv: string;
      readonly host?: never;
      readonly port?: never;
    }
  | {
      /**
       * A name whose addresses are the servers: the IPv4 ones, or the IPv6 ones
       * if it has none, since a server with both would otherwise be connected to
       * twice. Once it had IPv4 addresses, an answer without is a failed lookup:
       * all servers would be taken for others.
       */
      readonly host: string;
      /** The port of every server. */
      readonly port: number;
      readonly srv?: never;
    };

export type DnsOptions = DnsName & {
  /** Milliseconds between lookups; 30 s by default. */
  readonly refreshMs?: number;
  /**
   * Scheduled answers in a row that a server has to be missing from before it
   * is taken for gone; 3 by default. A lookup that failed is not an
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

const TRAILING_DOT = /\.$/;

/** Whether an error says that the name has no such records, rather than that
 * nobody could tell. */
function noRecords(e: unknown): boolean {
  const code = (e as { code?: unknown } | null)?.code;
  return code === "ENODATA" || code === "ENOTFOUND";
}

/** The addresses of `host`, by family. */
async function addresses(
  resolver: Resolver | null,
  host: string,
): Promise<{ v4: string[]; v6: string[] }> {
  if (resolver === null) {
    const all = await lookup(host, { all: true });
    const of = (family: number) =>
      all.filter((a) => a.family === family).map((a) => a.address);
    return { v4: of(4), v6: of(6) };
  }
  try {
    return { v4: await resolver.resolve4(host), v6: [] };
  } catch (e) {
    if (!noRecords(e)) throw e;
    return { v4: [], v6: await resolver.resolve6(host) };
  }
}

/**
 * The host an SRV record names, written one way, so that one server is not
 * taken for two: DNS ignores case and may repeat the case of whoever asked
 * first, and resolvers differ about the trailing dot. The Rust client's
 * `host_name` does the same. IP addresses need no such care: both clients'
 * resolvers print them as RFC 5952 says.
 */
function hostName(target: string): string {
  return target.replace(TRAILING_DOT, "").toLowerCase();
}

/** The servers the records of a name list, for `cluster`'s `discover`. */
export function dns(opts: DnsOptions): Discovery {
  let hadV4 = false;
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
        const asked = opts.nameservers ? resolver : null;
        const { v4, v6 } = await addresses(asked, opts.host);
        if (v4.length === 0 && hadV4)
          throw new Error(`${opts.host} has no IPv4 addresses any more`);
        hadV4 = v4.length > 0;
        return (hadV4 ? v4 : v6).map((a) => joinAddr(a, opts.port));
      }
      const records = await resolver.resolveSrv(opts.srv);
      return records.flatMap(({ name, port }) => {
        // A target of "." says that the service is not there (RFC 2782). One
        // that cannot be a host is no server either, and does not cost the
        // others.
        const host = hostName(name);
        return isHost(host) ? [joinAddr(host, port)] : [];
      });
    },
  };
}
