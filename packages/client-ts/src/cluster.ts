/**
 * A cluster of independent servers. Every server says what it is called and
 * which zone it is in. Within a zone the servers split the keys by consistent
 * hashing (`./ring.ts`), and every zone holds them all. A client uses one zone at a
 * time (`./zones.ts`).
 */
import { checkLabel, type NodeAddr, type Server, toServer } from "./addr.js";
import { Client } from "./client.js";
import { checkDiscovery, type Discovery } from "./discovery.js";
import { DEFAULT_FAILOVER, type Failover, type OpenServer } from "./member.js";
import { ClusterTransport } from "./route.js";
import type { Source, ZoneSource } from "./zone.js";
import { Zones } from "./zones.js";

/** Which servers a zone has: a list, or where to look them up. */
export type ClusterServers<S = string | NodeAddr> =
  | {
      /**
       * Every server, as `host:port`, with an IPv6 address in brackets, or for one
       * on this machine the absolute path of its Unix socket (`--unix-socket`),
       * for less CPU per request; anything else throws a `RangeError`. What each
       * is called it says itself when connected to.
       *
       * Over `http` they are given with their names, as `{ name, addr }`, in a zone
       * that has one: a client that lives for one request cannot ask them all
       * first, and does not. A server that turns out to be another one is not
       * used, as if it were down.
       */
      readonly servers: readonly S[];
      readonly discover?: never;
    }
  | {
      /**
       * Where to look the servers' addresses up, such as `dns` of
       * `@oxicache/client/dns`, as the Rust client's `Cluster::discover` does.
       * Looked up again on a timer, and at once (but at most every 5 s) when a
       * server is dropped: a server that appears joins at once, one that
       * disappears leaves once it was missing from several answers, and an
       * answer without servers changes nothing. Requests under way finish on
       * the server they went to, and servers that stay keep their connection.
       *
       * Clients look up at different moments, and one that was running keeps a
       * server that left for a few answers more. So for up to a refresh
       * interval after a server joined, and `removeAfter` of them after one
       * left, they can disagree on which server owns some keys. A lease does not
       * hold across the two, and without an invalidation log a delete by one may
       * miss the value another has just stored. Give entries a TTL that bounds how
       * stale they may get.
       */
      readonly discover: Discovery;
      readonly servers?: never;
    };

/** One of the zones of a cluster: what its servers call it (`--zone`), and where
 * they are. One that says it is in another zone is not used. */
export type ClusterZone = ClusterServers & { readonly name: string };

/** Where the servers of a cluster are. */
export type ClusterZones =
  | (ClusterServers<string> & {
      readonly zones?: never;
      readonly home?: never;
    })
  | {
      /**
       * The zones, each with its servers, in the order the client turns to them
       * when the one it uses goes down. The servers of several zones need an
       * invalidation log (`--log`), and one without is not used. Where one zone is
       * all there is, its `servers` or `discover` do for this.
       *
       * While the zone it uses is up, a client stays there. When it goes down (see
       * `Failover.minUp`), the client tries `home` first and then the others in
       * their order until one is up, and goes there; calls made meanwhile wait for
       * that. If none is up, calls fail, and all zones are tried again every
       * `Failover.retryMs`. From another zone the client returns home once half of
       * the servers there have been up for `Failover.homeAfterMs`.
       */
      readonly zones: readonly ClusterZone[];
      /**
       * The zone this client is in. Left out, it is the one that `OXICACHE_ZONE` of
       * the environment names, and if that is none of them, the first.
       */
      readonly home?: string;
      readonly servers?: never;
      readonly discover?: never;
    };

export type ClusterOptions = ClusterZones & {
  /**
   * Open the connection to a server, given its host (IPv6 without brackets)
   * and port, or the path of its Unix socket and 0, which `tcp` takes and
   * `http` does not: `(host, port) => tcp({ host, port, token })`, or `http`
   * for a server's HTTP listener. What is one server's own goes here, such as
   * its token and `tls`, and may differ between them; what is the cluster's
   * is an option beside this one.
   *
   * Return the promise of `tcp` itself, not that of an `async` function around
   * it: only so can a cluster that is closed give up a connection still being
   * made, which keeps the process alive for seconds otherwise.
   *
   * Called again if the last attempt failed, after a while that grows with each
   * (100 ms to 5 s), and for the servers of a zone that is turned to again. The
   * transport it gave is kept for as long as the server is used, and sees to its
   * connection itself.
   */
  readonly open: OpenServer;
  /** How a server that cannot be reached is treated, and a zone that has lost too
   * many, where that is not as in {@link DEFAULT_FAILOVER}; `null` never drops
   * one, nor leaves the home zone, nor starts without one that refuses the token. */
  readonly failover?: Partial<Failover> | null;
  /**
   * Store values whose MessagePack is longer than this many bytes
   * LZ4-compressed, if that makes them smaller. Left out, none are. Reading
   * needs no setting: compressed values are always decompressed, so clients
   * may differ in their thresholds.
   *
   * It takes the `tcp` transport. Over `http` alone it is an error, and a
   * value another client compressed is logged as one and read as a miss,
   * but for {@link Client.getdel}, which fails.
   */
  readonly compressAbove?: number;
};

/** The servers of a list, at least one, and each address once. */
function listed(
  nodes: readonly (string | NodeAddr)[],
  zone: string | null,
): Server[] {
  const found = new Map<string, Server>();
  const names = new Set<string>();
  for (const node of nodes) {
    const server = toServer(node, zone);
    const { given, addr } = server;
    // Given a name twice, clients could not agree on which has its keys.
    if (given !== null && (names.has(given.name) || found.has(addr))) {
      throw new RangeError(
        `duplicate server in a cluster: ${given.name} at ${addr}`,
      );
    }
    if (given !== null) names.add(given.name);
    found.set(addr, server);
  }
  if (found.size === 0) {
    throw new RangeError("a cluster needs at least one server in every zone");
  }
  return [...found.values()];
}

/** Where the servers of the zone `name` are, checked. */
function sourceOf(servers: ClusterServers, name: string | null): Source {
  if (servers.servers !== undefined) return listed(servers.servers, name);
  checkDiscovery(servers.discover);
  return servers.discover;
}

function zonesOf(opts: ClusterZones): ZoneSource[] {
  if (opts.zones === undefined)
    return [{ name: null, source: sourceOf(opts, null) }];
  if (opts.zones.length === 0)
    throw new RangeError("a cluster needs at least one zone");
  const names = new Set<string>();
  return opts.zones.map((zone) => {
    const { name } = zone;
    checkLabel(name);
    if (names.has(name))
      throw new RangeError(`zone ${JSON.stringify(name)} is listed twice`);
    names.add(name);
    return { name, source: sourceOf(zone, name) };
  });
}

/** `OXICACHE_ZONE`, where there is an environment. */
function zoneOfEnvironment(): string {
  const { process } = globalThis as {
    process?: { env?: { OXICACHE_ZONE?: string } };
  };
  return process?.env?.OXICACHE_ZONE ?? "";
}

/** `zones` in the order a client turns to them: its home, and then the others. */
function homeFirst(home: string | undefined, zones: readonly ZoneSource[]) {
  const name = home ?? zoneOfEnvironment();
  const first = zones.filter((z) => z.name === name);
  if (first.length === 0 && home !== undefined)
    throw new RangeError(`home zone ${JSON.stringify(home)} is not listed`);
  return [...first, ...zones.filter((z) => z.name !== name)];
}

/** Throws a `RangeError` for a policy that would never have a server used, or
 * dropped. */
function checkFailover(failover: Failover): void {
  // `failures: 0` would drop a server with the count at zero, which no answer
  // clears; the Rust client rules both out with a `NonZero`.
  for (const name of ["failures", "minUp"] as const) {
    if (!Number.isInteger(failover[name]) || failover[name] < 1) {
      throw new RangeError(
        `failover.${name} must be a whole number of at least 1, got ${failover[name]}`,
      );
    }
  }
  for (const name of ["retryMs", "homeAfterMs"] as const) {
    if (!(failover[name] >= 0)) {
      throw new RangeError(
        `failover.${name} must not be negative, got ${failover[name]}`,
      );
    }
  }
}

/**
 * Connect to the servers of a cluster, and find out what each is called:
 *
 * ```ts
 * const c = await cluster({
 *   servers: ["10.0.1.1:4433", "10.0.1.2:4433"],
 *   open: (host, port) => tcp({ host, port, token }),
 *   compressAbove: 4096,
 * });
 * ```
 *
 * One server is a cluster of one, and several split the keys. With several zones
 * each of them holds all keys, and the client uses one at a time:
 *
 * ```ts
 * const c = await cluster({
 *   zones: [
 *     { name: "eu-1a", servers: ["10.0.1.1:4433", "10.0.1.2:4433"] },
 *     { name: "eu-1b", servers: ["10.0.2.1:4433", "10.0.2.2:4433"] },
 *   ],
 *   home: "eu-1b",
 *   open: (host, port) => tcp({ host, port, token }),
 * });
 * ```
 *
 * It connects to the first zone that is up, home first, and waits for all of its
 * servers, but not for long: once enough have answered, those that do not within
 * 2 s count as down. A server that is down is tried again by the {@link Failover}
 * policy and joins when it answers. Having no zone up at all rejects here, as does
 * a `RangeError` from `open`.
 *
 * A server that refuses the token (or answers the handshake with anything else, or
 * is in another zone than it is listed in) counts as down as well, which is logged,
 * if all servers of the zone that answer have an invalidation log. Other clients
 * may go on using it, and without a log they would read there what this one has
 * replaced elsewhere. So then it fails the zone, and rejects here if no other zone is
 * up. It always does with a `failover` of `null`, and so do servers of different
 * zones if the zone was given no name.
 *
 * Over `http`, servers given with their names are not asked anything here: this
 * makes no request while home is up, and what is wrong with one of them, its token
 * included, is for the first call that goes to it to find out.
 */
export async function cluster(opts: ClusterOptions): Promise<Client> {
  // An explicit `null` turns dropping servers off.
  const failover =
    opts.failover === null ? null : { ...DEFAULT_FAILOVER, ...opts.failover };
  const { compressAbove = Number.POSITIVE_INFINITY } = opts;
  if (!(compressAbove >= 0)) {
    throw new RangeError(
      `compressAbove must be a number of bytes, got ${compressAbove}`,
    );
  }
  if (failover !== null) checkFailover(failover);
  const sources = homeFirst(opts.home, zonesOf(opts));
  const zones = new Zones(sources, opts.open, failover);
  await zones.open();
  if (opts.compressAbove !== undefined && zones.compression === undefined) {
    zones.close();
    throw new Error(
      "compressAbove needs a transport that can compress: tcp, not http",
    );
  }
  return new Client(new ClusterTransport(zones), compressAbove);
}
