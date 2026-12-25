/**
 * A cluster of independent servers. Every server says what it is called and
 * which zone it is in. Within a zone the servers split the keys by consistent
 * hashing (`./ring.ts`), and each zone holds a full copy, so that one zone can
 * answer for another (`./route.ts` has what goes where).
 */
import { type NodeAddr, type Server, toServer } from "./addr.js";
import { Client } from "./client.js";
import {
  checkDiscovery,
  type Discovery,
  lookup,
  Watcher,
} from "./discovery.js";
import { ClusterTransport } from "./route.js";
import {
  DEFAULT_FAILOVER,
  type Failover,
  type OpenServer,
  Servers,
} from "./servers.js";

/** Which servers a cluster has: a list, or where to look them up. */
export type ClusterServers =
  | {
      /**
       * Every server, of every zone, as `host:port`, with an IPv6 address in
       * brackets, or for one on this machine the absolute path of its Unix
       * socket (`--unix-socket`), for less CPU per request; anything else throws
       * a `RangeError`. What each is called and which zone it is in, it says
       * itself when connected to.
       *
       * Over `http` they are given with the address, as `{ name, zone, addr }`:
       * a client that lives for one request cannot ask them all first, and does
       * not. A server that turns out to be another one is not used, as if it were
       * down.
       */
      readonly servers: readonly string[] | readonly NodeAddr[];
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
       * left, they can disagree on which server owns some keys: a delete by one
       * may miss the value another has just stored, and a lease does not hold
       * across the two. Give entries a TTL that bounds how stale they may get.
       */
      readonly discover: Discovery;
      readonly servers?: never;
    };

export type ClusterOptions = ClusterServers & {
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
   * Called again on retry if the last attempt never connected, and when the
   * transport it gave has died for good (`Transport.isDead`: a refused token,
   * a server that stopped speaking the protocol), which is closed and replaced
   * on the next call that comes to this server.
   */
  readonly open: OpenServer;
  /**
   * The zone this client is in: the copy it reads from, and waits for when it
   * writes. Left out, it is `OXICACHE_ZONE` of the environment. If that is
   * unset too, or no server is in that zone, it is the zone that has answered
   * fastest so far.
   */
  readonly zone?: string;
  /** How a server that cannot be reached is treated; `null` never drops one. */
  readonly failover?: Failover | null;
  /**
   * How many zones have to confirm a `set`, `del`, `expire` or `persist`, alone
   * or in a batch, before it is done: at least that many, the one this client
   * reads from among them, or `"all"`. If fewer do it fails with an
   * `UnconfirmedError`, or if the one it reads from failed, with the error of
   * that. The application can repeat it.
   *
   * Left out, a write waits for one zone and a `del` for all that are up. What
   * the others miss this client remembers and deletes there once they answer
   * again, which takes a process that is still there by then: one that ends
   * after each request, as in a Lambda, should ask for `"all"`.
   *
   * More zones than there are never confirm it. What only the home zone decides
   * (`add`, `getdel`, `incr`, `takeTokens`) is not affected.
   */
  readonly confirm?: number | "all";
  /**
   * Store values whose MessagePack is longer than this many bytes
   * LZ4-compressed, if that makes them smaller. Left out, none are. Reading
   * needs no setting: compressed values are always decompressed, so clients
   * may differ in their thresholds.
   *
   * It takes the `tcp` transport. Over `http` alone it is an error, and a
   * value another client compressed is logged as one and read as a miss.
   */
  readonly compressAbove?: number;
};

/** The servers of a list, at least one, and each address once. */
function listed(nodes: readonly (string | NodeAddr)[]): Server[] {
  const found = new Map<string, Server>();
  const names = new Set<string>();
  for (const node of nodes) {
    const server = toServer(node);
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
    throw new RangeError("a cluster needs at least one server");
  }
  return [...found.values()];
}

/** `OXICACHE_ZONE`, where there is an environment. */
function zoneOfEnvironment(): string {
  const { process } = globalThis as {
    process?: { env?: { OXICACHE_ZONE?: string } };
  };
  return process?.env?.OXICACHE_ZONE ?? "";
}

/**
 * Connect to every server, and find out what each is called and which zone it
 * is in:
 *
 * ```ts
 * const c = await cluster({
 *   servers: ["10.0.1.1:4433", "10.0.2.1:4433"],
 *   open: (host, port) => tcp({ host, port, token }),
 *   compressAbove: 4096,
 * });
 * ```
 *
 * One server is a cluster of one. Two in one zone split the keys, and two in
 * different zones each hold all of them.
 *
 * It waits for all of them, but not for long: once one has answered, those that
 * do not within 2 s count as down. A server that is down is tried again by the
 * {@link Failover} policy and joins when it answers. A refused token (or
 * anything else a server answers the handshake with) rejects here, and so does
 * a `RangeError` from `open`, or having no server up at all.
 *
 * Over `http`, servers given with their names and zones are not asked anything
 * here: this makes no request, and what is wrong with one of them, its token
 * included, is for the first call that goes to it to find out.
 */
export async function cluster(opts: ClusterOptions): Promise<Client> {
  // Not for an explicit `null`, which turns dropping servers off.
  const { failover = DEFAULT_FAILOVER } = opts;
  const { compressAbove = Number.POSITIVE_INFINITY } = opts;
  if (!(compressAbove >= 0)) {
    throw new RangeError(
      `compressAbove must be a number of bytes, got ${compressAbove}`,
    );
  }
  // `failures: 0` would drop a server with the count at zero, which no answer
  // clears; the Rust client rules it out with a `NonZeroU32`.
  if (failover !== null) {
    if (!Number.isInteger(failover.failures) || failover.failures < 1) {
      throw new RangeError(
        `failover.failures must be a whole number of at least 1, got ${failover.failures}`,
      );
    }
    if (!(failover.retryMs >= 0)) {
      throw new RangeError(
        `failover.retryMs must not be negative, got ${failover.retryMs}`,
      );
    }
  }
  const { confirm = null } = opts;
  if (
    confirm !== null &&
    confirm !== "all" &&
    !(Number.isInteger(confirm) && confirm >= 1)
  ) {
    throw new RangeError(
      `confirm must be a whole number of zones of at least 1 or "all", got ${confirm}`,
    );
  }
  const { discover = null } = opts;
  if (discover !== null) checkDiscovery(discover);
  const servers =
    opts.servers === undefined
      ? await lookup(opts.discover)
      : listed(opts.servers);
  const zone = opts.zone ?? zoneOfEnvironment();
  const cache = new Servers(servers, opts.open, failover, zone);
  await cache.open();
  if (discover !== null) {
    const watcher = new Watcher(discover, servers, (c) => cache.change(c));
    cache.watch(watcher);
  }
  const transport = new ClusterTransport(cache, confirm);
  if (opts.compressAbove !== undefined && transport.compression === undefined) {
    transport.close();
    throw new Error(
      "compressAbove needs a transport that can compress: tcp, not http",
    );
  }
  return new Client(transport, compressAbove);
}
