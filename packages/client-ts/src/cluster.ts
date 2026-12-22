/**
 * A cluster of independent servers, as memcached clients use one: each key
 * belongs to one server, picked by consistent hashing (`./ring.ts`). There is
 * no replication or data failover; a key that moves is simply cold there.
 *
 * Each request is routed by its key, and a batch is split into one request
 * per server, answered in the original order.
 */
import { type NodeAddr, type Server, toServer } from "./addr.js";
import { Client } from "./client.js";
import {
  type Change,
  checkDiscovery,
  type Discovery,
  lookup,
  Watcher,
} from "./discovery.js";
import { Ring } from "./ring.js";
import {
  ClosedError,
  type Compression,
  StatusError,
  type Transport,
} from "./transport.js";
import {
  type Bin,
  DecodeError,
  decodeReplies,
  EMPTY,
  encodeBatchOf,
  encodeReplies,
  HEADER_LEN,
  leasePrefix,
  loadU32,
  Op,
  Reader,
  type Reply,
  Status,
  setPrefix,
  toBytes,
} from "./wire.js";

/** Bytes in the `u32` length that a SET body puts its key behind. */
const U32 = 4;
const U64 = 8;

/**
 * What a cluster does with a server it cannot reach, like memcached's host
 * ejection: after `failures` connection failures in a row the server is
 * dropped from the ring (its keys go to the next server) and let back in
 * `retryMs` later. Any answer, even a refusal, puts it back at once and
 * clears the count. A failure is a lost connection or a failed connect
 * attempt, however many calls it fails, for a transport that counts them
 * (`Transport.setbacks`, as `tcp` does); for one that does not, each failed
 * call is one.
 *
 * There are no request timeouts: a server that accepts connections but never
 * answers fails nothing, so it is never dropped, and its calls (and
 * {@link cluster} itself) wait for as long as the connection stays open,
 * which can be forever. Racing a call against a timer abandons it, but its request is
 * still out and may still be applied, and the server stays in the ring.
 *
 * Keys move back when the server returns, so an entry can go stale across an
 * outage, as with memcached. Pass `failover: null` to see the error instead.
 */
export interface Failover {
  /** Connection failures in a row before the server is dropped. */
  readonly failures: number;
  /** Milliseconds a dropped server stays out of the ring. */
  readonly retryMs: number;
}

/** Two failures in a row, back in after 30 s. */
export const DEFAULT_FAILOVER: Failover = { failures: 2, retryMs: 30_000 };

/** Opens the connection to one server of a cluster. */
export type OpenServer = (
  host: string,
  port: number,
  name: string,
) => Transport | Promise<Transport>;

/** Which servers a cluster has: a list, or where to look them up. */
export type ClusterServers =
  | {
      /**
       * The servers, each once, by name and address. The names have to be the
       * ones every other client of the cluster uses, the Rust client's
       * `Cluster::connect` included: they decide which server holds a key. The
       * address is where `open` connects, so it may be another port or host
       * name than another client's. One that is not `host:port`, with an IPv6
       * address in brackets, throws a `RangeError`.
       */
      readonly servers: readonly NodeAddr[];
      readonly discover?: never;
    }
  | {
      /**
       * Where to look the servers up, such as `dns` of `@oxicache/client/dns`,
       * as the Rust client's `Cluster::discover` does. Looked up again on a
       * timer, and at once (but at most every 5 s) when a server is dropped,
       * and the ring is replaced when they changed: a server that appears
       * joins at once, one that disappears leaves once it was missing from
       * several answers, and an answer without servers changes nothing.
       * Requests under way finish on the server they went to, and servers
       * that stay keep their connection.
       *
       * Clients look up at different moments, and one that was running keeps a
       * server that left for a few answers more. So for up to a refresh
       * interval after a server joined, and `removeAfter` of them after one
       * left, they can disagree on which server owns some keys: a delete by one may
       * miss the value another has just stored, and a lease does not hold
       * across the two. Give entries a TTL that bounds how stale they may get.
       */
      readonly discover: Discovery;
      readonly servers?: never;
    };

export type ClusterOptions = ClusterServers & {
  /**
   * Open the connection to a server, given its host (IPv6 without brackets),
   * port and name: `(host, port) => tcp({ host, port, token })`, or `http`
   * for a server's HTTP listener. What is one server's own goes here, such as
   * its token and `tls`, and may differ between them; what is the cluster's
   * is an option beside this one.
   *
   * Called again on retry if the last attempt never connected, and when the
   * transport it gave has died for good (`Transport.isDead`: a refused token,
   * a server that stopped speaking the protocol), which is closed and replaced
   * on the next call that comes to this server.
   */
  readonly open: OpenServer;
  /** How a server that cannot be reached is treated; `null` never drops one. */
  readonly failover?: Failover | null;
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

/** How long a server that discovery added may take to answer a ping before it
 * goes on the ring as one that is down. */
const JOIN_TIMEOUT_MS = 2_000;

/** Whether an error says the server is not answering, rather than answering
 * something unwanted. A refused token counts: its transport is dead, until
 * the next call replaces it. */
function unreachable(e: unknown): boolean {
  return e instanceof StatusError ? e.status === Status.Unauthorized : true;
}

/** Whether a transport has failed for good, by its own word or, for one that
 * does not say, by being closed. */
function isDead(t: Transport): boolean {
  return t.isDead ?? !t.isOpen;
}

/** One server's connection and what the failure policy knows about it. */
class Member {
  private transport: Transport | null = null;
  private opening: Promise<Transport> | null = null;
  /** Rejects the callers waiting on `opening`. */
  private giveUp: ((e: ClosedError) => void) | null = null;
  // Explicit rather than inferred: `false` on its own narrows the field to
  // the literal type and reads as a condition that can never be true.
  private closed: boolean = false;
  /** Connection failures since the last answer. */
  private failures = 0;
  /** Setbacks the current transport does not count: failed `open`
   * attempts, and those of the dead transports it replaced. */
  private retired = 0;
  /** The setbacks count as of the last failure counted, so that the other
   * calls that failed with it are not counted again. */
  private counted = 0;
  /** `performance.now()` until which this server stays out of the ring: the
   * wall clock may be set back. */
  private downUntil = 0;
  /** Requests under way. */
  private active = 0;
  /** Off the ring: closed once nothing is under way. */
  private leaving: (() => void) | null = null;

  constructor(
    /** What the ring hashes, and what the cluster reports, by its name. */
    readonly server: Server,
    private readonly openServer: OpenServer,
  ) {}

  get name(): string {
    return this.server.name;
  }

  isUp(now: number): boolean {
    return this.downUntil <= now;
  }

  /** The connection, if there is one that has not failed for good. */
  live(): Transport | null {
    const t = this.transport;
    return t !== null && !isDead(t) ? t : null;
  }

  /**
   * The connection to this server, opened if needed; concurrent callers share
   * one attempt. It is cleared in a `finally` on the promise, not in `start`:
   * a factory that throws synchronously would run that clear before
   * `opening` is assigned. `close` rejects the callers waiting on it, since
   * an attempt lasts as long as the server takes to answer, if it ever does.
   * A transport that is dead for good would fail every call: it is replaced.
   */
  connect(): Promise<Transport> {
    const t = this.transport;
    if (t !== null) {
      if (!isDead(t)) return Promise.resolve(t);
      this.retire(t);
    }
    this.opening ??= new Promise<Transport>((resolve, reject) => {
      this.giveUp = reject;
      this.start().then(resolve, reject);
    }).finally(() => {
      this.opening = null;
      this.giveUp = null;
    });
    return this.opening;
  }

  private async start(): Promise<Transport> {
    const { host, port, name } = this.server;
    let transport: Transport;
    try {
      transport = await this.openServer(host, port, name);
    } catch (e) {
      // One attempt, however many callers wait on it.
      this.retired++;
      throw e;
    }
    // Opened after the cluster was closed: nobody wants it.
    if (this.closed) transport.close();
    else this.transport = transport;
    return transport;
  }

  /** The server answered something: it is up and past failures are forgiven. */
  answered(): void {
    // `downUntil` is only set together with `failures`.
    if (this.failures !== 0) {
      this.failures = 0;
      this.downUntil = 0;
    }
  }

  /** Drop a dead transport, keeping its setbacks counted, so that the next
   * `connect` opens a fresh one. */
  private retire(t: Transport): void {
    this.retired += t.setbacks ?? 0;
    this.transport = null;
    t.close();
  }

  /** Connections lost plus connect attempts failed, or `null` for a
   * transport that does not count them. */
  private setbacks(): number | null {
    const t = this.transport;
    if (t === null) return this.retired;
    if (t.setbacks === undefined) return null;
    return this.retired + t.setbacks;
  }

  /**
   * Whether a call that failed for want of a connection failed with a lost
   * connection or connect attempt not counted yet, and if so count it: one
   * lost connection fails every call queued on it, and it is one failure.
   * Without a count from the transport every failed call is one, and so is
   * every call to a transport that is dead (`used`, the one the call went
   * to), which counts nothing more.
   */
  newSetback(used: Transport | null): boolean {
    if (used !== null && isDead(used)) return true;
    const seen = this.setbacks();
    if (seen === null) return true;
    if (seen <= this.counted) return false;
    this.counted = seen;
    return true;
  }

  /** The server was down when it was first tried: it starts out of the ring
   * rather than costing the first keys that hash to it a failure. */
  startDown(policy: Failover | null): void {
    // What failed so far is behind the drop: a later call that shares that
    // attempt's outcome is not news.
    this.counted = this.setbacks() ?? this.counted;
    if (policy !== null) this.dropOut(policy);
  }

  /** One connection failure; drops the server once they add up. Whether the
   * server is one to look for elsewhere: it was dropped, or there is no policy
   * that ever would. */
  failed(policy: Failover | null): boolean {
    this.failures++;
    if (policy === null) return true;
    if (this.failures < policy.failures) return false;
    this.dropOut(policy);
    return true;
  }

  /** Out of the ring for a retry window, with the count at the limit so one
   * more failure re-drops the server. */
  private dropOut(policy: Failover): void {
    this.failures = policy.failures;
    this.downUntil = performance.now() + policy.retryMs;
  }

  /** A request starts; every one is matched by an {@link end}. */
  begin(): void {
    this.active++;
  }

  end(): void {
    this.active--;
    if (this.active === 0) this.leaving?.();
  }

  /** Off the ring: call `idle` once the requests under way are answered. */
  leave(idle: () => void): void {
    this.leaving = idle;
    if (this.active === 0) idle();
  }

  close(reason: ClosedError): void {
    this.closed = true;
    this.giveUp?.(reason);
    this.transport?.close();
  }
}

/**
 * The key a request body is routed by: GET, DEL and GETDEL carry it alone, a SET puts
 * it behind its `u32` length, a SETEX puts that behind its `u64` TTL, a SETXF
 * behind a TTL and a `u32` window, as does an ADD; a LEASEGET puts it behind its `u32` lease,
 * a LEASESET behind a token, a TTL, a window and its length; an EXPIRE behind
 * its `u64` TTL, an INCR and a DECR behind a delta and a TTL, and PERSIST and
 * TTL carry it alone. Not via
 * `Reader`, so routing allocates nothing.
 */
function keyOf(op: number, body: Uint8Array): Uint8Array {
  if (op === Op.LeaseGet) return body.subarray(leasePrefix(op));
  if (op === Op.Expire) return body.subarray(U64);
  if (op === Op.Incr || op === Op.Decr) return body.subarray(U64 + U64);
  if (
    op !== Op.Set &&
    op !== Op.SetEx &&
    op !== Op.SetXf &&
    op !== Op.Add &&
    op !== Op.LeaseSet
  )
    return body;
  const s = op === Op.LeaseSet ? leasePrefix(op) : setPrefix(op);
  const len = loadU32(body, s);
  return body.subarray(s + U32, s + U32 + len);
}

/** The items of a batch that go to one server, and where in the batch they came from. */
interface Group {
  items: Uint8Array[];
  at: number[];
}

/** A set of servers with the keyspace spread over them: what a {@link Client}
 * sends its requests to. */
export class ClusterTransport {
  /** The members on the ring; replaced together with it, never changed. */
  private members: readonly Member[];
  private ring: Ring;
  /** Members with a connection to close that are not on the ring: joining it,
   * or gone from it with requests still under way. */
  private readonly offRing = new Set<Member>();
  private watcher: Watcher | null = null;
  private dead: ClosedError | null = null;
  private readonly openServer: OpenServer;
  /** That of the first transport to open with one: it is the same codec in
   * all that have it. */
  compression: Compression | undefined;

  /** Built by {@link cluster}, which is what opens it. */
  private constructor(
    servers: readonly Server[],
    open: OpenServer,
    private readonly failover: Failover | null,
  ) {
    this.openServer = async (host, port, name) => {
      const transport = await open(host, port, name);
      this.compression ??= transport.compression;
      return transport;
    };
    this.members = servers.map((s) => new Member(s, this.openServer));
    this.ring = new Ring(servers.map((s) => s.name));
  }

  /** Connect to every server at once. One that is down starts out of the
   * ring rather than costing its first keys a timeout. With `discover`, which
   * found `servers`, the ring follows it from then on. */
  static async connect(
    servers: readonly Server[],
    open: OpenServer,
    failover: Failover | null,
    discover: Discovery | null,
  ): Promise<ClusterTransport> {
    const t = new ClusterTransport(servers, open, failover);
    await t.open();
    if (discover !== null) {
      t.watcher = new Watcher(discover, servers, (c) => t.change(c));
    }
    return t;
  }

  /** Replace the ring: servers that stay keep their connection and health. One
   * that moved is in both lists, and gets a new connection. */
  private async change({ joined, left }: Change): Promise<void> {
    const fresh = joined.map((s) => new Member(s, this.openServer));
    for (const m of fresh) this.offRing.add(m);
    await Promise.all(fresh.map((m) => this.tryOut(m)));
    // Closed meanwhile, and the new ones with it.
    if (this.dead !== null) return;
    for (const m of fresh) this.offRing.delete(m);
    const before = this.members;
    this.members = [...before.filter((m) => !left.has(m.name)), ...fresh];
    this.ring = new Ring(this.members.map((m) => m.name));
    for (const m of before.filter((b) => left.has(b.name))) {
      this.offRing.add(m);
      m.leave(() => {
        this.offRing.delete(m);
        m.close(new ClosedError());
      });
    }
  }

  /** Connect to a server about to join; one that does not answer in time
   * joins as one that is down. */
  private async tryOut(m: Member): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const late = new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error("no answer in time")),
        JOIN_TIMEOUT_MS,
      );
    });
    try {
      await Promise.race([m.connect().then((t) => t.ping()), late]);
    } catch {
      m.startDown(this.failover);
    } finally {
      clearTimeout(timer);
    }
  }

  private async open(): Promise<void> {
    // Pinged too: a transport may connect lazily (`http` does no I/O until
    // its first request), so only a round trip shows a server is up.
    const settled = await Promise.allSettled(
      this.members.map((m) => m.connect().then((t) => t.ping())),
    );
    let failure: { e: unknown } | null = null;
    let up = 0;
    for (const [i, result] of settled.entries()) {
      if (result.status === "fulfilled") {
        up++;
        continue;
      }
      // biome-ignore lint/style/noNonNullAssertion: one result per member
      const member = this.members[i]!;
      // A token one server refuses is not weather, nor is an answer that is
      // not the protocol's (another port, say): the cluster is misconfigured.
      if (
        result.reason instanceof StatusError ||
        result.reason instanceof DecodeError
      ) {
        this.close();
        throw result.reason;
      }
      member.startDown(this.failover);
      failure ??= { e: result.reason };
    }
    // No server up: fail now rather than return a cluster that fails every call.
    if (up === 0 && failure !== null) {
      this.close();
      throw failure.e;
    }
  }

  /** Which server holds `key` right now, by name: its own, or its stand-in while that
   * one is out of the ring. */
  nodeFor(key: Bin): string {
    return this.pick(toBytes(key)).name;
  }

  /** The names of the servers in the ring right now, in the order given or found; dropped
   * ones are missing until retried. */
  live(): string[] {
    const now = performance.now();
    return this.members.filter((m) => m.isUp(now)).map((m) => m.name);
  }

  /** Whether the cluster is usable; its servers come and go under it. */
  get isOpen(): boolean {
    return this.dead === null;
  }

  /** Close every connection; in-flight and later calls reject with ClosedError. */
  close(): void {
    this.dead ??= new ClosedError();
    this.watcher?.stop();
    for (const m of [...this.members, ...this.offRing]) m.close(this.dead);
  }

  /**
   * Send a TAKE of `buckets` buckets, the first under `first`, to the server
   * `route` belongs to, or without one to the bucket's own. Several buckets
   * are taken from in one step only on one server, so without a route they
   * are refused as soon as there are several servers, wherever the keys
   * fall: going by that would refuse some callers and not others.
   */
  take(
    frame: Uint8Array,
    buckets: number,
    first: Bin,
    route: Bin | undefined,
  ): Promise<Reply> {
    if (this.dead) return Promise.reject(this.dead);
    if (route === undefined && buckets > 1 && this.members.length > 1) {
      return Promise.reject(
        new Error(
          `taking from ${buckets} buckets at once in a cluster of several servers needs a route`,
        ),
      );
    }
    return this.call(this.pick(toBytes(route ?? first)), frame);
  }

  /** Send a request to the server its key belongs to; a batch is split by
   * key and answered as one. A TAKE goes through {@link take}. */
  request(frame: Uint8Array): Promise<Reply> {
    if (this.dead) return Promise.reject(this.dead);
    const op = frame[0] as Op;
    // A ping is for the cluster, not for one key: every server answers it,
    // which is also how a dropped server is found to be back early.
    if (op === Op.Ping) return this.pingAll(frame);
    if (op === Op.Batch) {
      // An empty batch asks nobody anything.
      if (loadU32(frame, HEADER_LEN) === 0)
        return Promise.resolve({ status: Status.Ok, body: encodeReplies([]) });
      // The only server there is gets it whole, with no key looked at.
      if (this.members.length === 1)
        // biome-ignore lint/style/noNonNullAssertion: length === 1
        return this.call(this.members[0]!, frame);
      return this.batch(frame);
    }
    return this.call(this.pick(keyOf(op, frame.subarray(HEADER_LEN))), frame);
  }

  /**
   * The member `key` routes to at `now`. A batch passes one reading for all
   * its items, so a retry deadline passing mid-batch cannot send two items
   * with one key to two servers.
   */
  private pick(key: Uint8Array, now = performance.now()): Member {
    const at =
      this.members.length === 1
        ? 0
        : this.ring.locate(key, (i) =>
            // biome-ignore lint/style/noNonNullAssertion: the ring holds one point set per member
            this.members[i]!.isUp(now),
          );
    // biome-ignore lint/style/noNonNullAssertion: an index the ring took from `members`
    return this.members[at]!;
  }

  /** One request to one server, with its outcome fed to the failure policy. */
  private async call(member: Member, frame: Uint8Array): Promise<Reply> {
    if (this.dead) throw this.dead;
    let transport: Transport | null = null;
    member.begin();
    try {
      transport = member.live() ?? (await member.connect());
      const reply = await transport.request(frame);
      member.answered();
      return reply;
    } catch (e) {
      if (!unreachable(e)) member.answered();
      else if (member.newSetback(transport) && member.failed(this.failover))
        this.watcher?.hurry();
      throw e;
    } finally {
      member.end();
    }
  }

  private async pingAll(frame: Uint8Array): Promise<Reply> {
    const settled = await Promise.allSettled(
      this.members.map((m) => this.call(m, frame)),
    );
    for (const result of settled) {
      if (result.status === "rejected") throw result.reason;
    }
    return { status: Status.Ok, body: EMPTY };
  }

  /**
   * Split a batch, not empty, by server, send the parts at once, and reassemble the
   * answers in order. The call fails if any part does, but that is not
   * atomic: the servers that answered have applied their share.
   */
  private async batch(frame: Uint8Array): Promise<Reply> {
    const body = frame.subarray(HEADER_LEN);
    const r = new Reader(body);
    const n = r.u32();
    const groups = new Map<Member, Group>();
    // One clock reading routes the whole batch, as in the Rust client.
    const now = performance.now();
    for (let i = 0; i < n; i++) {
      const start = r.pos;
      const op = r.u8();
      const item = r.blob();
      const member = this.pick(keyOf(op, item), now);
      let group = groups.get(member);
      if (group === undefined) {
        group = { items: [], at: [] };
        groups.set(member, group);
      }
      group.items.push(body.subarray(start, r.pos));
      group.at.push(i);
    }
    r.finish();
    const parts = [...groups.entries()];
    // biome-ignore lint/style/noNonNullAssertion: size === 1
    if (parts.length === 1) return this.call(parts[0]![0], frame);
    const settled = await Promise.allSettled(
      parts.map(([member, group]) =>
        this.call(member, encodeBatchOf(group.items)),
      ),
    );
    const out = new Array<Reply>(n);
    let failure: { e: unknown } | null = null;
    for (const [i, result] of settled.entries()) {
      if (result.status === "rejected") {
        failure ??= { e: result.reason };
        continue;
      }
      // biome-ignore lint/style/noNonNullAssertion: one result per part
      const group = parts[i]![1];
      const replies = decodeReplies(result.value.body);
      if (replies.length !== group.at.length) {
        throw new DecodeError(
          `server answered ${replies.length} replies for ${group.at.length} ops`,
        );
      }
      for (const [j, at] of group.at.entries()) {
        // biome-ignore lint/style/noNonNullAssertion: as many replies as items
        out[at] = replies[j]!;
      }
    }
    if (failure !== null) throw failure.e;
    return { status: Status.Ok, body: encodeReplies(out) };
  }
}

/** The servers of a list, which must name each once and at least one. */
function listed(nodes: readonly NodeAddr[]): Server[] {
  const servers = nodes.map(toServer);
  const names = servers.map((s) => s.name);
  if (names.length === 0) {
    throw new RangeError("a cluster needs at least one server");
  }
  // Two servers with one name would share ring points, and one server with two
  // names would get two shares.
  if (
    new Set(names).size !== names.length ||
    new Set(servers.map((s) => s.addr)).size !== names.length
  ) {
    throw new RangeError(`duplicate server in a cluster: ${names.join(", ")}`);
  }
  return servers;
}

/**
 * Connect to every server and spread the keyspace over them:
 *
 * ```ts
 * const c = await cluster({
 *   servers: [
 *     { name: "cache-0", addr: "10.0.0.1:4433" },
 *     { name: "cache-1", addr: "10.0.0.2:4433" },
 *   ],
 *   open: (host, port) => tcp({ host, port, token }),
 *   compressAbove: 4096,
 * });
 * ```
 *
 * A single server is a cluster of one. Servers that are down are dropped from the ring and retried by the
 * {@link Failover} policy, but a refused token (or anything else a server
 * answers the handshake with) rejects here, and so does having no server up
 * at all.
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
  const { discover = null } = opts;
  if (discover !== null) checkDiscovery(discover);
  const servers =
    opts.servers === undefined
      ? await lookup(opts.discover)
      : listed(opts.servers);
  const transport = await ClusterTransport.connect(
    servers,
    opts.open,
    failover,
    discover,
  );
  if (opts.compressAbove !== undefined && transport.compression === undefined) {
    transport.close();
    throw new Error(
      "compressAbove needs a transport that can compress: tcp, not http",
    );
  }
  return new Client(transport, compressAbove);
}
