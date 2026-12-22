/**
 * The consistent-hash ring a {@link cluster} picks a server with: adding or
 * losing a server moves only the keys that server owns.
 *
 * Every client of one cluster has to agree on the mapping, so the recipe is
 * fixed:
 *
 * - a hash is MurmurHash3's 32-bit x86 variant with seed 0 (`murmur-hash` on
 *   npm; the `murmur3` crate in Rust), which spreads near-identical server
 *   names over the whole word;
 * - each server puts {@link POINTS} points on the ring, at `hash("<name>#<i>")`
 *   for `i` in `0..POINTS`, where the name is the one the server was given
 *   ({@link NodeAddr}), as UTF-8, or without one its `host:port` in
 *   {@link canonicalName canonical} form, so that two spellings of one
 *   address (`[2001:DB8:0:0::1]:4433`, `[2001:db8::1]:4433`) are one server;
 * - points are sorted by hash, and of two points with the same hash only the
 *   one whose server name sorts first survives, so the ring does not depend on
 *   the order the servers were listed in;
 * - a key belongs to the first point at or after its own hash, wrapping round
 *   the end.
 *
 * The Rust client's `crates/client-rs/src/ring.rs` is the same algorithm, and
 * `testdata/ring.tsv` pins both to the same answers.
 */

import { hash32 } from "murmur-hash";

/**
 * Points one server puts on the ring. Ketama uses 160; measured over 3 to 16
 * servers and 100 000 keys, 160 leaves one server up to 16 % off its fair
 * share and 512 keeps every server within 9 %.
 */
export const POINTS = 512;

const utf8 = new TextEncoder();

// What canonicalName reads, compiled once.
const DIGITS_AND_DOTS = /^[0-9.]*$/;
const PORT = /^[0-9]{1,5}$/;
const OCTET = /^(0|[1-9][0-9]{0,2})$/;
const HEX_GROUP = /^[0-9a-fA-F]{1,4}$/;
const LABEL = /^[A-Za-z0-9_-]+$/;
const DIGITS = /^[0-9]+$/;

/**
 * The name a server `host:port` without a name of its own is hashed under; a
 * `RangeError` says why one is refused. The Rust client's `canonical` follows the same rules, and
 * `testdata/ring.tsv` pins both to the same answers; changing them moves keys,
 * as changing the hash would. Written out rather than left to `URL`, which
 * reads forms Rust refuses (`127.1`, octal `010.0.0.1`) and prints IPv4-mapped
 * addresses its own way.
 *
 * - The port is decimal, 0 to 65535, and written without leading zeros.
 * - An IPv6 address is in brackets, and written as RFC 5952 says: lowercase,
 *   no leading zeros in a group, and the longest run of two or more zero
 *   groups (the first, of equal runs) as `::`. Unlike RFC 5952 an IPv4 tail
 *   (`::ffff:1.2.3.4`) is read but written in hex (`::ffff:102:304`). Zone IDs
 *   (`%eth0`) are refused.
 * - An IPv4 address is four decimal octets; fewer octets and leading zeros are
 *   refused rather than guessed at.
 * - Anything else is a host name: ASCII letters, digits, `-` and `_` in
 *   dot-separated labels, lowercased, with one trailing dot dropped. A last
 *   label of digits only is refused, as a mistyped address. A host name is
 *   never resolved here: the ring would move with DNS.
 */
export function canonicalName(name: string): string {
  const refuse = (why: string): never => {
    throw new RangeError(`cluster server ${JSON.stringify(name)}: ${why}`);
  };
  let host: string;
  let port: string;
  if (name.startsWith("[")) {
    const end = name.indexOf("]:");
    if (end < 0) return refuse("an IPv6 address is written [address]:port");
    const groups = ipv6(name.slice(1, end));
    if (groups === null) return refuse("not an IPv6 address");
    host = `[${ipv6Text(groups)}]`;
    port = name.slice(end + 2);
  } else {
    const colon = name.lastIndexOf(":");
    if (colon < 0) return refuse("not host:port");
    const h = name.slice(0, colon);
    port = name.slice(colon + 1);
    if (h.includes(":")) return refuse("an IPv6 address must be in brackets");
    if (DIGITS_AND_DOTS.test(h)) {
      if (ipv4(h) === null) {
        return refuse("not an IPv4 address of four decimal octets");
      }
      host = h;
    } else {
      const n = hostName(h);
      if (n === null) return refuse("not a host name");
      host = n;
    }
  }
  if (!PORT.test(port)) return refuse("the port is not a number");
  const p = Number(port);
  if (p > 65535) return refuse("the port is over 65535");
  return `${host}:${p}`;
}

/** Four decimal octets, each without leading zeros. */
function ipv4(s: string): number[] | null {
  const parts = s.split(".");
  if (parts.length !== 4) return null;
  const out: number[] = [];
  for (const p of parts) {
    if (!OCTET.test(p)) return null;
    const n = Number(p);
    if (n > 255) return null;
    out.push(n);
  }
  return out;
}

/** The groups of an IPv6 address: 1-4 hex digits each, at most one `::`
 * standing for one or more zero groups, and an IPv4 address in place of the
 * last two. */
function ipv6(s: string): number[] | null {
  const groups = (part: string, v4Last: boolean): number[] | null => {
    const out: number[] = [];
    if (part === "") return out;
    const fields = part.split(":");
    for (const [i, g] of fields.entries()) {
      if (v4Last && i === fields.length - 1 && g.includes(".")) {
        const v4 = ipv4(g);
        if (v4 === null) return null;
        const [a = 0, b = 0, c = 0, d = 0] = v4;
        out.push((a << 8) | b, (c << 8) | d);
      } else if (HEX_GROUP.test(g)) {
        out.push(Number.parseInt(g, 16));
      } else {
        return null;
      }
    }
    return out;
  };
  const gap = s.indexOf("::");
  if (gap < 0) {
    const all = groups(s, true);
    return all !== null && all.length === 8 ? all : null;
  }
  const tailText = s.slice(gap + 2);
  if (tailText.includes("::")) return null;
  const head = groups(s.slice(0, gap), false);
  const tail = groups(tailText, true);
  if (head === null || tail === null || head.length + tail.length > 7) {
    return null;
  }
  return [
    ...head,
    ...new Array<number>(8 - head.length - tail.length).fill(0),
    ...tail,
  ];
}

/** RFC 5952 text for `groups`, all in hex. */
function ipv6Text(groups: number[]): string {
  // The longest run of two or more zero groups; the first of equal ones.
  let best = 0;
  let at = 0;
  let i = 0;
  while (i < 8) {
    const start = i;
    while (i < 8 && groups[i] === 0) i++;
    if (i - start > best) {
      best = i - start;
      at = start;
    }
    i = Math.max(i, start + 1);
  }
  const hex = (gs: number[]) => gs.map((g) => g.toString(16)).join(":");
  return best >= 2
    ? `${hex(groups.slice(0, at))}::${hex(groups.slice(at + best))}`
    : hex(groups);
}

/** A host name, lowercased and without a trailing dot. */
function hostName(s: string): string | null {
  const name = s.endsWith(".") ? s.slice(0, -1) : s;
  const labels = name.split(".");
  if (!labels.every((l) => LABEL.test(l))) return null;
  if (DIGITS.test(labels[labels.length - 1] as string)) return null;
  return name.toLowerCase();
}

/**
 * A server of a cluster under a name of its own. The name alone places its
 * keys, so clients that reach one server at different addresses (its TCP and
 * its HTTP port, an internal and a public host name) share its keys by giving
 * it the same name.
 */
export interface NodeAddr {
  /** Hashed as it is, case included; any text but the empty one. */
  readonly name: string;
  /** Where this client connects, as `host:port`. */
  readonly addr: string;
}

/** A server: its name on the ring, and the host (IPv6 without brackets) and
 * port to connect to. */
export interface Server {
  readonly name: string;
  readonly host: string;
  readonly port: number;
}

/**
 * The server `host:port` names, in {@link canonicalName canonical} form; a
 * `RangeError` for a name the rules refuse.
 */
export function parseServer(hostPort: string): Server {
  const name = canonicalName(hostPort);
  const colon = name.lastIndexOf(":");
  const host = name.startsWith("[")
    ? name.slice(1, colon - 1)
    : name.slice(0, colon);
  return { name, host, port: Number(name.slice(colon + 1)) };
}

/**
 * The server a list or a discovery gives: named, or by its `host:port` alone.
 * A `RangeError` for an address or a name that is refused.
 */
export function toServer(node: string | NodeAddr): Server {
  if (typeof node === "string") return parseServer(node);
  const { name, addr } = node;
  // Encoding would turn a lone surrogate into U+FFFD, and so two names into one.
  if (name === "" || !name.isWellFormed()) {
    throw new RangeError(
      `cluster server ${JSON.stringify(addr)}: its name is empty or not well-formed`,
    );
  }
  return { ...parseServer(addr), name };
}

/** Whether two servers are at one address, whatever their names. */
export function sameAddr(a: Server, b: Server): boolean {
  return a.host === b.host && a.port === b.port;
}

/**
 * The server at `host` (an IPv6 address bare, without brackets) and `port`,
 * by the same rules as {@link parseServer}.
 */
export function server(host: string, port: number): Server {
  return parseServer(
    host.includes(":") ? `[${host}]:${port}` : `${host}:${port}`,
  );
}

/**
 * Where `bytes` land on the ring (MurmurHash3 x86 32-bit, seed 0). Typed as
 * `Uint8Array` on purpose: `hash32` would also take a string, and hashes
 * anything else as `String(value)`.
 *
 * Unkeyed by necessity: clients must agree on placement without sharing a
 * secret. A caller who picks keys can therefore aim them all at one server,
 * as with memcached; it cannot do worse than fill that server's budget.
 */
export function hash(bytes: Uint8Array): number {
  return hash32(bytes, 0);
}

/** One server's point on the ring, with what it takes to order it. */
interface Point {
  h: number;
  node: number;
  name: Uint8Array;
}

/** Bytewise, the order the Rust client compares names in. */
function compare(a: Uint8Array, b: Uint8Array): number {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const d = (a[i] as number) - (b[i] as number);
    if (d !== 0) return d;
  }
  return a.length - b.length;
}

/** The servers of a cluster as points on a circle: built once, read by every call. */
export class Ring {
  /** Point hashes, ascending and free of duplicates. */
  private readonly hashes: Uint32Array;
  /** The server each point belongs to, by its index in `names`. */
  private readonly owners: Uint32Array;

  /** The ring `names` describe; `names` must not be empty. */
  constructor(names: readonly string[]) {
    const points: Point[] = [];
    for (const [node, name] of names.entries()) {
      const raw = utf8.encode(name);
      for (let p = 0; p < POINTS; p++) {
        points.push({ h: hash(utf8.encode(`${name}#${p}`)), node, name: raw });
      }
    }
    points.sort((a, b) => a.h - b.h || compare(a.name, b.name));
    this.hashes = new Uint32Array(points.length);
    this.owners = new Uint32Array(points.length);
    let n = 0;
    for (const p of points) {
      if (n > 0 && this.hashes[n - 1] === p.h) continue;
      this.hashes[n] = p.h;
      this.owners[n] = p.node;
      n++;
    }
    this.hashes = this.hashes.subarray(0, n);
    this.owners = this.owners.subarray(0, n);
  }

  /**
   * The server `key` belongs to: the first one clockwise from the key's hash
   * that `live` accepts. If `live` refuses every server, the key's own server,
   * because trying it is what finds out it is back.
   */
  locate(key: Uint8Array, live: (node: number) => boolean): number {
    const n = this.hashes.length;
    const h = hash(key);
    let lo = 0;
    let hi = n;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if ((this.hashes[mid] as number) < h) lo = mid + 1;
      else hi = mid;
    }
    const start = lo % n;
    for (let i = 0; i < n; i++) {
      const node = this.owners[(start + i) % n] as number;
      if (live(node)) return node;
    }
    return this.owners[start] as number;
  }
}
