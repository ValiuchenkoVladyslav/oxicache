/**
 * What servers have missed: the keys of sets, deletes, expires and persists
 * that one was not there for, or did not confirm. It may still hold the value
 * from before, and another zone may have copied that, so once it answers those
 * keys are deleted in every zone (`replay` in `./route.ts`), and the next read
 * fills them again.
 *
 * The list is in memory, once per key and server, and up to {@link MISSED_MAX}
 * large. What is past that, and what a client had when it ended, is left to the
 * TTL of the entries.
 *
 * The Rust client's `src/missed.rs` does the same.
 */
import { hash } from "./ring.js";

/** The most the list takes, in bytes: several 100 000 keys. */
export const MISSED_MAX = 32 << 20;

/** What a key takes besides itself, about. */
const KEY_SIZE = 96;

/** The most keys and bytes of them that are deleted with one request. */
const CHUNK_KEYS = 4096;
const CHUNK_SIZE = 1 << 20;

/** How many of the last changes are kept, each at the place its key's hash
 * gives it. */
const PLACES = 1024;

/** The servers of {@link Changes} that have a bit each, and all there are. */
const BITS = 31;
const EVERY = 0xffffffff;

/** The name of a key, for a map. */
export function tag(key: Uint8Array): string {
  let s = "";
  for (const b of key) s += String.fromCharCode(b);
  return s;
}

/**
 * What this client changed last: for what it does behind a caller's back not to
 * undo what was asked since. When something was asked is the number of the last
 * change before it.
 */
export class Changes {
  /** The number of the last change. */
  now = 0;
  private readonly hashes = new Uint32Array(PLACES);
  private readonly numbers = new Float64Array(PLACES);
  private readonly replaced = new Uint8Array(PLACES);
  /** The servers that were told of each, a bit for one. A list of them for every
   * write made it 10 % slower. */
  private readonly told = new Uint32Array(PLACES);
  private readonly bits = new Map<string, number>();

  /** `key` is being changed, at every server: `isReplaced` if nothing is left of
   * its old value. Its number. */
  changed(key: Uint8Array, isReplaced: boolean): number {
    return this.change(key, isReplaced, EVERY);
  }

  /** The same, but only at the one called `server`, if any, and those that it
   * {@link goesTo}. */
  changedAt(
    server: string | null,
    key: Uint8Array,
    isReplaced: boolean,
  ): number {
    return this.change(key, isReplaced, server === null ? 0 : this.bit(server));
  }

  /** The change of `key` with that `number` goes to `server` too. */
  goesTo(server: string, key: Uint8Array, number: number): void {
    const at = hash(key) % PLACES;
    if (this.numbers[at] === number)
      this.told[at] = (this.told[at] as number) | this.bit(server);
  }

  /** The bit of `server`; 0 if there are too many, and then what it missed is
   * deleted once more than it has to be. */
  private bit(server: string): number {
    let bit = this.bits.get(server);
    if (bit === undefined) {
      bit = this.bits.size < BITS ? 1 << this.bits.size : 0;
      this.bits.set(server, bit);
    }
    return bit;
  }

  private change(key: Uint8Array, isReplaced: boolean, told: number): number {
    const h = hash(key);
    const at = h % PLACES;
    this.hashes[at] = h;
    this.numbers[at] = ++this.now;
    this.replaced[at] = Number(isReplaced);
    this.told[at] = told;
    return this.now;
  }

  /** Whether `key` was surely not changed since. (`false` as well if another at
   * its place was.) */
  isSame(key: Uint8Array, since: number): boolean {
    return (this.numbers[hash(key) % PLACES] as number) <= since;
  }

  /** Whether `key` was surely set or deleted since at `server`: what that missed
   * before has nothing to say any more. (`false` as well if another took its place
   * after it.) */
  isReplaced(key: Uint8Array, since: number, server: string): boolean {
    const h = hash(key);
    const at = h % PLACES;
    return (
      (this.numbers[at] as number) > since &&
      this.hashes[at] === h &&
      this.replaced[at] === 1 &&
      (this.told[at] === EVERY ||
        ((this.told[at] as number) & this.bit(server)) !== 0)
    );
  }
}

/** How a server missed a key. */
export interface Miss {
  /** It was a copy that was to go, as the home zone changed the key: that zone is
   * not to lose what it has. */
  readonly isCopy: boolean;
  /** The number of the last change before it, or its own. */
  readonly since: number;
}

export interface MissedKey {
  readonly key: Uint8Array;
  readonly miss: Miss;
  /** When the value that was set has run out in the zones that have it, by
   * `performance.now()`, or never: there is nothing to delete there from then
   * on. */
  readonly until: number;
}

/** What one server has missed. */
interface Of {
  readonly keys: Map<string, MissedKey>;
  /** Whether it is being told. */
  isTold: boolean;
  /** Called once that was tried. */
  waiting: (() => void)[];
}

function sizeOf(key: Uint8Array): number {
  return key.length + KEY_SIZE;
}

/** The keys servers have missed, by the name of the server. */
export class Missed {
  private readonly servers = new Map<string, Of>();
  private size = 0;
  /** Whether it was said that no more fit, since they last did. */
  // Explicit rather than inferred, as in `Member.closed`.
  private isFull: boolean = false;

  constructor(
    /** Whether the server called that is there, up or not. For want of room those
     * that are not any more are forgotten: they may never come back. */
    private readonly isHere: (server: string) => boolean = () => true,
    /** The most it takes, in bytes. */
    private readonly max: number = MISSED_MAX,
  ) {}

  get isEmpty(): boolean {
    return this.servers.size === 0;
  }

  /** The servers that missed something. */
  names(): string[] {
    return [...this.servers.keys()];
  }

  /** What `server` missed of `key`, if anything. */
  get(server: string, key: Uint8Array): MissedKey | undefined {
    return this.servers.get(server)?.keys.get(tag(key));
  }

  of(server: string): Of | undefined {
    return this.servers.get(server);
  }

  /** `server` missed `key`. The last change is the one that counts, whichever
   * failed first. */
  add(
    server: string,
    key: Uint8Array,
    miss: Miss,
    until: number = Number.POSITIVE_INFINITY,
  ): void {
    const name = tag(key);
    let of = this.servers.get(server);
    const known = of?.keys.get(name);
    if (known !== undefined) {
      if (known.miss.since > miss.since) return;
    } else {
      if (this.size + sizeOf(key) > this.max) this.makeRoom();
      if (this.size + sizeOf(key) > this.max) {
        if (!this.isFull) {
          console.warn(
            `oxicache: ${server} missed more changes than can be remembered: the rest is left to its TTL`,
          );
        }
        this.isFull = true;
        return;
      }
      this.size += sizeOf(key);
    }
    if (of === undefined) {
      of = { keys: new Map(), isTold: false, waiting: [] };
      this.servers.set(server, of);
    }
    // A copy: the key may be part of a large batch.
    of.keys.set(name, { key: key.slice(), miss, until });
  }

  private makeRoom(): void {
    for (const [server, of] of this.servers) {
      if (of.isTold || this.isHere(server)) continue;
      for (const { key } of of.keys.values()) this.size -= sizeOf(key);
      this.servers.delete(server);
    }
  }

  /** Put back what could not be deleted after all, unless it was missed anew. */
  putBack(server: string, keys: readonly MissedKey[]): void {
    for (const { key, miss, until } of keys)
      if (!this.servers.get(server)?.keys.has(tag(key)))
        this.add(server, key, miss, until);
  }

  /** Take some off the list of `server`; none if nothing is left. */
  take(server: string): MissedKey[] {
    const of = this.servers.get(server);
    const taken: MissedKey[] = [];
    let bytes = 0;
    for (const missed of of?.keys.values() ?? []) {
      if (taken.length === CHUNK_KEYS || bytes >= CHUNK_SIZE) break;
      taken.push(missed);
      bytes += missed.key.length;
      this.drop(server, missed.key);
    }
    return taken;
  }

  /** Take `key` off the list of `server`, if it is on it. */
  drop(server: string, key: Uint8Array): void {
    if (!this.servers.get(server)?.keys.delete(tag(key))) return;
    this.size -= sizeOf(key);
    this.isFull = false;
  }

  /** Forget `server` if it missed nothing any more and is not being told. */
  tidy(server: string): void {
    const of = this.servers.get(server);
    if (of?.keys.size === 0 && !of.isTold) this.servers.delete(server);
  }
}
