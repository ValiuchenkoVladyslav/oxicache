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

  /** `key` is being changed: `isReplaced` if nothing is left of its old value.
   * Its number. */
  changed(key: Uint8Array, isReplaced: boolean): number {
    const h = hash(key);
    const at = h % PLACES;
    this.hashes[at] = h;
    this.numbers[at] = ++this.now;
    this.replaced[at] = Number(isReplaced);
    return this.now;
  }

  /** Whether `key` was surely not changed since. (`false` as well if another at
   * its place was.) */
  isSame(key: Uint8Array, since: number): boolean {
    return (this.numbers[hash(key) % PLACES] as number) <= since;
  }

  /** Whether `key` was surely set or deleted since. (`false` as well if another
   * took its place after it.) */
  isReplaced(key: Uint8Array, since: number): boolean {
    const h = hash(key);
    const at = h % PLACES;
    return (
      (this.numbers[at] as number) > since &&
      this.hashes[at] === h &&
      this.replaced[at] === 1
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

  of(server: string): Of | undefined {
    return this.servers.get(server);
  }

  /** `server` missed `key`. The last way it did is the one that counts. */
  add(
    server: string,
    key: Uint8Array,
    miss: Miss,
    until: number = Number.POSITIVE_INFINITY,
  ): void {
    const name = tag(key);
    let of = this.servers.get(server);
    if (!of?.keys.has(name)) {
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
    for (const [name, missed] of of?.keys ?? []) {
      if (taken.length === CHUNK_KEYS || bytes >= CHUNK_SIZE) break;
      of?.keys.delete(name);
      taken.push(missed);
      bytes += missed.key.length;
      this.size -= sizeOf(missed.key);
      this.isFull = false;
    }
    return taken;
  }

  /** Forget `server` if it missed nothing any more and is not being told. */
  tidy(server: string): void {
    const of = this.servers.get(server);
    if (of?.keys.size === 0 && !of.isTold) this.servers.delete(server);
  }
}
