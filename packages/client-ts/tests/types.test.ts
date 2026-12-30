/**
 * Compile-time assertions. `bun test` runs the trivial body; the real checks
 * are the `@ts-expect-error` lines, verified by `tsc --noEmit` (tsconfig
 * includes this directory), which fails if any of them stops erroring.
 */
import { expect, test } from "bun:test";
import { type Client, type Lease, op, type Value } from "../src/index";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
const assertType = <_T extends true>(): void => {
  // type-level only
};

interface User {
  id: number;
  name: string;
  tags: string[];
  joined: Date;
  avatar: Uint8Array | null;
  prefs: { theme: "dark" | "light"; limits: Record<string, number> };
}
class Point {
  constructor(
    public x: number,
    public y: number,
  ) {}
}

declare const c: Client;
declare const user: User;

async function _shapes() {
  // One key in, one value out; the type is the generic, `Value` by default.
  const one = await c.get<User>("k");
  assertType<Equal<typeof one, User | null>>();
  const dflt = await c.get("k");
  assertType<Equal<typeof dflt, Value | null>>();
  const d1 = await c.del("k");
  assertType<Equal<typeof d1, boolean>>();
  const gd = await c.getdel<User>("k");
  assertType<Equal<typeof gd, User | null>>();
  const gdDflt = await c.getdel("k");
  assertType<Equal<typeof gdDflt, Value | null>>();
  // @ts-expect-error keys are Bin, not arbitrary values
  await c.get(42);
  // @ts-expect-error one key per call; several go in a batch
  await c.get("a", "b");
  // @ts-expect-error one key per call; several go in a batch
  await c.del("a", "b");

  // A batch is typed positionally after its ops.
  const [u, s, gone, taken] = await c.batch([
    op.get<User>("u"),
    op.set("k", 1),
    op.del("t"),
    op.getdel<User>("t"),
  ]);
  assertType<Equal<typeof u, User | null | Error>>();
  assertType<Equal<typeof s, undefined | Error>>();
  assertType<Equal<typeof gone, boolean | Error>>();
  assertType<Equal<typeof taken, User | null | Error>>();
  const mixed = await c.batch([op.get<[User, number]>("a"), op.get("b")]);
  type Mixed = [[User, number] | null | Error, Value | null | Error];
  assertType<Equal<typeof mixed, Mixed>>();
  await c.batch([]);
  // A list built at runtime is a list of results.
  const dyn = ["a", "b"].map((k) => op.get<User>(k));
  const fromArray = await c.batch(dyn);
  assertType<Equal<typeof fromArray, (User | null | Error)[]>>();
  // Only a refused take has a wait and a bucket to blame, named as given.
  const t = await c.takeTokens([{ key: "k", capacity: 1, refillEveryMs: 5 }]);
  type Refused = Extract<typeof t, { allowed: false }>;
  assertType<Equal<Refused["retryAfterMs"], number>>();
  assertType<Equal<Refused["refusedBy"], "k">>();
  // @ts-expect-error whether it passed has to be looked at first
  const _wait: number = t.retryAfterMs;
  // @ts-expect-error a bucket needs its refill
  await c.takeTokens([{ key: "k", capacity: 1 }]);
  // @ts-expect-error a batch takes ops, not keys
  await c.batch(["a", "b"]);
  // @ts-expect-error several results must not be assignable to one
  const _wrong: User | null = await c.batch([op.get<User>("a")]);

  // Accepted values: literals, interfaces, classes, primitives.
  await c.set("u", user);
  await c.set("p", new Point(1, 2));
  await c.set("lit", { a: 1, b: [1, "2", null, { c: new Date() }] });
  await c.set("big", 10n);
  await c.set("bin", new Uint8Array(2));
  await c.set(new Uint8Array([1]), null);
  op.set("u", user);
  op.set("p", new Point(1, 2));

  // @ts-expect-error functions
  await c.set("f", { id: 1, fn: () => 0 });
  // @ts-expect-error symbols
  await c.set("s", Symbol("s"));
  // @ts-expect-error undefined
  await c.set("u", undefined);
  // @ts-expect-error undefined inside an object
  await c.set("u2", { a: undefined });
  // @ts-expect-error Map
  await c.set("m", new Map<string, number>());
  // @ts-expect-error Set
  await c.set("st", new Set<number>());
  // @ts-expect-error function-valued property in a batch set
  op.set("b", { fn: () => 1 });
  // @ts-expect-error one key and value per set; several go in a batch
  await c.set(["a", 1], ["b", 2]);

  // Options: every field optional, the answer typed by what was given.
  const s0 = await c.set("k", 1);
  assertType<Equal<typeof s0, void>>();
  const s1 = await c.set("k", 1, {});
  assertType<Equal<typeof s1, void>>();
  const s2 = await c.set("k", 1, { ttl: 1000 });
  assertType<Equal<typeof s2, void>>();
  const s3 = await c.set("k", 1, { ttl: 1000, early: 50 });
  assertType<Equal<typeof s3, void>>();
  const s4 = await c.set("k", 1, { lease: 1n });
  assertType<Equal<typeof s4, boolean>>();
  const s5 = await c.set("k", 1, { ttl: 1000, early: 50, lease: 1n });
  assertType<Equal<typeof s5, boolean>>();
  const g0 = await c.get<User>("k", {});
  assertType<Equal<typeof g0, User | null>>();
  const g1 = await c.get<User>("k", { lease: 5000 });
  assertType<Equal<typeof g1, Lease<User>>>();
  op.set("k", 1, { ttl: 1000, early: 50 });

  await c.set("k", 1, { ttl: 1000, early: undefined });
  const maybe = Math.random() > 0.5 ? 1000 : undefined;
  await c.set("k", 1, maybe === undefined ? {} : { ttl: maybe, early: 50 });
  const held = { ttl: 1000, early: 50 };
  await c.set("k", 1, held);
  const typed: { ttl: number; early?: number } = { ttl: 1000 };
  await c.set("k", 1, typed);
  await c.set("k", 1, { ttl: maybe });

  // @ts-expect-error an early refresh window needs a ttl
  await c.set("k", 1, { early: 50 });
  // @ts-expect-error an early refresh window needs a ttl, not an undefined one
  await c.set("k", 1, { ttl: undefined, early: 50 });
  // @ts-expect-error `ttl` may be undefined while `early` is set
  await c.set("k", 1, { ttl: maybe, early: 50 });
  // @ts-expect-error an early refresh window needs a ttl, with a lease too
  await c.set("k", 1, { early: 50, lease: 1n });
  // @ts-expect-error a lease token is a bigint
  await c.set("k", 1, { lease: 1 });
  // @ts-expect-error a ttl is a number of milliseconds
  await c.set("k", 1, { ttl: "1s" });
  // @ts-expect-error unknown options are refused
  await c.set("k", 1, { tll: 1000 });
  // @ts-expect-error options come in an object, not positionally
  await c.set("k", 1, 1000);
  // @ts-expect-error a get has no ttl
  await c.get("k", { ttl: 1000 });
  // @ts-expect-error a get has no early refresh window
  await c.get("k", { early: 50 });
  // @ts-expect-error a get's lease is its length in ms, not a token
  await c.get("k", { lease: 1n });
  // @ts-expect-error options come in an object, not positionally
  await c.get("k", 5000);
  const a0 = await c.add("k", 1);
  assertType<Equal<typeof a0, boolean>>();
  const a1 = await c.add("k", 1, { ttl: 1000, early: 50 });
  assertType<Equal<typeof a1, boolean>>();
  const ab = await c.batch([op.add("k", 1), op.add("k", 2, { ttl: 1000 })]);
  assertType<Equal<typeof ab, [boolean | Error, boolean | Error]>>();
  const e0 = await c.expire("k", 1000);
  assertType<Equal<typeof e0, boolean>>();
  const p0 = await c.persist("k");
  assertType<Equal<typeof p0, boolean>>();
  const t0 = await c.ttl("k");
  assertType<Equal<typeof t0, number | null>>();
  const eb = await c.batch([
    op.expire("k", 1000),
    op.persist("k"),
    op.ttl("k"),
  ]);
  type Eb = [boolean | Error, boolean | Error, number | null | Error];
  assertType<Equal<typeof eb, Eb>>();
  const n0 = await c.incr("k");
  assertType<Equal<typeof n0, number>>();
  const nb = await c.batch([op.incr("k", 2, { ttl: 1000 }), op.decr("k")]);
  assertType<Equal<typeof nb, [number | Error, number | Error]>>();
  // @ts-expect-error a counter has no early refresh window of its own
  await c.incr("k", 1, { ttl: 1000, early: 50 });
  // @ts-expect-error expire needs a ttl
  await c.expire("k");
  // @ts-expect-error an add takes no lease
  await c.add("k", 1, { lease: 1n });
  // @ts-expect-error an early refresh window needs a ttl, for an add too
  await c.add("k", 1, { early: 50 });
  // @ts-expect-error a batch set takes no lease
  op.set("k", 1, { ttl: 1000, lease: 1n });
  // @ts-expect-error an early refresh window needs a ttl, in a batch too
  op.set("k", 1, { early: 50 });
  // @ts-expect-error del and getdel take no options
  await c.del("k", { ttl: 1 });
  // An options object built at runtime must be narrowed to a valid shape.
  const loose = {} as { ttl?: number; early?: number };
  // @ts-expect-error `early` may be set while `ttl` is not
  await c.set("k", 1, loose);
}

test("types compile", () => {
  expect(true).toBe(true);
});
